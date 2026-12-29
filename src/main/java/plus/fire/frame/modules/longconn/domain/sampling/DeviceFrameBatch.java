package plus.fire.frame.modules.longconn.domain.sampling;

import plus.fire.frame.modules.capture.domain.entity.FrameTask;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.UnaryOperator;

/**
 * 设备级抽帧批次：把同一设备在同一轮合并窗口内的多条策略请求合并成一次持续读取抽帧。
 *
 * <p>【业务行为】调度器先把各策略的 {@link StrategyExecutionRequest} 放进开放批次
 * （同一 ruleId 幂等去重），再领取批次开始抽帧；图片产生后调用
 * {@link #seal(UnaryOperator)} 在锁内按最新规则做一次快照复核并固化请求集合，
 * 之后快照内容不再受规则变化影响。</p>
 *
 * <p>【能力边界】批次只承载"合并哪些请求、图片归谁"，不做抽帧、分发与写库；
 * 状态迁移全部收在 synchronized 方法内，读状态走 volatile 保证跨线程可见。</p>
 */
public class DeviceFrameBatch {

    /** 批次号：同时用作落盘图片名与调用流水关联，全局唯一即可追溯 */
    private final String batchId = "batch-" + UUID.randomUUID();

    private final String deviceCode;
    /** 设备统一图片参数（来自批次内任一策略的任务参数，putRule 已保证一致） */
    private final FrameProfile frameProfile;
    /** 本批次对应的调度时间基准（与规则节拍判定使用同一时刻，保证节拍可追溯） */
    private final Instant scheduledAt;
    private final LocalDateTime createdAt = LocalDateTime.now();

    /** ruleId → 请求：LinkedHashMap 保持加入顺序，分发时先到先处理 */
    private final Map<String, StrategyExecutionRequest> requests = new LinkedHashMap<>();

    private volatile DeviceFrameBatchStatus status = DeviceFrameBatchStatus.WAITING_CAPTURE;
    private volatile String failReason;
    /** 封口后固化的策略请求集合：seal 之前为 null，封口后不再变化，供分发阶段读取 */
    private volatile List<StrategyExecutionRequest> sealedRequests;

    public DeviceFrameBatch(String deviceCode, FrameProfile frameProfile, Instant scheduledAt) {
        if (deviceCode == null || deviceCode.isBlank()) {
            throw new IllegalArgumentException("批次必须归属明确的设备");
        }
        if (frameProfile == null) {
            // 设备参数在登记规则时已写入计划，此处为空说明规则链路有缺陷，直接拒绝建批次
            throw new IllegalArgumentException("批次缺少设备统一图片参数：" + deviceCode);
        }
        if (scheduledAt == null) {
            throw new IllegalArgumentException("批次必须携带调度时间基准");
        }
        this.deviceCode = deviceCode;
        this.frameProfile = frameProfile;
        this.scheduledAt = scheduledAt;
    }

    /**
     * 判断批次是否还接受新请求：合并窗口 = WAITING_CAPTURE 与 CAPTURING 两个阶段。
     * 封口后的批次集合已固化，再合并会让复核结果失效，所以一律拒绝。
     */
    public boolean acceptsMerge() {
        DeviceFrameBatchStatus current = status;
        return current == DeviceFrameBatchStatus.WAITING_CAPTURE
                || current == DeviceFrameBatchStatus.CAPTURING;
    }

    /**
     * 合并一条策略请求；同一 ruleId 只保留第一条（同轮 tick 不会重复，防御跨轮重复提交）。
     *
     * @return true = 已合并；false = 批次已封口或终态，调用方应换下一个开放批次
     */
    public synchronized boolean addRequest(StrategyExecutionRequest request) {
        if (!acceptsMerge()) {
            return false;
        }
        requests.putIfAbsent(request.getRuleId(), request);
        return true;
    }

    /**
     * 领取批次开始抽帧：WAITING_CAPTURE → CAPTURING。
     *
     * @return false = 已被其他线程领取或已封口，本次领取失败
     */
    public synchronized boolean markCapturing() {
        if (status != DeviceFrameBatchStatus.WAITING_CAPTURE) {
            return false;
        }
        status = DeviceFrameBatchStatus.CAPTURING;
        return true;
    }

    /**
     * 图片产生后封口：在锁内按最新规则复核请求快照并固化集合。
     *
     * <p>【业务行为】revalidator 收到当前请求列表，返回复核后的列表
     * （规则已删除/停用的请求被移除，仍生效的按最新任务快照刷新）；
     * 返回值就是本次抽帧真正要服务的策略集合。</p>
     *
     * <p>【异常语义】非 CAPTURING 状态调用视为链路缺陷，抛
     * {@link IllegalStateException} 而不是静默返回空集合。</p>
     */
    public synchronized List<StrategyExecutionRequest> seal(UnaryOperator<List<StrategyExecutionRequest>> revalidator) {
        if (status != DeviceFrameBatchStatus.CAPTURING) {
            throw new IllegalStateException("当前批次不允许封口，状态：" + status);
        }
        List<StrategyExecutionRequest> validated = revalidator.apply(List.copyOf(requests.values()));
        // 固化一份到字段：取图与分发分属两个线程池，分发阶段通过 getSealedRequests 读取，不再回查规则
        this.sealedRequests = List.copyOf(validated);
        status = DeviceFrameBatchStatus.IMAGE_READY;
        return validated;
    }

    /** 封口后固化的策略请求集合；未封口时为 null，仅由取图→分发链路按顺序读取 */
    public List<StrategyExecutionRequest> getSealedRequests() {
        return sealedRequests;
    }

    /** IMAGE_READY → DISTRIBUTING：提交算法线程池前登记，避免重复提交 */
    public synchronized boolean markDistributing() {
        if (status != DeviceFrameBatchStatus.IMAGE_READY) {
            return false;
        }
        status = DeviceFrameBatchStatus.DISTRIBUTING;
        return true;
    }

    /** DISTRIBUTING → COMPLETED：其余状态的完成调用一律忽略，保证状态机单向 */
    public synchronized void markCompleted() {
        if (status == DeviceFrameBatchStatus.DISTRIBUTING) {
            status = DeviceFrameBatchStatus.COMPLETED;
        }
    }

    /**
     * 抽帧任务领取后未能执行（线程池拒绝等）：回退到 WAITING_CAPTURE 释放占用，
     * 等下一轮调度重新领取；请求集合原样保留，不需要重新合并。
     */
    public synchronized void markAborted() {
        if (status == DeviceFrameBatchStatus.CAPTURING) {
            status = DeviceFrameBatchStatus.WAITING_CAPTURE;
        }
    }

    /** 批次失败收口：记录失败原因并进入终态，后续 addRequest/markCapturing 全部拒绝 */
    public synchronized void markFailed(String reason) {
        if (isTerminal()) {
            return;
        }
        status = DeviceFrameBatchStatus.FAILED;
        failReason = reason;
    }

    /** 批次是否已进入不再变化的终态（终态批次由协调器做清理并释放设备占用） */
    public synchronized boolean isTerminal() {
        DeviceFrameBatchStatus current = status;
        return current == DeviceFrameBatchStatus.COMPLETED || current == DeviceFrameBatchStatus.FAILED;
    }

    /** 当前请求快照（只读列表），供失败留痕等不需要复核的场景使用 */
    public synchronized List<StrategyExecutionRequest> requestsSnapshot() {
        return List.copyOf(requests.values());
    }

    /** 批次内第一个请求的任务，用作读超时等"设备级"参数的来源；空批次返回 null */
    public synchronized FrameTask primaryTask() {
        for (StrategyExecutionRequest request : requests.values()) {
            return request.getTask();
        }
        return null;
    }

    public String getBatchId() {
        return batchId;
    }

    public String getDeviceCode() {
        return deviceCode;
    }

    public FrameProfile getFrameProfile() {
        return frameProfile;
    }

    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public DeviceFrameBatchStatus getStatus() {
        return status;
    }

    public String getFailReason() {
        return failReason;
    }
}
