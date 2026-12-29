package plus.fire.frame.modules.longconn.domain.sampling;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;

import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.longconn.domain.frame.FrameResult;

/**
 * 一次批次抽帧在算法执行阶段的载体：封口后的策略快照集合 + 图片信息。
 *
 * <p>【业务行为】抽帧线程完成取图后，用 {@link #fromSealedBatch} 把"批次封口产物 + 图片结果"
 * 固化成一个执行对象，提交到算法执行线程池；执行阶段按快照逐条处理，不再回查规则，
 * 保证处理中途的规则变化不影响本轮口径。</p>
 *
 * <p>【能力边界】执行对象不承载写库与算法调用逻辑（都在 {@code FrameProcessor}），
 * 也不感知线程池；状态迁移（PROCESSING/COMPLETED/FAILED）只记录给日志与排查。</p>
 */
public class FrameExecution {

    private final String executionId;
    /** 批次标识：与图片文件名、批次调度时刻同源，跨线程追溯用它串起来 */
    private final String batchId;
    private final String deviceCode;
    /** 批次调度时间基准（规则节拍判定使用的时刻） */
    private final Instant batchScheduledAt;
    /** 取图时的会话代次：会话失效校验与图片归代使用 */
    private final int sessionGeneration;
    /** 设备统一图片参数（本次抽帧实际使用的口径，来自批次） */
    private final FrameProfile frameProfile;
    /** 图片相对落盘路径：各策略的帧记录与算法调用共用 */
    private final String imageRelativePath;
    /** 图片落盘时刻（业务时区）：各策略的帧记录共用 */
    private final LocalDateTime grabTime;

    /** 封口后的策略快照集合：处理阶段唯一依据，顺序即批次合并顺序 */
    private final List<StrategySnapshot> strategies;

    private volatile ExecutionStatus status = ExecutionStatus.CREATED;
    /** 首次进入 PROCESSING 的纳秒时间戳，用于统计执行阶段耗时 */
    private volatile long beganAtNanos;
    private volatile String failReason;

    /**
     * 单策略执行快照：封口时从请求固化，之后按此内容处理，不受规则后续变化影响。
     * scheduledAt/configVersion/frameNo 保留请求入口的原始值，仅供追溯与失败留痕。
     */
    public record StrategySnapshot(String ruleId, int configVersion, Instant scheduledAt, int frameNo,
                                   FrameTask task, TaskEnvelope envelope, List<AlgorithmSpec> algorithms) {
    }

    private FrameExecution(String batchId, String deviceCode, Instant batchScheduledAt,
                           int sessionGeneration, FrameProfile frameProfile, String imageRelativePath,
                           LocalDateTime grabTime, List<StrategySnapshot> strategies) {
        this.executionId = "exec-" + batchId;
        this.batchId = batchId;
        this.deviceCode = deviceCode;
        this.batchScheduledAt = batchScheduledAt;
        this.sessionGeneration = sessionGeneration;
        this.frameProfile = frameProfile;
        this.imageRelativePath = imageRelativePath;
        this.grabTime = grabTime;
        this.strategies = List.copyOf(strategies);
    }

    /**
     * 用封口后的请求集合与图片结果构造执行对象。
     *
     * <p>【业务行为】快照从请求逐条拷贝；批次内请求为空属于链路缺陷
     * （批次建立时至少有一条请求），直接拒绝，避免生成空轮次的记录。</p>
     */
    public static FrameExecution fromSealedBatch(DeviceFrameBatch batch, List<StrategyExecutionRequest> requests,
                                                 FrameResult result, int sessionGeneration) {
        if (requests == null || requests.isEmpty()) {
            throw new IllegalArgumentException("封口后的批次没有可执行的策略请求：" + batch.getBatchId());
        }
        List<StrategySnapshot> snapshots = requests.stream()
                .map(request -> new StrategySnapshot(request.getRuleId(), request.getConfigVersion(),
                        request.getScheduledAt(), request.getFrameNo(), request.getTask(),
                        request.getEnvelope(), request.getAlgorithms()))
                .toList();
        return new FrameExecution(batch.getBatchId(), batch.getDeviceCode(), batch.getScheduledAt(),
                sessionGeneration, batch.getFrameProfile(), result.imageUri(), result.grabTime(), snapshots);
    }

    /**
     * 推进执行状态；首次进入 PROCESSING 记录起始纳秒，重复或回退推进静默忽略，
     * 保证 beganAtNanos 语义稳定。
     */
    public void markStatus(ExecutionStatus target) {
        if (target == ExecutionStatus.PROCESSING && status != ExecutionStatus.PROCESSING) {
            beganAtNanos = System.nanoTime();
        }
        status = target;
    }

    /** 执行失败收口：记录原因并置 FAILED，供日志与排查；不改变已写入的库记录 */
    public void markFailed(String reason) {
        status = ExecutionStatus.FAILED;
        failReason = reason;
    }

    public String getExecutionId() {
        return executionId;
    }

    public String getBatchId() {
        return batchId;
    }

    public String getDeviceCode() {
        return deviceCode;
    }

    public Instant getBatchScheduledAt() {
        return batchScheduledAt;
    }

    public int getSessionGeneration() {
        return sessionGeneration;
    }

    public FrameProfile getFrameProfile() {
        return frameProfile;
    }

    public String getImageRelativePath() {
        return imageRelativePath;
    }

    public LocalDateTime getGrabTime() {
        return grabTime;
    }

    public List<StrategySnapshot> getStrategies() {
        return strategies;
    }

    public ExecutionStatus getStatus() {
        return status;
    }

    public long getBeganAtNanos() {
        return beganAtNanos;
    }

    public String getFailReason() {
        return failReason;
    }
}
