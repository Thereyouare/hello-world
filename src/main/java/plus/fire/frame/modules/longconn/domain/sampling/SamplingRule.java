package plus.fire.frame.modules.longconn.domain.sampling;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;

/**
 * 单条长连接抽帧策略：一条已到达的任务在规则层的样子，承载节拍、生效时段与帧号分配。
 *
 * <p>【业务行为】规则由任务到达时创建（{@code RuntimeManager#handleArrival}），
 * 调度器每轮按 {@link #canExecute(ZonedDateTime)} 判定是否到拍；到拍后
 * {@link #markScheduled(Instant)} 记录本轮调度时刻并推算下一节拍，请求帧号在
 * 请求入口通过 {@link #reserveFrameNo()} 预留（失败不回收，保证轮次可追溯）。
 * 间隔与生效时段支持热更（{@link #updateInterval} / {@link #updateExecutionWindow}），
 * 热更只改"下一次从什么时候起按新口径"，不改已进入批次的请求快照。</p>
 *
 * <p>【能力边界】规则是纯内存对象，不直接访问数据库、Kafka 与文件系统；
 * 节拍判定统一使用调度器传入的 {@link ZonedDateTime}，本类不自行取当前时间。
 * 状态迁移见 {@link RuleStatus}：只在 ACTIVE 状态参与调度，DISABLED/REMOVED 不再出拍。</p>
 */
public class SamplingRule {

    private final String ruleId;
    private final String strategyId;
    private final FrameTask task;
    private final TaskEnvelope envelope;
    private final List<AlgorithmSpec> algorithms;
    private final FrameProfile frameProfile;
    /** 抽帧间隔（秒）：节拍宽度，热更后从下一次生效 */
    private volatile int intervalSeconds;
    /** 重建间隔（秒）：会话重建的节奏参考，与抽帧间隔相互独立 */
    private final int rebuildIntervalSeconds;
    /** 生效时间窗：热更时可整体替换（volatile 保证判定线程读到新窗口） */
    private volatile ExecutionWindow executionWindow;
    private final LocalDateTime createdAt = LocalDateTime.now();

    /** 状态只在规则自身方法里迁移，外部一律通过 isActive() 判定 */
    private volatile RuleStatus status = RuleStatus.ACTIVE;

    /**
     * 下一节拍的调度时刻：null 表示规则刚生效、时段开着就立即出拍；
     * 非 null 时到点且时段开启才出拍。热更间隔时会被重置为"生效时刻 + 新间隔"。
     */
    private volatile Instant nextExecutionTime;

    /** 最近一次实际进入调度轮的时刻，供排查"哪些规则在被调度" */
    private volatile Instant lastScheduledAt;

    /** 业务流水帧号分配器：1 起递增，请求入口预留，失败不回收 */
    private final AtomicInteger frameNo = new AtomicInteger(0);

    public SamplingRule(FrameTask task, TaskEnvelope envelope, List<AlgorithmSpec> algorithms,
                        int intervalSeconds, int rebuildIntervalSeconds, ExecutionWindow executionWindow) {
        if (task == null || task.getTaskNo() == null) {
            throw new IllegalArgumentException("抽帧策略必须携带任务快照");
        }
        if (intervalSeconds <= 0) {
            throw new IllegalArgumentException("抽帧间隔必须为正数，当前：" + intervalSeconds);
        }
        if (rebuildIntervalSeconds <= 0) {
            throw new IllegalArgumentException("重建间隔必须为正数，当前：" + rebuildIntervalSeconds);
        }
        if (executionWindow == null) {
            throw new IllegalArgumentException("生效时间窗不能为空，无限制请显式传全天窗口");
        }
        // 规则标识与任务号同源：控制面下发/移除指令按任务号定位规则，改前缀会破坏对齐
        this.ruleId = task.getTaskNo();
        // 策略标识仅用于展示与排查，任务未携带策略时保持 null，不拼空字符串。
        this.strategyId = task.getStrategyId() == null ? null : String.valueOf(task.getStrategyId());
        this.task = task;
        this.envelope = envelope;
        // 算法清单缺失时归一为空清单，避免后续识别阶段反复判空。
        this.algorithms = algorithms == null ? List.of() : algorithms;
        this.frameProfile = FrameProfile.from(task);
        this.intervalSeconds = intervalSeconds;
        this.rebuildIntervalSeconds = rebuildIntervalSeconds;
        this.executionWindow = executionWindow;
    }

    /**
     * 【方法职责】
     * 判定本轮是否应该为这条规则生成抽帧请求。
     *
     * <p>【业务行为】
     * 三个条件同时满足才出拍：规则仍是 ACTIVE、当前时刻落在生效时段内、
     * 下一次执行时间与当前时间秒级相等（双方都截断到秒再比较，毫秒不参与判定；
     * 从未调度过视为立即到拍）。时段判定与节拍判定使用同一个 {@code now}，
     * 保证"最后一拍在时段内、下一拍在时段外"的规则在时段结束后不再出拍，
     * 恢复时段后按"出拍时刻 + 间隔"重新起步，不会一次性补齐停机期的所有节拍。
     * 秒级相等判定的代价：若调度线程在目标秒内一次都没有醒来（该秒内没有任何
     * tick 命中），相等判定将永远不成立，该规则自此不再出拍——节拍恢复只能依赖
     * 间隔热更（{@link #updateInterval}）或规则重建，这是"到秒对齐"语义的既定取舍。</p>
     *
     * <p>【前置条件】
     * 由调度线程每 tick 调用；{@code now} 由调度器统一采样且非 null，本方法不校验。</p>
     *
     * <p>【后置条件】
     * 纯判定：不修改任何字段、不推进节拍、不产生任何外部影响；
     * 出拍后的节拍推进由 {@link #markScheduled(Instant)} 完成。</p>
     *
     * <p>【异常语义】
     * 不抛异常；{@code now} 为 null 或时刻运算异常视为链路缺陷，由调度器侧保证。</p>
     *
     * <p>【副作用】
     * 无（纯内存判定，无 IO、无状态变化、无消息与文件操作）。</p>
     *
     * <p>【能力边界】
     * 只回答"这一轮要不要出拍"；不负责取图执行、节拍推进、窗口维护与重连。</p>
     *
     * @param now 业务时区的当前时刻（调度器统一采样）
     * @return true = 本轮应为该规则出拍
     */
    public boolean canExecute(ZonedDateTime now) {
        if (status != RuleStatus.ACTIVE) {
            return false;
        }
        if (!executionWindow.contains(now)) {
            return false;
        }
        Instant next = nextExecutionTime;
        if (next == null) {
            // 新规则第一次判定：时段开着就立即出拍，不以启动时刻为基准补历史节拍
            return true;
        }
        // 秒级相等判定：下一次执行时间与当前时间都截断到秒再比较，毫秒不参与；
        // 相等即在目标秒内出拍，早于或晚于目标秒都不出拍（错过目标秒不再追拍）
        return next.truncatedTo(ChronoUnit.SECONDS)
                .equals(now.toInstant().truncatedTo(ChronoUnit.SECONDS));
    }

    /**
     * 记录本轮实际调度时刻并推算下一节拍（出拍时刻 + 抽帧间隔）。
     * 时段关闭导致的空转不会调用本方法，下一节拍因此保持原值不动。
     */
    public void markScheduled(Instant scheduledAt) {
        this.lastScheduledAt = scheduledAt;
        this.nextExecutionTime = scheduledAt.plusSeconds(intervalSeconds);
    }

    /**
     * 预留一个业务流水帧号（1 起递增）。
     * 帧号在请求入口占用、失败也不回收：跳拍轮次在帧号序列上留下空洞，
     * 排查时用空洞位置即可定位失败的轮次。
     */
    public int reserveFrameNo() {
        return frameNo.incrementAndGet();
    }

    /**
     * 热更抽帧间隔：从生效时刻起按新间隔重排节拍（生效时刻 + 新间隔）。
     * 规则已失效时静默返回，不抛错也不改状态。
     *
     * @param effectiveAt 热更生效时刻，通常为调用时的当前时刻
     * @throws IllegalArgumentException 间隔不是正数（配置错误应由到达链路收口，热更路径同样拒绝）
     */
    public void updateInterval(int newIntervalSeconds, Instant effectiveAt) {
        if (newIntervalSeconds <= 0) {
            throw new IllegalArgumentException("抽帧间隔必须为正数，当前：" + newIntervalSeconds);
        }
        if (status != RuleStatus.ACTIVE) {
            return;
        }
        this.intervalSeconds = newIntervalSeconds;
        this.nextExecutionTime = effectiveAt.plusSeconds(newIntervalSeconds);
    }

    /**
     * 热更生效时段：下一个判定轮即按新窗口执行。
     * 规则已失效时静默返回；时间窗为 null 视为链路缺陷，直接拒绝。
     */
    public void updateExecutionWindow(ExecutionWindow newWindow) {
        if (newWindow == null) {
            throw new IllegalArgumentException("生效时间窗不能为空，无限制请显式传全天窗口");
        }
        if (status != RuleStatus.ACTIVE) {
            return;
        }
        // 直接覆盖 volatile 字段：判定线程要么读到旧窗口要么读到新窗口，不会读到半构造对象
        this.executionWindow = newWindow;
    }

    /** 规则停用：保留实例供查询，但不再参与调度 */
    public void deactivate() {
        status = RuleStatus.DISABLED;
    }

    /** 规则移除：与停用的差异只在状态字典上，调度判定两者同样不出拍 */
    public void remove() {
        status = RuleStatus.REMOVED;
    }

    /** 规则是否仍参与调度；非 ACTIVE（DISABLED/REMOVED）一律视为不活跃 */
    public boolean isActive() {
        return status == RuleStatus.ACTIVE;
    }

    public String getRuleId() {
        return ruleId;
    }

    public String getStrategyId() {
        return strategyId;
    }

    public String getTaskNo() {
        return task.getTaskNo();
    }

    /** 任务主键，任务未落库时可能为 null */
    public Long getTaskId() {
        return task.getId();
    }

    public String getDeviceCode() {
        return task.getDeviceCode();
    }

    /** 任务参数快照（只读）：处理阶段禁止回写参数列 */
    public FrameTask getTask() {
        return task;
    }

    /** 下行信封快照：算法调用取 appKeys 时使用 */
    public TaskEnvelope getEnvelope() {
        return envelope;
    }

    /** 算法清单快照：随封口复核刷新到最新 */
    public List<AlgorithmSpec> getAlgorithms() {
        return algorithms;
    }

    /** 设备统一图片参数快照（任务参数列解析） */
    public FrameProfile getFrameProfile() {
        return frameProfile;
    }

    public int getIntervalSeconds() {
        return intervalSeconds;
    }

    public int getRebuildIntervalSeconds() {
        return rebuildIntervalSeconds;
    }

    public ExecutionWindow getExecutionWindow() {
        return executionWindow;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public RuleStatus getStatus() {
        return status;
    }

    /** 最近一次实际进入调度轮的时刻；null 表示尚未被调度过 */
    public Instant getLastScheduledAt() {
        return lastScheduledAt;
    }
}
