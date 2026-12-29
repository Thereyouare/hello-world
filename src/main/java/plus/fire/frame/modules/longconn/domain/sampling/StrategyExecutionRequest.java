package plus.fire.frame.modules.longconn.domain.sampling;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;

/**
 * 一条策略在某一轮调度节拍下的抽帧请求：批次合并的最小单元。
 *
 * <p>【业务行为】调度器按规则节拍生成请求（入口在请求内预留帧号，保证
 * "已生成但未处理"的轮次可追溯）；请求进入批次后在封口时做一次复核，
 * 仍生效的策略按 {@link #refreshFrom(SamplingRule)} 换成最新任务快照，
 * 已失效的直接移除，之后快照不再变化。</p>
 *
 * <p>【能力边界】请求只携带处理一个策略所需的全部上下文，不感知批次与线程；
 * 任务参数以请求快照为准，处理阶段不再回查规则，避免处理中途口径漂移。</p>
 */
public class StrategyExecutionRequest {

    private final String ruleId;
    /** 提交时计划的配置版本：热更后据此判断请求快照是否与当前口径一致 */
    private final int configVersion;
    /** 本轮节拍的调度时间基准（与批次调度时刻同源，仅用于追溯与日志） */
    private final Instant scheduledAt;
    /** 入口预留的帧号：与业务流水帧号同语义，失败也不回收，保证连续可追溯 */
    private final int frameNo;

    /** 任务参数快照：只读使用，处理阶段禁止回写参数列 */
    private final FrameTask task;
    /** 下行信封快照：算法调用取 appKeys 时使用 */
    private final TaskEnvelope envelope;
    /** 算法清单快照：封口时可能按最新规则刷新 */
    private final List<AlgorithmSpec> algorithms;
    /** 设备统一图片参数快照（冗余携带，避免处理阶段再回查计划） */
    private final FrameProfile frameProfile;

    private StrategyExecutionRequest(String ruleId, int configVersion, Instant scheduledAt, int frameNo,
                                     FrameTask task, TaskEnvelope envelope,
                                     List<AlgorithmSpec> algorithms, FrameProfile frameProfile) {
        if (ruleId == null || ruleId.isBlank()) {
            throw new IllegalArgumentException("抽帧请求必须携带规则标识");
        }
        if (task == null) {
            throw new IllegalArgumentException("抽帧请求必须携带任务快照：" + ruleId);
        }
        if (scheduledAt == null) {
            throw new IllegalArgumentException("抽帧请求必须携带调度时间基准：" + ruleId);
        }
        if (frameNo <= 0) {
            throw new IllegalArgumentException("抽帧请求的帧号必须为正数：" + ruleId);
        }
        this.ruleId = ruleId;
        this.configVersion = configVersion;
        this.scheduledAt = scheduledAt;
        this.frameNo = frameNo;
        this.task = task;
        this.envelope = envelope;
        this.algorithms = algorithms;
        this.frameProfile = frameProfile;
    }

    /**
     * 按规则当前内容创建请求：帧号在入口预留（reserveFrameNo），失败也不回收。
     * configVersion 取计划当前版本，供封口复核判断快照新旧。
     */
    public static StrategyExecutionRequest of(SamplingRule rule, Instant scheduledAt, int configVersion) {
        return new StrategyExecutionRequest(rule.getRuleId(), configVersion, scheduledAt,
                rule.reserveFrameNo(), rule.getTask(), rule.getEnvelope(),
                rule.getAlgorithms(), rule.getFrameProfile());
    }

    /**
     * 按最新规则刷新请求内容（任务/信封/算法/图片参数）。
     * ruleId、提交版本、调度时刻与已预留的帧号保持不变——帧号在入口已占用，
     * 刷新只影响"这次抽帧按什么口径处理"，不影响轮次本身。
     */
    public StrategyExecutionRequest refreshFrom(SamplingRule latest) {
        if (!ruleId.equals(latest.getRuleId())) {
            throw new IllegalArgumentException("刷新请求的规则标识不匹配：" + ruleId + " / " + latest.getRuleId());
        }
        return new StrategyExecutionRequest(ruleId, configVersion, scheduledAt, frameNo,
                latest.getTask(), latest.getEnvelope(), latest.getAlgorithms(), latest.getFrameProfile());
    }

    public String getRuleId() {
        return ruleId;
    }

    public int getConfigVersion() {
        return configVersion;
    }

    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public int getFrameNo() {
        return frameNo;
    }

    public FrameTask getTask() {
        return task;
    }

    public TaskEnvelope getEnvelope() {
        return envelope;
    }

    public List<AlgorithmSpec> getAlgorithms() {
        return algorithms;
    }

    public FrameProfile getFrameProfile() {
        return frameProfile;
    }

    @Override
    public boolean equals(Object o) {
        // 以 ruleId 作为请求身份：同一轮次同一规则只有一条请求，去重靠它
        if (this == o) {
            return true;
        }
        if (!(o instanceof StrategyExecutionRequest that)) {
            return false;
        }
        return ruleId.equals(that.ruleId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(ruleId);
    }

    @Override
    public String toString() {
        return "StrategyExecutionRequest{ruleId=" + ruleId + ", frameNo=" + frameNo
                + ", configVersion=" + configVersion + ", scheduledAt=" + scheduledAt + "}";
    }
}
