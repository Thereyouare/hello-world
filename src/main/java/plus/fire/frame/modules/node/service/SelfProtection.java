package plus.fire.frame.modules.node.service;

/**
 * 本地自保契约：控制面联系不上时由节点自己踩刹车（资源过载熔断与连续失败熔断）。
 *
 * <p>阈值来源分两路：资源过载阈值只能来自 {@code b_node_guard_policy}，连续失败阈值来自任务快照；
 * 执行端不自行编造默认阈值。</p>
 */
public interface SelfProtection {

    /** 应用 H1 下发的阈值；每个值 <=0 表示本次未带、沿用现有值 */
    void applyThresholds(int cpuWarn, int cpuFuse, int cpuRecover, int memWarn, int memFuse, int memRecover,
                         Integer continuous);

    /** 用库里的过载保护策略覆盖阈值 */
    void applyPolicyThresholds(int cpuFuse, int cpuRecover, int memFuse, int memRecover, int continuous);

    /**
     * 解除本地自保并恢复配额。
     *
     * @return 之前是否处于熔断状态
     */
    boolean releaseThrottle(String reason);

    /** 每次心跳调一次：判过载（触发用或、恢复用且），顺带刷新磁盘水位 */
    void evaluate(ResourceProbe.Sample sample, int warnPercent);

    /** 记录一次任务失败，达到该任务快照的阈值时触发本地熔断 */
    void onTaskFailed(Integer pauseAfterFail, Integer fuseMinutes);

    /** 按任务结果记账（失败走连续失败熔断，成功清零计数） */
    void onTaskFinished(int status, Integer pauseAfterFail, Integer fuseMinutes);

    /** 记录一次任务成功，清零连续失败计数 */
    void onTaskSucceeded();

    /** 当前是否处于本地自保熔断 */
    boolean throttled();

    /** 当前连续失败计数 */
    int consecutiveFails();
}
