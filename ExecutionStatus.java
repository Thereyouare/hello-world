package plus.fire.frame.modules.longconn.domain.sampling;

/**
 * 一次帧执行的状态，用于记录执行从创建到收口的生命周期节点。
 *
 * <p>终态为 {@link #COMPLETED}、{@link #FAILED}、{@link #SKIPPED}、{@link #EXPIRED}、{@link #CANCELLED}。
 * 本枚举只定义状态取值及其业务含义，不校验状态迁移是否合法，也不负责持久化，
 * 状态写入与终态判断由执行协调与处理流程负责。</p>
 */
public enum ExecutionStatus {
    /** 已创建，尚未提交到执行队列 */
    CREATED,
    /** 已通过协调器提交到执行队列 */
    DISPATCHED,
    /** 正在取图或处理 */
    PROCESSING,
    /** 产帧与记录写入完成 */
    COMPLETED,
    /** 执行失败，失败原因由执行对象另行记录 */
    FAILED,
    /** 因设备忙、无可用视频会话、队列满等原因跳过该节拍 */
    SKIPPED,
    /** 超过执行时效仍未开始或完成 */
    EXPIRED,
    /** 规则在调度到执行之间被移除或替换，该次执行作废 */
    CANCELLED
}
