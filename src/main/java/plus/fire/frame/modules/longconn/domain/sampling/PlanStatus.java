package plus.fire.frame.modules.longconn.domain.sampling;

/**
 * 设备采样计划的启停状态，表达该设备当前是否参与长连接采样调度。
 *
 * <p>本枚举只定义状态取值与业务含义，不包含状态迁移规则；
 * 计划恢复为生效由规则写入触发，不生效与停止由运行时管理流程标记。</p>
 */
public enum PlanStatus {
    /** 计划生效，调度线程扫描并派发其生效规则 */
    ACTIVE,
    /** 计划不生效，规则保留但不再派发；写入新规则后恢复为 ACTIVE */
    INACTIVE,
    /** 计划已停止，设备运行实例已退场；写入新规则后恢复为 ACTIVE */
    STOPPED
}
