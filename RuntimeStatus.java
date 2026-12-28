package plus.fire.frame.modules.longconn.domain.runtime;

/**
 * 设备长连接运行实例的生命周期状态。
 *
 * <p>只表达设备实例本身的运行阶段：连接是否存在看视频会话的连接状态，规则是否生效看规则状态，
 * 三者分开建模，避免一次会话抖动把规则状态也带偏。枚举本身不执行状态迁移，
 * 状态由 {@code DeviceRuntime} 的 mark* 方法显式写入。</p>
 */
public enum RuntimeStatus {
    /** 已创建，尚未完成规则与配置装载 */
    STARTING,
    /** 规则已装载，允许调度触发取图 */
    RUNNING,
    /** 规则已装载但当前没有可用会话，等待连接或重连 */
    WAITING_CONNECTION,
    /** 正在停止，不再派发新执行 */
    STOPPING,
    /** 已停止并释放会话 */
    STOPPED,
    /** 不可恢复失败 */
    FAILED
}
