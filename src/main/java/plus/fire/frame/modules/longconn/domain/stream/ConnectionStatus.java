package plus.fire.frame.modules.longconn.domain.stream;

/**
 * 视频会话的连接层状态，仅描述建连、断开、关闭等连接阶段。
 *
 * <p>与设备运行实例状态、读取者状态分开建模：连接已建立不代表读取线程正在读帧，
 * 判断会话可用性需结合 {@link ReaderStatus}。枚举本身不触发连接或断开动作。</p>
 */
public enum ConnectionStatus {
    /** 新建未连接 */
    NEW,
    /** 正在建立连接 */
    CONNECTING,
    /** 已连接 */
    CONNECTED,
    /** 断开后正在重连 */
    RECONNECTING,
    /** 已关闭 */
    CLOSED,
    /** 连接失败 */
    FAILED
}
