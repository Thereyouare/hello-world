package plus.fire.frame.modules.longconn.domain.stream;

/**
 * 视频会话读取者的状态；一个视频会话同一时刻只有一个逻辑读取者。
 *
 * <p>读取者负责持续从流中取帧，其状态与连接状态相互独立：连接已建立时读取者仍可能已停止或失败。
 * 枚举本身不执行读取，也不负责读取线程的启动与停止。</p>
 */
public enum ReaderStatus {
    /** 尚未启动 */
    NEW,
    /** 正在持续读取 */
    READING,
    /** 已停止 */
    STOPPED,
    /** 读取失败 */
    FAILED
}
