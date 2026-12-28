package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 解码缓冲中没有可用帧（尚未产生帧、帧已被淘汰，或等待取帧超时）。
 *
 * <p>该异常表示当前时刻无帧可取，而非解码器结构性损坏：可重试标记为 true，
 * 由上层判定是否等待下一帧、跳过该节拍或失效当前会话；本类不执行等待或重试。</p>
 */
public class BufferUnavailableException extends CollectionException {

    /**
     * 【方法职责】
     * 构造解码缓冲无可用帧异常，固定错误码为 {@code BUFFER_UNAVAILABLE} 且可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code BUFFER_UNAVAILABLE}、retryable 固定为 true，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code BUFFER_UNAVAILABLE}、retryable=true，消息为 message。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示当前缓冲无帧可取。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“缓冲暂无可用帧”这一错误语义，不负责超时判定、等待或会话重建。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public BufferUnavailableException(String message) {
        super("BUFFER_UNAVAILABLE", message, true);
    }
}
