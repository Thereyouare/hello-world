package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 帧解码失败或等待解码帧超时。
 *
 * <p>该异常表示解码环节失败，可重试标记为 false，上层不应原样重试同一次取帧；
 * 本类只携带错误语义，不负责解码、超时计时或会话重建。</p>
 */
public class FrameDecodeException extends CollectionException {

    /**
     * 【方法职责】
     * 构造帧解码失败异常，固定错误码为 {@code FRAME_DECODE_FAILED} 且不可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code FRAME_DECODE_FAILED}、retryable 固定为 false，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code FRAME_DECODE_FAILED}、retryable=false，消息为 message。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示帧解码失败或等待解码帧超时。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“解码失败”这一错误语义，不负责解码执行或重试决策。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public FrameDecodeException(String message) {
        super("FRAME_DECODE_FAILED", message, false);
    }
}
