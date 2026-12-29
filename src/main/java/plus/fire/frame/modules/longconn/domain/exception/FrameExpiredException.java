package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 按需抽帧得到的图片已超过允许的最大帧龄（过期）。
 *
 * <p>该异常表示读取线程给出的帧在当时已过旧，不能作为本次业务图片使用：可重试标记为 true，
 * 由上层判定是否失效当前会话、等待下一帧或跳过该节拍；本类不执行等待、重试或会话重建。</p>
 */
public class FrameExpiredException extends CollectionException {

    /**
     * 【方法职责】
     * 构造帧过期异常，固定错误码为 {@code FRAME_EXPIRED} 且可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code FRAME_EXPIRED}、retryable 固定为 true，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code FRAME_EXPIRED}、retryable=true，消息为 message。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示图片已过期。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“帧已过期”这一错误语义，不负责帧龄计算、等待或会话重建。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public FrameExpiredException(String message) {
        super("FRAME_EXPIRED", message, true);
    }
}
