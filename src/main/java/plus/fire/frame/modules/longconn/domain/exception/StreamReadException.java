package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 流读取中断或失败（会话已断开、读取线程退出等），上层据此重建会话。
 *
 * <p>该异常表示当前会话已无法继续供帧：可重试标记为 true，由上层决定是否失效当前会话并重连；
 * 本类只携带错误语义，不负责会话重建或读取线程控制。</p>
 */
public class StreamReadException extends CollectionException {

    /**
     * 【方法职责】
     * 构造不带 cause 的流读取失败异常，固定错误码为 {@code STREAM_READ_FAILED} 且可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code STREAM_READ_FAILED}、retryable 固定为 true，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code STREAM_READ_FAILED}、retryable=true，消息为 message，cause 为 null。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示流读取中断或失败。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“读取失败”这一错误语义，不负责读取线程控制或会话重建。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public StreamReadException(String message) {
        super("STREAM_READ_FAILED", message, true);
    }

    /**
     * 【方法职责】
     * 构造保留原始 cause 的流读取失败异常，固定错误码为 {@code STREAM_READ_FAILED} 且可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code STREAM_READ_FAILED}、retryable 固定为 true，
     * 异常消息使用调用方传入的描述，并保留读取失败的原始异常堆栈。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述与原始异常；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code STREAM_READ_FAILED}、retryable=true，消息为 message，
     * cause 为传入的原始异常。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示流读取中断或失败。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“读取失败”这一错误语义并保留原始异常，不负责读取线程控制或会话重建。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     * @param cause 触发读取失败的原始异常，可为 null
     */
    public StreamReadException(String message, Throwable cause) {
        super("STREAM_READ_FAILED", message, true, cause);
    }

    /**
     * 【方法职责】
     * 构造可显式指定错误码与可重试标记的流读取异常。
     *
     * <p>【业务行为】
     * 调用父类构造保存错误码、失败描述、可重试标记与原始原因；用于图片生成失败等
     * 不足以判定会话失效的细分错误（例如 {@code FRAME_CAPTURE_FAILED}），避免与读取线程退出混为一类。</p>
     *
     * <p>【前置条件】
     * 调用方提供错误码、失败原因描述与原始异常；本构造不校验非空。</p>
     *
     * <p>【后置条件】
     * 异常按入参携带 errorCode、message、retryable 与 cause。</p>
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常。</p>
     *
     * <p>【副作用】
     * 无。</p>
     *
     * <p>【能力边界】
     * 只保存错误语义与原始原因，不负责读取线程控制或会话重建。</p>
     *
     * @param errorCode 错误码标识，必填但本构造不做非空校验
     * @param message   失败原因描述，可为 null
     * @param retryable 是否允许上层重试，由调用方按失败性质指定
     * @param cause     触发本异常的原始异常，可为 null
     */
    public StreamReadException(String errorCode, String message, boolean retryable, Throwable cause) {
        super(errorCode, message, retryable, cause);
    }
}
