package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 长连接采集链路统一异常基类，业务层只捕获本异常族。
 *
 * <p>每个异常携带 {@code errorCode} 与 {@code retryable}：前者用于失败码归类与日志识别，
 * 后者表示上层是否还值得重试或重建会话。FFmpeg、IO 等第三方异常在模块边界转换为本异常族，
 * 避免原始异常类型漏出长连接模块；本类只承载错误语义，不执行重试、连接或状态恢复。</p>
 */
public class CollectionException extends RuntimeException {

    /** 错误码标识：用于失败码归类与日志识别，取值由各子类固定指定 */
    private final String errorCode;
    /** 是否允许上层重试或重建会话；由具体失败性质在构造时确定 */
    private final boolean retryable;

    /**
     * 【方法职责】
     * 构造一个不带 cause 的采集异常，保存错误码与可重试标记。
     *
     * <p>【业务行为】
     * 将 message 交给 {@link RuntimeException} 作为异常消息，errorCode 与 retryable 原样保存。
     *
     * <p>【前置条件】
     * 调用方提供错误码、异常描述与可重试标记；本构造不校验参数是否为空。
     *
     * <p>【后置条件】
     * {@link #getErrorCode()} 与 {@link #isRetryable()} 分别返回入参，{@link #getMessage()} 返回 message，
     * {@link #getCause()} 为 null。
     *
     * <p>【异常语义】
     * 无；构造本身不抛出业务异常，message 允许为 null。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只保存错误语义，不负责记录日志、翻译错误码或执行重试。
     *
     * @param errorCode 错误码标识，必填但本构造不做非空校验
     * @param message 异常描述，可为 null，直接作为异常消息
     * @param retryable 是否允许上层重试或重建会话，由调用方按失败性质指定
     */
    public CollectionException(String errorCode, String message, boolean retryable) {
        super(message);
        this.errorCode = errorCode;
        this.retryable = retryable;
    }

    /**
     * 【方法职责】
     * 构造一个保留原始 cause 的采集异常，保存错误码与可重试标记。
     *
     * <p>【业务行为】
     * 将 message 与 cause 交给 {@link RuntimeException}，errorCode 与 retryable 原样保存，
     * 用于在模块边界包装 FFmpeg、IO 等底层异常并保留原始堆栈。
     *
     * <p>【前置条件】
     * 调用方提供错误码、异常描述、可重试标记与原始异常；本构造不校验参数是否为空。
     *
     * <p>【后置条件】
     * {@link #getErrorCode()} 与 {@link #isRetryable()} 返回入参，{@link #getCause()} 返回 cause。
     *
     * <p>【异常语义】
     * 无；构造本身不抛出业务异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只保存错误语义与原始异常引用，不负责记录日志、翻译错误码或执行重试。
     *
     * @param errorCode 错误码标识，必填但本构造不做非空校验
     * @param message 异常描述，可为 null，直接作为异常消息
     * @param retryable 是否允许上层重试或重建会话，由调用方按失败性质指定
     * @param cause 触发本异常的原始异常，可为 null
     */
    public CollectionException(String errorCode, String message, boolean retryable, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.retryable = retryable;
    }

    /**
     * 【方法职责】
     * 读取异常携带的错误码。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的 errorCode。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 异常对象状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不做错误码归一化或翻译。
     *
     * @return 错误码；若构造时传入 null 则返回 null。
     */
    public String getErrorCode() {
        return errorCode;
    }

    /**
     * 【方法职责】
     * 判断该异常是否允许上层重试或重建会话。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的 retryable 标记，不根据错误码重新推导。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 异常对象状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只表达可重试语义；是否真正重试、采用何种退避由上层决定，本方法不执行重试。
     *
     * @return true 表示上层可考虑重试或重建会话；false 表示不应重试。
     */
    public boolean isRetryable() {
        return retryable;
    }
}
