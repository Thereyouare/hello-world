package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 运行配置非法（如缺失抽帧间隔、重建间隔、超时等），不可重试。
 *
 * <p>该异常表示运行参数本身不满足要求，重复执行同一配置不会改变结果，
 * 可重试标记为 false；本类只携带错误语义，不负责配置读取或校验。</p>
 */
public class InvalidRuntimeConfigException extends CollectionException {

    /**
     * 【方法职责】
     * 构造运行配置非法异常，固定错误码为 {@code INVALID_RUNTIME_CONFIG} 且不可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code INVALID_RUNTIME_CONFIG}、retryable 固定为 false，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code INVALID_RUNTIME_CONFIG}、retryable=false，消息为 message。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示运行配置非法。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“配置非法”这一错误语义，不负责配置校验或自动修正。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public InvalidRuntimeConfigException(String message) {
        super("INVALID_RUNTIME_CONFIG", message, false);
    }
}
