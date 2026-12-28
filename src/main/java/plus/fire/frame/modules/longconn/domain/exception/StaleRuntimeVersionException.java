package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 执行携带的运行版本已过期（规则集合已变更），该次执行需要跳过。
 *
 * <p>该异常用于识别基于旧版本规则集合产生的执行结果：可重试标记为 true，
 * 由上层按当前规则重新评估，本类不负责版本比较或跳过决策。</p>
 */
public class StaleRuntimeVersionException extends CollectionException {

    /**
     * 【方法职责】
     * 构造运行版本过期异常，固定错误码为 {@code STALE_RUNTIME_VERSION} 且可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code STALE_RUNTIME_VERSION}、retryable 固定为 true，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code STALE_RUNTIME_VERSION}、retryable=true，消息为 message。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示执行所依据的运行版本已过期。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“版本过期”这一错误语义，不负责版本读取、比较或跳过动作。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public StaleRuntimeVersionException(String message) {
        super("STALE_RUNTIME_VERSION", message, true);
    }
}
