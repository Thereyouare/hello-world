package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 帧执行队列已满或并发配额不足，该节拍按跳过处理。
 *
 * <p>该异常表达执行资源不足而非执行本身失败：可重试标记为 true，由上层跳过该节拍，
 * 本类不负责队列管理或配额计算。</p>
 */
public class ExecutionQueueFullException extends CollectionException {

    /**
     * 【方法职责】
     * 构造执行队列已满异常，固定错误码为 {@code EXECUTION_QUEUE_FULL} 且可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code EXECUTION_QUEUE_FULL}、retryable 固定为 true，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code EXECUTION_QUEUE_FULL}、retryable=true，消息为 message。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示队列已满或并发配额不足。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“执行资源不足”这一错误语义，不负责队列容量控制或并发配额扣减。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public ExecutionQueueFullException(String message) {
        super("EXECUTION_QUEUE_FULL", message, true);
    }
}
