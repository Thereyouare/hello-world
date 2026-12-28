package plus.fire.frame.modules.longconn.domain.exception;

/**
 * 同一设备已有帧执行在进行中。
 *
 * <p>同一设备同一时刻只允许一个取图执行；出现该异常意味着该节拍应跳过，
 * 可重试标记为 true，由上层等待下一节拍再判断，本类不执行排队或重试。</p>
 */
public class DeviceExecutionBusyException extends CollectionException {

    /**
     * 【方法职责】
     * 构建设备执行忙异常，固定错误码为 {@code DEVICE_EXECUTION_BUSY} 且可重试。
     *
     * <p>【业务行为】
     * 调用父类构造，将错误码固定为 {@code DEVICE_EXECUTION_BUSY}、retryable 固定为 true，
     * 异常消息使用调用方传入的描述。
     *
     * <p>【前置条件】
     * 调用方传入失败原因描述；本构造不校验非空。
     *
     * <p>【后置条件】
     * 异常携带错误码 {@code DEVICE_EXECUTION_BUSY}、retryable=true，消息为 message。
     *
     * <p>【异常语义】
     * 构造本身不抛出业务异常；该异常被抛出时表示同一设备已有取图执行在进行中。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只携带“设备执行忙”这一错误语义，不负责互斥加锁、排队或跳过决策。
     *
     * @param message 失败原因描述，可为 null，直接作为异常消息
     */
    public DeviceExecutionBusyException(String message) {
        super("DEVICE_EXECUTION_BUSY", message, true);
    }
}
