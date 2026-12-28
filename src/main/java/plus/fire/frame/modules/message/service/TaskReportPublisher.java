package plus.fire.frame.modules.message.service;

/**
 * K2 回写契约：只发信封（msgId/taskId/taskNo），不带任何业务数据。
 */
public interface TaskReportPublisher {

    /**
     * 回写 K2 信封。
     *
     * @return 是否成功送达 broker
     */
    boolean publish(Long msgId, Long taskId, String taskNo);

    /** 连续失败计数：成功回写一次就清零 */
    long failureCount();
}
