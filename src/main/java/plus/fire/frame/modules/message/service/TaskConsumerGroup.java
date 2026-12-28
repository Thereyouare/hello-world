package plus.fire.frame.modules.message.service;

import plus.fire.frame.modules.node.service.ConsumerControl;

import java.util.Map;

/**
 * 任务消费线程组契约：按订阅清单与并发配额起停消费线程，并对外暴露消费统计。
 *
 * <p>继承调用方定义的 {@link ConsumerControl}，节点侧只依赖该控制接口。</p>
 */
public interface TaskConsumerGroup extends ConsumerControl {

    /** 消费侧统计快照 */
    Map<String, Object> stats();

    /** 停止领新任务并停止订阅，保留已拉起的消费者等待恢复 */
    void stopSubscribing(String reason);

    /** 等待在途任务处理完，最多等待指定毫秒 */
    void awaitIdle(long millis);
}
