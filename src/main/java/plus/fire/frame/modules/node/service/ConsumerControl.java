package plus.fire.frame.modules.node.service;

/**
 * 消费侧的控制面：停机、过载熔断时由节点侧调用，用来停领新任务、把在途任务等完。
 *
 * <p>接口定义在调用方（节点侧）而不是实现方（Kafka 侧），是为了把依赖方向摆正：
 * 节点状态不关心底层是 Kafka 还是别的队列，只需要「谁能被我停住」这一个能力。
 * 实现由 {@code TaskConsumerGroup} 提供，Spring 按类型注入。</p>
 */
public interface ConsumerControl {

    /** 是否还在正常消费 */
    boolean isActive();

    /** 累计消费条数 */
    long consumedTotal();

    /** 累计失败条数 */
    long failedTotal();

    /** 最近一次真正拉到消息的毫秒时间戳，用来区分「空转」与「卡住」 */
    long lastPollAt();

    /** 当前实际在跑的消费线程数，心跳据此判断要不要按库值重拉 */
    int consumerCount();

    /** 按当前订阅清单与并发配额重拉消费线程；清单没变时是空操作 */
    void refresh();

    /** 停止领新任务；{@code waitInFlight} 为真时最多等在途任务 60 秒 */
    void shutdown(boolean waitInFlight);
}
