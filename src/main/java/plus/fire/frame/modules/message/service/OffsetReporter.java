package plus.fire.frame.modules.message.service;

import org.apache.kafka.clients.consumer.Consumer;

/**
 * 位点上报契约：把每个分区已提交位点与积压写入 {@code b_node_topic_sub}。
 */
public interface OffsetReporter {

    /**
     * 到点就报一次。
     *
     * @param force 一批消息刚处理完时强制报，让控制面立刻看到这一批的推进
     */
    void reportIfDue(Consumer<String, String> consumer, boolean force);
}
