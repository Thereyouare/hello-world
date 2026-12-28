package plus.fire.frame.modules.subscription.service;

import plus.fire.frame.modules.subscription.domain.entity.TopicSubscription;

import java.util.List;

/**
 * 订阅清单契约：本节点当前要消费哪些 Topic、用哪个消费组、连哪个集群。
 *
 * <p>清单只有这一个写者：控制面下发（切换/停止订阅）、启动恢复、心跳跟随库变更、过载恢复，
 * 全部走这里落内存并落盘，消费线程只读 {@link #topics()} 决定要不要重拉。</p>
 */
public interface SubscriptionManager {

    /** 注册清单变化后的重拉回调 */
    void onChanged(Runnable refreshSignal);

    /** 当前清单的只读副本 */
    List<String> topics();

    /** 是否没有可消费的 Topic */
    boolean isEmpty();

    /** 整体替换清单；落盘失败直接抛出且内存不切换 */
    void replace(List<String> newTopics, String reason);

    /** 计算移除指定 Topic 后的剩余清单（不落内存、不落盘） */
    List<String> remove(List<String> removed);

    /** H2 停止订阅：从当前清单移除指定 Topic；不传视为全停 */
    List<String> stopTopics(List<String> requested);

    /** H3 切换订阅：完整清单替换 */
    void switchTopics(List<String> newTopics);

    /** 清空清单 */
    void clear(String reason);

    /** 只替换内存、不落盘 */
    void restoreInMemory(List<String> restored, String reason);

    /** 生效的消费组 */
    String consumerGroup();

    void setConsumerGroup(String group);

    /** 生效的 Kafka 地址 */
    String bootstrapServers();

    void setBootstrapServers(String servers);

    /** 启动时从 topics.json 恢复；文件缺失或损坏时返回空表 */
    TopicSubscription load();
}
