package plus.fire.frame.modules.subscription.service.impl;

import org.springframework.beans.factory.annotation.Value;
import lombok.extern.slf4j.Slf4j;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.subscription.domain.entity.TopicSubscription;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;
import plus.fire.frame.modules.subscription.service.SubscriptionStore;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * 订阅清单——<b>本节点当前要消费哪些 Topic、用哪个消费组、连哪个集群</b>。
 *
 * <p>清单只有这一个写者。控制面下发（切换/停止订阅）、启动时从节点表与本地文件恢复、
 * 心跳跟随库变更、过载恢复，全部走这里落内存并落盘，
 * 消费线程只读 {@link #topics()} 决定要不要重拉。</p>
 *
 * <p>落盘文件是重启后的第一手依据：控制面暂时连不上时，仍按上次下发的清单继续消费。</p>
 */
@Slf4j
public final class SubscriptionManagerImpl implements SubscriptionManager {

    private final SubscriptionStore store;
    private final FrameProperties properties;

    /** 配置文件与启动参数给的下发前默认集群地址 */
    private final String bootstrapServersDefault;

    /** 清单变化后触发的重拉动作，由消费线程在构造时回填；未回填时是空操作 */
    private volatile Runnable refreshSignal = () -> {
    };

    private volatile List<String> topics = List.of();
    private volatile String consumerGroup;
    private volatile String bootstrapServers;

    public SubscriptionManagerImpl(SubscriptionStore store, FrameProperties properties,
                                @Value("${spring.kafka.bootstrap-servers:}") String defaults) {
        this.store = store;
        this.properties = properties;
        this.consumerGroup = properties.getKafka().getConsumerGroup();
        this.bootstrapServersDefault = defaults;
        // 启动即从盘上接住上次下发的清单：控制面暂时连不上时，节点仍按上次的 Topic 继续消费
        TopicSubscription restored = store.load();
        if (restored != null && restored.getTopics() != null) {
            this.topics = normalize(restored.getTopics());
        }
        if (restored != null && restored.getConsumerGroup() != null && !restored.getConsumerGroup().isBlank()) {
            this.consumerGroup = restored.getConsumerGroup();
        }
        if (restored != null && restored.getBootstrapServers() != null
                && !restored.getBootstrapServers().isBlank()) {
            this.bootstrapServers = restored.getBootstrapServers();
        }
    }

    /**
     * 消费线程在构造时回填，形成「清单变化 → 重拉消费线程」的单向回调。
     *
     * <p>清单变化必须立刻反映到消费线程：等到下一拍心跳才重拉，
     * 期间新 Topic 上的任务没人消费，旧 Topic 又还在拉。
     * 本类不直接依赖消费线程，靠这个回调把方向固定成单向，避免两边互相注入。</p>
     */
    public void onChanged(Runnable refreshSignal) {
        this.refreshSignal = refreshSignal == null ? () -> {
        } : refreshSignal;
    }

    /** 当前清单的只读副本，消费线程按它起分区线程 */
    public List<String> topics() {
        return topics;
    }

    /** 是否没有可消费的 Topic */
    public boolean isEmpty() {
        return topics.isEmpty();
    }

    /**
     * 整体替换清单（控制面下发的是完整清单，不是增量）。
     *
     * <p>落盘失败直接抛出，内存不切换：内存里换成新 Topic、重启后又退回旧清单，
     * 会让「下发了但没生效」这件事在重启前完全看不出来。</p>
     */
    public void replace(List<String> newTopics, String reason) {
        List<String> normalized = normalize(newTopics);
        if (normalized.equals(topics)) {
            log.info("订阅清单无变化（{}）：{}", reason, normalized);
            return;
        }
        persist(normalized, consumerGroup(), bootstrapServers(), reason);
        topics = normalized;
        log.info("订阅清单已切换（{}）：{}", reason, normalized);
        signal();
    }

    /** 从清单里移除指定 Topic，用于 H2 停止订阅 */
    public List<String> remove(List<String> removed) {
        Set<String> remain = new LinkedHashSet<>(topics);
        if (removed == null || removed.isEmpty()) {
            remain.clear();
        } else {
            remain.removeAll(normalize(removed));
        }
        return new ArrayList<>(remain);
    }

    /**
     * H2 停止订阅（差集语义）：从当前清单移除指定 Topic；不传 Topic 视为全停。
     *
     * <p>把「减哪些、剩哪些」的判断收回订阅服务：HTTP 层只透传参数，
     * 避免控制面换一种下发形态（增量/全量）时规则在两层各写一份。</p>
     *
     * @return 本次被移除的 Topic（全停时返回移除前的完整清单）
     */
    public List<String> stopTopics(List<String> requested) {
        List<String> before = topics;
        if (requested == null || requested.isEmpty()) {
            clear("停止订阅");
            return before;
        }
        replace(remove(requested), "停止订阅");
        return requested;
    }

    /** H3 切换订阅（替换语义）：完整清单替换；空清单由调用方拒绝，这里不兜底 */
    public void switchTopics(List<String> newTopics) {
        replace(newTopics, "切换订阅");
    }

    /** 清空清单，用于 H2 不带 Topic 时的全停 */
    public void clear(String reason) {
        persist(List.of(), consumerGroup(), bootstrapServers(), reason);
        topics = List.of();
        log.info("订阅清单已清空（{}）", reason);
        signal();
    }

    /** 只替换内存、不落盘：重启后仍按上次落盘的清单恢复 */
    public void restoreInMemory(List<String> restored, String reason) {
        List<String> normalized = normalize(restored);
        if (normalized.equals(topics)) {
            return;
        }
        topics = normalized;
        log.info("订阅清单已恢复（{}）：{}", reason, normalized);
        signal();
    }

    /** 消费组：H3 下发过就用下发的，否则用配置文件里的默认组 */
    public String consumerGroup() {
        String group = consumerGroup;
        return group == null || group.isBlank() ? properties.getKafka().getConsumerGroup() : group;
    }

    public void setConsumerGroup(String group) {
        if (group != null && !group.isBlank() && !group.equals(consumerGroup)) {
            log.info("消费组切换为 {}", group);
            consumerGroup = group;
        }
    }

    /** Kafka 地址：H3 下发过就用下发的，否则用配置文件与启动参数的值 */
    public String bootstrapServers() {
        String servers = bootstrapServers;
        return servers == null || servers.isBlank() ? bootstrapServersDefault : servers;
    }

    public void setBootstrapServers(String servers) {
        if (servers != null && !servers.isBlank() && !servers.equals(bootstrapServers)) {
            log.info("Kafka 集群地址切换为 {}", servers);
            bootstrapServers = servers;
        }
    }

    /** 启动时从 topics.json 恢复；文件缺失或损坏时返回空表 */
    public TopicSubscription load() {
        return store.load();
    }

    private void persist(List<String> newTopics, String group, String servers, String reason) {
        TopicSubscription subscription = new TopicSubscription();
        subscription.setTopics(new ArrayList<>(newTopics));
        subscription.setConsumerGroup(group);
        subscription.setBootstrapServers(servers);
        store.save(subscription);
        log.debug("订阅清单已落盘（{}）：{}", reason, subscription.getTopics());
    }

    private void signal() {
        try {
            refreshSignal.run();
        } catch (RuntimeException e) {
            // 重拉失败不影响清单本身：下一拍心跳仍会按清单再做一次
            log.error("订阅清单变更后重拉消费线程失败：{}", e.getMessage(), e);
        }
    }

    /** 去空白、去重、保序 */
    private static List<String> normalize(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        Set<String> distinct = new LinkedHashSet<>();
        for (String topic : raw) {
            if (topic != null && !topic.isBlank()) {
                distinct.add(topic.trim());
            }
        }
        return List.copyOf(distinct);
    }
}
