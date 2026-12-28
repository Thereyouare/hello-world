package plus.fire.frame.modules.message.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.device.mapper.NodeTopicSubMapper;
import plus.fire.frame.modules.message.service.OffsetReporter;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 位点报表：把每个分区「已提交到哪、最新在哪、差多少」写进 {@code b_node_topic_sub}。
 *
 * <p>控制面靠这张表看单个节点的积压，所以这里只管记录，不管消费推进——
 * 位点真正提交由消费循环决定，本类只读 {@code consumer.committed(...)} 的结果。</p>
 *
 * <p>只在消费批次完成后回写：空闲期周期上报的 upsert 日志会淹没业务写库痕迹，排障时反被干扰；
 * 空闲很久后恢复消费时，节流判断还能避免积压报表与位点提交挤在同一个瞬间。
 * 配额暂停/长期空闲期间 lag 停留在最后一批的值，属已知口径。</p>
 */
@Slf4j
@Component
public class OffsetReporterImpl implements OffsetReporter {

    /** 位点回写间隔的兜底值（秒）：配置未给或非法时用它 */
    private static final int FALLBACK_INTERVAL_SECONDS = 30;

    private final FrameProperties properties;
    private final NodeTopicSubMapper topicSubMapper;
    private final HeartbeatService heartbeatService;
    private final SubscriptionManager subscriptions;

    /** 多线程共用的节流时间戳；多报几次无副作用，少报会让控制面看不到积压 */
    private final AtomicLong lastReportAt = new AtomicLong(0L);

    /** 失败只 warn 一次，之后降为 debug，避免每 30 秒 × N 分区刷屏 */
    private final AtomicBoolean failureLogged = new AtomicBoolean(false);

    public OffsetReporterImpl(FrameProperties properties,
                          NodeTopicSubMapper topicSubMapper,
                          HeartbeatService heartbeatService,
                          SubscriptionManager subscriptions) {
        this.properties = properties;
        this.topicSubMapper = topicSubMapper;
        this.heartbeatService = heartbeatService;
        this.subscriptions = subscriptions;
    }

    /**
     * 到点就报一次。
     *
     * @param force 一批消息刚处理完时强制报，让控制面立刻看到这一批的推进
     */
    public void reportIfDue(Consumer<String, String> consumer, boolean force) {
        long now = System.currentTimeMillis();
        long intervalMs = intervalSeconds() * 1000L;
        long last = lastReportAt.get();
        if (!force && now - last < intervalMs) {
            return;
        }
        // 并发下多个线程可能同时越过判断，最后一次写入为准，重复写库代价可接受
        if (!force && !lastReportAt.compareAndSet(last, now)) {
            return;
        }
        if (force) {
            lastReportAt.set(now);
        }
        report(consumer);
    }

    /**
     * 回写间隔（秒）。
     *
     * <p>这段代码跑在消费线程每一页 poll 之后，配置被写成非数字时不能抛：
     * 一次 {@code NumberFormatException} 就能让这条消费线程退休。按「未配置」处理成 30 秒。</p>
     */
    long intervalSeconds() {
        Integer configured = properties.getKafka().getOffsetReportIntervalSeconds();
        if (configured != null && configured > 0) {
            return configured;
        }
        return FALLBACK_INTERVAL_SECONDS;
    }

    /** 回写本线程所持分区的位点与积压，供控制面看 lag */
    void report(Consumer<String, String> consumer) {
        var assignment = consumer.assignment();
        if (assignment == null || assignment.isEmpty()) {
            return;
        }
        List<TopicPartition> partitions = new ArrayList<>(assignment);
        Map<TopicPartition, OffsetAndMetadata> committed =
                consumer.committed(assignment, Duration.ofSeconds(3));
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions, Duration.ofSeconds(3));
        LocalDateTime now = LocalDateTime.now();
        for (TopicPartition partition : partitions) {
            OffsetAndMetadata metadata = committed.get(partition);
            long current = metadata == null ? 0L : metadata.offset();
            long end = endOffsets.getOrDefault(partition, current);
            long lag = Math.max(end - current, 0L);
            upsert(partition, current, end, lag, now);
        }
    }

    private void upsert(TopicPartition partition, long current, long end, long lag, LocalDateTime now) {
        try {
            topicSubMapper.upsert(heartbeatService.nodeId(), heartbeatService.nodeCode(),
                    partition.topic(), subscriptions.consumerGroup(), partition.partition() + 1,
                    current, end, lag, now, now);
        } catch (Exception e) {
            warnOnce("位点回写失败 " + partition.topic() + ":" + partition.partition(), e);
        }
    }

    private void warnOnce(String action, Exception e) {
        if (failureLogged.compareAndSet(false, true)) {
            log.warn("{}（后续同类错误降为 debug）：{}", action, e.getMessage());
        } else {
            log.debug("{}：{}", action, e.getMessage());
        }
    }
}
