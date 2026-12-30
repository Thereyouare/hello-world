package plus.fire.frame.modules.message.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.message.service.KafkaSubscriber;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Kafka 连接工厂。消费者只在收到 H3 订阅清单后才创建；生产者只发上行消息（算法结果回调信封）。
 */
@Slf4j
@Component
public class KafkaSubscriberImpl implements KafkaSubscriber {

    private final FrameProperties properties;
    private final ObjectMapper objectMapper;
    private final NodeIdentityHolder identityHolder;
    /** 集群地址，与主工程一致走 spring.kafka.bootstrap-servers */
    private final String bootstrapServers;
    private volatile KafkaProducer<String, String> producer;

    public KafkaSubscriberImpl(FrameProperties properties,
                           ObjectMapper objectMapper,
                           NodeIdentityHolder identityHolder,
                           @Value("${spring.kafka.bootstrap-servers:}") String bootstrapServers) {
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.identityHolder = identityHolder;
        this.bootstrapServers = bootstrapServers;
    }

    /** 创建消费者：手动提交位点，组由 H3 下发值兜底 */
    public Consumer<String, String> createConsumer(String groupId, String bootstrapServers) {
        return createConsumer(groupId, bootstrapServers, null);
    }

    /**
     * 创建消费者：手动提交位点，组由 H3 下发值兜底。
     *
     * <p>{@code clientIdSuffix} 用于同进程多消费者（每线程一个 consumer）时区分 client-id，
     * 便于在 Kafka 侧区分连接与堆积排查；为空则只用节点名。</p>
     */
    public Consumer<String, String> createConsumer(String groupId, String bootstrapServers, String clientIdSuffix) {
        FrameProperties.Kafka kafka = properties.getKafka();
        Properties props = new Properties();
        String servers = bootstrapServers == null || bootstrapServers.isBlank() ? this.bootstrapServers : bootstrapServers;
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,
                groupId == null || groupId.isBlank() ? kafka.getConsumerGroup() : groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(kafka.getMaxPollRecords()));
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, String.valueOf(kafka.getMaxPollIntervalMs()));
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, String.valueOf(kafka.getSessionTimeoutMs()));
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, String.valueOf(kafka.getHeartbeatIntervalMs()));
        String clientId = "frame-node-" + identityHolder.nodeName()
                + (clientIdSuffix == null || clientIdSuffix.isBlank() ? "" : "-" + clientIdSuffix);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        return new KafkaConsumer<>(props);
    }

    /**
     * 发送上行消息（算法结果回调信封）：同步等 broker 确认，确认不了就抛 {@link IllegalStateException}。
     *
     * <p>不重试、不退避：执行端不替控制面决定重试几次、退避多久。</p>
     *
     * <p><b>为什么必须 {@code get()} 而不能只 {@code send()}</b>：{@code send()} 只把消息放进
     * producer 的发送缓冲就立刻返回，真正的失败（broker 不可达、topic 不存在、消息过大）发生在
     * 发送线程里，只会进到 Future 里。<b>曾经这里不取 Future、不注册回调，信封丢没丢完全没人知道，
     * 上一行却照样打"已投递"，导致控制面永远收不到回调而执行端日志一片正常</b>。</p>
     *
     * <p>等待上限由 producer 的 {@code delivery.timeout.ms}（8 秒）兜底，另加
     * {@code frame.kafka.close-timeout-seconds} 作为本地超时，避免 broker 半死不活时把消费线程挂太久。</p>
     */
    public void send(String topic, String key, String payload) {
        long timeoutSeconds = Math.max(1, properties.getKafka().getCloseTimeoutSeconds());
        RecordMetadata metadata;
        try {
            metadata = producer().send(new ProducerRecord<>(topic, key, payload))
                    .get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            // 恢复中断位：上层（优雅停机）靠它判断要不要继续等
            Thread.currentThread().interrupt();
            throw new IllegalStateException("上行消息发送被中断：topic=" + topic, e);
        } catch (ExecutionException e) {
            // KafkaProducer 把真实原因包在 ExecutionException 里，去掉这一层再抛，日志才看得见根因
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new IllegalStateException("回调信封发送失败：topic=" + topic + " 原因=" + cause.getMessage(), cause);
        } catch (TimeoutException e) {
            throw new IllegalStateException("回调信封发送超时（" + timeoutSeconds + " 秒）：topic=" + topic, e);
        } catch (RuntimeException e) {
            // send() 自身在线程池满/已关闭时会抛，语义同样是"没发出去"
            throw new IllegalStateException("回调信封提交失败：topic=" + topic + " 原因=" + e.getMessage(), e);
        }
        log.debug("回调信封已投递 topic={} key={} partition={} offset={}",
                topic, key, metadata.partition(), metadata.offset());
    }

    private KafkaProducer<String, String> producer() {
        KafkaProducer<String, String> current = producer;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (producer == null) {
                Properties props = new Properties();
                props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
                props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                props.put(ProducerConfig.ACKS_CONFIG, "1");
                props.put(ProducerConfig.LINGER_MS_CONFIG, "0");
                props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
                props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "8000");
                producer = new KafkaProducer<>(props);
            }
            return producer;
        }
    }

    @Override
    public void close() {
        KafkaProducer<String, String> current = producer;
        producer = null;
        if (current != null) {
            current.close(Duration.ofSeconds(3));
        }
    }
}
