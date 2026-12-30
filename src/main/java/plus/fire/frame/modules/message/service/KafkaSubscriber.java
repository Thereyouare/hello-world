package plus.fire.frame.modules.message.service;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import plus.fire.frame.common.contract.TaskEnvelope;

/**
 * Kafka 连接契约：造消费者与生产者、发送上行消息（算法结果回调等）。
 */
public interface KafkaSubscriber {

    /** 创建消费者：手动提交位点，组由 H3 下发值兜底 */
    Consumer<String, String> createConsumer(String groupId, String bootstrapServers);

    /**
     * 创建消费者：手动提交位点，组由 H3 下发值兜底。
     *
     * @param clientIdSuffix 同进程多消费者时区分 client-id；为空则只用节点名
     */
    Consumer<String, String> createConsumer(String groupId, String bootstrapServers, String clientIdSuffix);

    /**
     * 发送上行消息（如算法结果回调信封）：同步等 broker 确认，确认不了就抛 {@link IllegalStateException}。
     */
    void send(String topic, String key, String payload);

    /** 关闭生产者 */
    void close();

    /** 信封解析专用：控制面加字段不应让执行端解析失败 */
    static ObjectMapper newMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        return mapper;
    }

    /** 解析 K1 信封；失败抛异常由调用方记反序列化失败 */
    static TaskEnvelope parseEnvelope(String raw) throws Exception {
        return newMapper().readValue(raw, TaskEnvelope.class);
    }
}
