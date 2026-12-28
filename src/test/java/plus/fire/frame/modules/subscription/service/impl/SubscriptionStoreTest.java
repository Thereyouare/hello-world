package plus.fire.frame.modules.subscription.service.impl;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.subscription.domain.entity.TopicSubscription;
import plus.fire.frame.modules.subscription.service.SubscriptionStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 订阅清单落到本地文件。执行端重启后靠它知道该订哪些 Topic，不用向控制面反查。
 */
class SubscriptionStoreTest {

    private Path tempDir;
    private FrameProperties properties;
    private SubscriptionStore store;

    @BeforeEach
    void setUp() throws IOException {
        tempDir = Files.createTempDirectory("frame-sub-test");
        properties = new FrameProperties();
        properties.getControl().setTopicDir(tempDir.resolve("node").toString());
        store = new SubscriptionStoreImpl(properties, plus.fire.frame.modules.message.service.KafkaSubscriber.newMapper());
    }

    @AfterEach
    void tearDown() throws IOException {
        if (tempDir != null && Files.exists(tempDir)) {
            try (var paths = Files.walk(tempDir)) {
                paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ignored) {
                        // 清理失败不影响用例结论
                    }
                });
            }
        }
    }

    @Test
    void 没有清单时返回空列表() {
        assertThat(store.loadTopics()).isEmpty();
    }

    @Test
    void 保存后能原样读回() throws IOException {
        TopicSubscription subscription = new TopicSubscription();
        subscription.setTopics(List.of("frame-task", "frame-task-report"));
        subscription.setConsumerGroup("frame-node-group");
        subscription.setBootstrapServers("192.168.2.126:9092");

        store.save(subscription);
        assertThat(store.loadTopics()).containsExactly("frame-task", "frame-task-report");

        String text = Files.readString(store.file());
        assertThat(text).contains("frame-node-group");
        assertThat(text).contains("192.168.2.126:9092");
        assertThat(text).contains("updatedAt").contains("frame-task-report");
    }

    @Test
    void 保存后不留临时文件() throws IOException {
        TopicSubscription subscription = new TopicSubscription();
        subscription.setTopics(List.of("frame-task"));

        store.save(subscription);

        try (var files = Files.list(tempDir.resolve("node"))) {
            assertThat(files.map(p -> p.getFileName().toString())).containsExactly("topics.json");
        }
    }

    @Test
    void 清单文件损坏时按空清单处理() throws IOException {
        Path dir = tempDir.resolve("node");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("topics.json"), "{broken");

        assertThat(store.loadTopics()).isEmpty();
    }

    @Test
    void 信封解析出八字段() throws Exception {
        String raw = """
                {"msgId":1001,"taskId":2002,"taskNo":"FT001","deviceCode":"DEV001",
                 "secrets":{"deviceKey":"k1","memberKey":"k2","appKeys":{"smoke":"a1"}}}
                """;

        TaskEnvelope envelope = plus.fire.frame.modules.message.service.KafkaSubscriber.newMapper().readValue(raw, TaskEnvelope.class);

        assertThat(envelope).isNotNull();
        assertThat(envelope.getMsgId()).isEqualTo(1001L);
        assertThat(envelope.getTaskId()).isEqualTo(2002L);
        assertThat(envelope.getTaskNo()).isEqualTo("FT001");
        assertThat(envelope.getDeviceCode()).isEqualTo("DEV001");
        assertThat(envelope.getSecrets().getDeviceKey()).isEqualTo("k1");
        assertThat(envelope.getSecrets().getMemberKey()).isEqualTo("k2");
        assertThat(envelope.getSecrets().getAppKeys()).containsEntry("smoke", "a1");
    }

    @Test
    void 信封解析失败返回空() {
        assertThat(parseQuietly("{broken")).isNull();
        assertThat(parseQuietly("")).isNull();
        assertThat(parseQuietly(null)).isNull();
    }

    private static TaskEnvelope parseQuietly(String raw) {
        try {
            return plus.fire.frame.modules.message.service.KafkaSubscriber.parseEnvelope(raw);
        } catch (Exception e) {
            return null;
        }
    }

    @Test
    void 信封里不认的字段被忽略而不报错() throws Exception {
        String raw = "{\"msgId\":1,\"taskNo\":\"FT9\",\"unknownField\":\"x\"}";

        TaskEnvelope envelope = plus.fire.frame.modules.message.service.KafkaSubscriber.newMapper().readValue(raw, TaskEnvelope.class);

        assertThat(envelope).isNotNull();
        assertThat(envelope.getTaskNo()).isEqualTo("FT9");
    }
}
