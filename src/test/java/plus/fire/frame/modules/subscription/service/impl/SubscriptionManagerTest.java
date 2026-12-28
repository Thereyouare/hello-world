package plus.fire.frame.modules.subscription.service.impl;
import plus.fire.frame.support.TestSubscriptions;

import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.TestFrameProperties;
import plus.fire.frame.common.contract.ControlCommand;
import plus.fire.frame.modules.subscription.domain.entity.TopicSubscription;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

/**
 * 订阅清单只有一个写者：所有改清单的动作都经这里，落盘与通知消费刷新一并完成。
 *
 * <p>要防的是「内存改了、盘上没改」和「盘改了、消费线程还在跑旧 topic」两种漂移：
 * 前者重启后读到旧清单，后者清单看着变了实际还在消费老 topic。</p>
 */
class SubscriptionManagerTest {

    private final FrameProperties properties = TestFrameProperties.create();

    @Test
    void 下发完整清单后内存与盘上都是新的() {
        TestSubscriptions.MemoryStore store = TestSubscriptions.memoryStore(properties);
        SubscriptionManager manager = TestSubscriptions.create(properties, store);

        manager.replace(List.of("fire-task", "fire-report"), "切换订阅");

        assertThat(manager.topics()).containsExactly("fire-task", "fire-report");
        assertThat(store.saved()).isNotNull();
        assertThat(store.saved().getTopics()).containsExactly("fire-task", "fire-report");
    }

    @Test
    void 清单变化会通知消费线程刷新() {
        SubscriptionManager manager = TestSubscriptions.create(properties);
        int[] calls = {0};
        manager.onChanged(() -> calls[0]++);

        manager.replace(List.of("a"), "切换订阅");

        assertThat(calls[0]).isEqualTo(1);
    }

    @Test
    void 清单没变时不重复刷新() {
        SubscriptionManager manager = TestSubscriptions.create(properties);
        manager.replace(List.of("a"), "切换订阅");
        int[] calls = {0};
        manager.onChanged(() -> calls[0]++);

        manager.replace(List.of("a"), "切换订阅");

        assertThat(calls[0])
                .as("同样的清单再下发一次不该重连消费者")
                .isZero();
    }

    @Test
    void 停止订阅按差集移除且空清单表示全停() {
        SubscriptionManager manager = TestSubscriptions.create(properties);
        manager.replace(List.of("a", "b", "c"), "切换订阅");

        manager.replace(manager.remove(List.of("b")), "停止订阅");
        assertThat(manager.topics()).containsExactly("a", "c");

        manager.clear("停止订阅");
        assertThat(manager.isEmpty()).isTrue();
    }

    @Test
    void 空白与重复的topic会被规整() {
        SubscriptionManager manager = TestSubscriptions.create(properties);

        manager.replace(List.of(" a ", "", "a", "b"), "切换订阅");

        assertThat(manager.topics()).containsExactly("a", "b");
    }

    @Test
    void 内存恢复只改内存不落盘() {
        TestSubscriptions.MemoryStore store = TestSubscriptions.memoryStore(properties);
        SubscriptionManager manager = TestSubscriptions.create(properties, store);

        manager.restoreInMemory(List.of("db-topic"), "跟随节点表");

        assertThat(manager.topics()).containsExactly("db-topic");
        assertThat(store.saved())
                .as("跟随节点表的清单不该覆盖本地盘上的文件，否则本地配置会被库里的值冲掉")
                .isNull();
    }

    @Test
    void 启动时从盘上读出上次的清单() {
        TestSubscriptions.MemoryStore store = TestSubscriptions.memoryStore(properties);
        store.preset("persisted");
        SubscriptionManager manager = TestSubscriptions.create(properties, store);

        assertThat(manager.topics()).containsExactly("persisted");
    }

    @Test
    void 消费组与集群地址可以单独下发() {
        SubscriptionManager manager = TestSubscriptions.create(properties);

        manager.setConsumerGroup("fire-extract-group");
        manager.setBootstrapServers("10.0.0.1:9092");

        assertThat(manager.consumerGroup()).isEqualTo("fire-extract-group");
        assertThat(manager.bootstrapServers()).isEqualTo("10.0.0.1:9092");
        assertThat(manager.topics()).isEmpty();
    }

    @Test
    void 落盘失败时不切内存避免内存与盘不一致() {
        TestSubscriptions.MemoryStore store = TestSubscriptions.memoryStore(properties);
        store.failOnSave(true);
        SubscriptionManager manager = TestSubscriptions.create(properties, store);

        assertThatThrownBy(() -> manager.replace(List.of("x"), "切换订阅"))
                .isInstanceOf(IllegalStateException.class);
        assertThat(manager.topics()).as("盘写不进去就不该假装已经切换").isEmpty();
    }

    @Test
    void 下发空清单再回填时能恢复订阅() {
        SubscriptionManager manager = TestSubscriptions.create(properties);

        manager.replace(List.of("fire-task"), "切换订阅");
        manager.clear("停止订阅");
        manager.replace(List.of("fire-task"), "恢复订阅");

        assertThat(manager.topics()).containsExactly("fire-task");
        assertThat(FrameConstants.CODE_OK).isZero();
    }

    @Test
    void 切换报文原样保留原因字段() {
        ControlCommand.SwitchTopic command = new ControlCommand.SwitchTopic();
        command.setTopics(new ArrayList<>(List.of("fire-task")));
        command.setReason("恢复订阅");

        assertThat(command.getTopics()).containsExactly("fire-task");
        assertThat(command.getReason()).isEqualTo("恢复订阅");
    }

    @Test
    void 清单快照是只读副本不可外部篡改() {
        SubscriptionManager manager = TestSubscriptions.create(properties);
        manager.replace(List.of("a"), "切换订阅");

        List<String> snapshot = manager.topics();

        assertThatThrownBy(() -> snapshot.add("b"))
                .as("外部拿到的是副本，改它不该影响订阅")
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(manager.topics()).containsExactly("a");
    }

    @Test
    void 落盘文件里带更新时间() {
        TestSubscriptions.MemoryStore store = TestSubscriptions.memoryStore(properties);
        SubscriptionManager manager = TestSubscriptions.create(properties, store);

        manager.replace(List.of("a"), "切换订阅");

        TopicSubscription saved = store.saved();
        assertThat(saved.getUpdatedAt()).isNotBlank();
    }
}
