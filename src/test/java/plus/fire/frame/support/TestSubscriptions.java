package plus.fire.frame.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.subscription.domain.entity.TopicSubscription;
import plus.fire.frame.modules.subscription.service.impl.SubscriptionStoreImpl;

import java.time.LocalDateTime;
import java.util.List;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;
import plus.fire.frame.modules.subscription.service.impl.SubscriptionManagerImpl;

/**
 * 单测脚手架：不落盘、不连中间件，直接把 {@link NodeRuntime}、{@link SubscriptionManager}
 * 这类需要外部依赖的组件构造出来。
 */
public final class TestSubscriptions {

    private TestSubscriptions() {
    }

    /**
     * 只在内存里存清单的落盘器：单测既不写磁盘也不留临时文件。
     *
     * <p>同时记下最近一次保存的内容，供用例断言「到底有没有落盘」——有些路径
     * （例如跟随节点表恢复清单）本来就不该落盘，用真实文件很难区分。</p>
     */
    public static final class MemoryStore extends SubscriptionStoreImpl {

        private TopicSubscription current = new TopicSubscription();

        private TopicSubscription saved;

        private boolean failOnSave;

        public MemoryStore(FrameProperties properties) {
            super(properties, new ObjectMapper());
        }

        @Override
        public TopicSubscription load() {
            return current;
        }

        @Override
        public void save(TopicSubscription subscription) {
            if (failOnSave) {
                throw new IllegalStateException("模拟落盘失败（单测）");
            }
            if (subscription.getUpdatedAt() == null) {
                subscription.setUpdatedAt(LocalDateTime.now().toString());
            }
            saved = subscription;
            current = subscription;
        }

        /** 直接预置一份「上次运行留下的清单」 */
        public void preset(String... topics) {
            TopicSubscription subscription = new TopicSubscription();
            subscription.setTopics(new java.util.ArrayList<>(List.of(topics)));
            current = subscription;
        }

        public TopicSubscription saved() {
            return saved;
        }

        public void failOnSave(boolean fail) {
            this.failOnSave = fail;
        }
    }

    /** 内存落盘器，可传入以便用例断言落盘结果 */
    public static MemoryStore memoryStore(FrameProperties properties) {
        return new MemoryStore(properties);
    }

    public static SubscriptionManager create(FrameProperties properties) {
        return new SubscriptionManagerImpl(memoryStore(properties), properties, "192.168.100.53:9092");
    }

    public static SubscriptionManager create(FrameProperties properties, MemoryStore store) {
        return new SubscriptionManagerImpl(store, properties, "192.168.100.53:9092");
    }

    /** 造一个带清单的订阅管理器，供消费线程相关单测使用 */
    public static SubscriptionManager withTopics(FrameProperties properties, List<String> topics) {
        SubscriptionManager manager = create(properties);
        manager.replace(topics, "单测");
        return manager;
    }
}
