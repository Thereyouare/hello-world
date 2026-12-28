package plus.fire.frame.modules.subscription;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;
import plus.fire.frame.modules.subscription.service.SubscriptionStore;
import plus.fire.frame.modules.subscription.service.impl.SubscriptionManagerImpl;

/**
 * 订阅清单的装配入口：清单必须先于 NodeRuntime 存在，否则 NodeRuntime 回答不了"现在订阅了哪些 Topic"。
 *
 * <p>用 static {@code @Bean} 而不是 @Component：静态工厂在容器刷新的早期阶段就被调用，
 * 保证 {@link SubscriptionManager} 先于依赖它的组件创建。</p>
 */
@Configuration
public class SubscriptionConfig {

    @Bean
    public static SubscriptionManager subscriptionManager(
            SubscriptionStore store,
            FrameProperties properties,
            @Value("${spring.kafka.bootstrap-servers:}") String bootstrapServers) {
        return new SubscriptionManagerImpl(store, properties, bootstrapServers);
    }
}
