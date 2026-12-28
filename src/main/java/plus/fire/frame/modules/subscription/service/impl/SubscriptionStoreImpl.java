package plus.fire.frame.modules.subscription.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.subscription.SubscriptionPaths;
import plus.fire.frame.modules.subscription.domain.entity.TopicSubscription;
import plus.fire.frame.modules.subscription.service.SubscriptionStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * 订阅清单落盘：{topic-dir}/topics.json，重启后仍能按上次清单订阅。
 *
 * <p>写盘先落 {@code topics.json.part} 再原子改名：进程在写一半时被 kill，
 * 留下的只是 .part，正式文件仍是上一版完整清单。</p>
 */
@Slf4j
@Component
public class SubscriptionStoreImpl implements SubscriptionStore {

    private final FrameProperties properties;
    private final ObjectMapper objectMapper;

    public SubscriptionStoreImpl(FrameProperties properties, ObjectMapper objectMapper) {
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public Path file() {
        return SubscriptionPaths.topicsFile(properties);
    }

    /** 读清单；文件缺失或内容损坏都按空清单处理，由调用方回落到库里的期望值 */
    public TopicSubscription load() {
        Path path = file();
        if (!Files.isRegularFile(path)) {
            return new TopicSubscription();
        }
        try {
            TopicSubscription subscription = objectMapper.readValue(Files.readAllBytes(path), TopicSubscription.class);
            return subscription == null ? new TopicSubscription() : subscription;
        } catch (IOException e) {
            log.warn("本地订阅清单读取失败（{}），按空清单继续：{}", path, e.getMessage());
            return new TopicSubscription();
        }
    }

    /** 写清单；失败直接抛出，由调用方决定是放弃本次变更还是继续用内存值 */
    public void save(TopicSubscription subscription) {
        Path path = file();
        if (subscription.getUpdatedAt() == null) {
            subscription.setUpdatedAt(LocalDateTime.now().toString());
        }
        Path tmp = path.resolveSibling("topics.json.part");
        try {
            Files.createDirectories(path.getParent());
            Files.write(tmp, objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(subscription));
            try {
                Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
            }
            log.info("订阅清单已落盘 {}：{}", path, subscription.getTopics());
        } catch (IOException e) {
            throw new IllegalStateException("订阅清单落盘失败 " + path + "：" + e.getMessage(), e);
        }
    }

    /** 清单里的 Topic 列表，读不到就是空表 */
    public List<String> loadTopics() {
        List<String> topics = load().getTopics();
        return topics == null ? new ArrayList<>() : topics;
    }
}
