package plus.fire.frame.modules.subscription.service;

import plus.fire.frame.modules.subscription.domain.entity.TopicSubscription;

import java.nio.file.Path;
import java.util.List;

/**
 * 订阅清单落盘契约：{topic-dir}/topics.json，重启后按上次清单恢复订阅。
 */
public interface SubscriptionStore {

    /** 清单文件路径 */
    Path file();

    /** 读清单；文件缺失或内容损坏都按空清单处理 */
    TopicSubscription load();

    /** 写清单；失败直接抛出 */
    void save(TopicSubscription subscription);

    /** 清单里的 Topic 列表，读不到就是空表 */
    List<String> loadTopics();
}
