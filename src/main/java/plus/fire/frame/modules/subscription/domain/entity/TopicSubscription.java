package plus.fire.frame.modules.subscription.domain.entity;

import lombok.Data;

import java.util.ArrayList;
import java.util.List;

/**
 * 本地订阅清单（内存态），落盘到 {@code {jar}/node/topics.json}。
 *
 * <p>订阅清单只认控制面 H3 下发（先加后减的完整清单），执行端不自行订阅配置文件里的固定
 * topic。清单落盘是为了重启后恢复订阅，与 Kafka 消费组位点无关。</p>
 */
@Data
public class TopicSubscription {

    /** 订阅的 topic 列表（完整清单，非增量） */
    private List<String> topics = new ArrayList<>();
    /** Kafka 消费组名（落盘恢复订阅用） */
    private String consumerGroup;
    /** Kafka 集群地址（落盘恢复订阅用） */
    private String bootstrapServers;
    /** 清单更新时间（字符串，落盘用） */
    private String updatedAt;

    /** @return 清单是否为空（无任何订阅 topic） */
    public boolean isEmpty() {
        return topics == null || topics.isEmpty();
    }
}
