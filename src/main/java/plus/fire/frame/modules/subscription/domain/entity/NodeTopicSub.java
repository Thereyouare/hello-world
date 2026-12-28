package plus.fire.frame.modules.subscription.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 节点订阅关系与消费位点（b_node_topic_sub）。
 *
 * <p>记录"哪个节点订阅了哪个 topic、消费到哪、积压多少"，是控制面看各节点消费健康的依据。
 * 唯一键 {@code uk_node_topic}（node_id + topic_name），同一节点同一 topic 只保留一行，
 * 切换订阅时按 upsert 维护。</p>
 *
 * <p><b>执行端边界</b>：INSERT/UPDATE（upsert）；不删除。</p>
 */
@Data
@TableName("b_node_topic_sub")
public class NodeTopicSub {

    /** 主键（雪花 id，列无自增，写库必须自带） */
    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 节点主键（b_frame_node.id），upsert 第一键 */
    private Long nodeId;
    /** 节点编码 */
    private String nodeCode;
    /** 订阅的 topic 名，upsert 第二键 */
    private String topicName;
    /** Kafka 消费组名 */
    private String consumerGroup;
    /** topic 分区数 */
    private Integer partitionCount;
    /** 当前消费位点 */
    private Long currentOffset;
    /** 最新位点 */
    private Long latestOffset;
    /** 积压数（对应列 backlog_count） */
    private Long backlogCount;
    /** 最近一次消费时间 */
    private LocalDateTime lastConsumeTime;
    /** 位点采集时间 */
    private LocalDateTime collectTime;
}
