package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.toolkit.IdWorker;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDateTime;

/**
 * 节点订阅关系与消费位点 upsert。唯一键 uk_node_topic(node_id, topic_name)。
 *
 * <p>{@code b_node_topic_sub.id} 是 {@code bigint not null} 且<b>没有自增</b>（全库主键都由
 * MyBatis-Plus 的 {@code ASSIGN_ID} 雪花算法生成），所以写库时必须自己带主键；
 * 下面那个 10 参数的 {@link #upsert} 重载就是给调用方省掉这一步，别直接传 {@code null} ——
 * 那会得到 {@code Field 'id' doesn't have a default value}。</p>
 *
 * <p>SQL 统一放 {@code resources/mapper/NodeTopicSubMapper.xml}。</p>
 */
@Mapper
public interface NodeTopicSubMapper {

    /**
     * 订阅关系与消费位点 upsert：命中唯一键走 update 分支，id 不参与更新，不会覆盖旧主键。
     *
     * @param id 主键（雪花 id，必须非空）
     * @return 影响行数（insert 或 update 各记 1）
     */
    int upsert(@Param("id") Long id,
               @Param("nodeId") Long nodeId,
               @Param("nodeCode") String nodeCode,
               @Param("topicName") String topicName,
               @Param("consumerGroup") String consumerGroup,
               @Param("partitionCount") Integer partitionCount,
               @Param("currentOffset") Long currentOffset,
               @Param("latestOffset") Long latestOffset,
               @Param("backlogCount") Long backlogCount,
               @Param("lastConsumeTime") LocalDateTime lastConsumeTime,
               @Param("collectTime") LocalDateTime collectTime);

    /**
     * 调用方只给业务字段，主键在这里用雪花算法生成；命中唯一键走 update 分支，id 不参与更新，不会覆盖旧主键。
     */
    default int upsert(Long nodeId,
                       String nodeCode,
                       String topicName,
                       String consumerGroup,
                       Integer partitionCount,
                       Long currentOffset,
                       Long latestOffset,
                       Long backlogCount,
                       LocalDateTime lastConsumeTime,
                       LocalDateTime collectTime) {
        return upsert(IdWorker.getId(), nodeId, nodeCode, topicName, consumerGroup, partitionCount,
                currentOffset, latestOffset, backlogCount, lastConsumeTime, collectTime);
    }
}
