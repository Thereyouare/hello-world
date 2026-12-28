package plus.fire.frame.modules.device.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDateTime;

/**
 * 消息主表消费状态回写（只改 {@code msg_status}/{@code consume_start_time}/{@code consume_time}/
 * {@code fail_reason}/{@code node_id}）与按节点终态统计。
 *
 * <p>{@code update_time} 由表上的 {@code on update current_timestamp} 自动维护，SQL 里不再重复写——
 * 写库边界只放行 5 列，多写一列就等于越界。</p>
 *
 * <p>SQL 统一放 {@code resources/mapper/MqMessageMapper.xml}；本接口不绑定实体
 * （写语句都是按主键的标量 UPDATE，无单表 CRUD 需求）。</p>
 */
@Mapper
public interface MqMessageMapper {

    /**
     * 原子领取：只有仍处于「可领取」状态的消息才能被置为消费中，领取即写入 node_id 归属。
     *
     * <p>{@code where msg_status in (...)} 是与执行判定的同一条语句，不是先查后改——
     * 两个节点同时拿到同一条消息时，只有一个能更新到行（影响行数 1），另一个拿到 0 就安静退出。</p>
     *
     * @param msgId     消息行主键
     * @param consuming 目标状态（消费中 1）
     * @param claimable 可领取状态集合（来自 {@code FrameConstants.claimableCodes()}，不在此处写字面量）
     * @param time      领取时间
     * @param nodeId    本节点主键（b_frame_node.id，领取即归属，供按节点统计）
     * @return 影响行数：1 表示本条消息归我了，0 表示已被别的线程领走或已是终态
     */
    int markConsuming(@Param("msgId") Long msgId,
                      @Param("consuming") String consuming,
                      @Param("claimable") String[] claimable,
                      @Param("time") LocalDateTime time,
                      @Param("consumeNodeId") Long nodeId);

    /**
     * 收口消息状态：成功写 3、失败写 4；{@code fail_reason} 是 char(1)，只接单个失败码。
     *
     * @return 影响行数
     */
    int markFinished(@Param("msgId") Long msgId,
                     @Param("msgStatus") String msgStatus,
                     @Param("failReason") String failReason,
                     @Param("time") LocalDateTime time);

    /**
     * 按节点统计某终态（3 已消费 / 4 最终失败）的消息行数——consumedTotal/failedTotal 的真源。
     *
     * <p>低频调用（快照/心跳时），不在消息处理路径上；node_id 为空的历史行不计入任何节点。</p>
     *
     * @param nodeId    本节点主键（b_frame_node.id）
     * @param msgStatus 终态状态码（FrameConstants.MSG_STATUS_*）
     * @return 该节点该状态的消息行数
     */
    long countByNodeAndStatus(@Param("consumeNodeId") Long nodeId, @Param("msgStatus") String msgStatus);
}
