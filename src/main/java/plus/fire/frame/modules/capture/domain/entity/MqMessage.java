package plus.fire.frame.modules.capture.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 消息主表（{@code b_mq_message}）实体——消费状态机的载体，执行端只写 5 列。
 *
 * <p><b>读写边界（AGENTS §5）</b>：UPDATE 仅 {@code msg_status / consume_start_time /
 * consume_time / fail_reason / node_id}，SELECT 允许；其余列是控制面投递时写好的业务快照，
 * 执行端不读不写，因此本实体<b>只声明执行端已知且允许触碰的列</b>，
 * 未声明的列不代表表里没有，只是执行端边界外。</p>
 *
 * <p><b>能力边界</b>：不绑定 BaseMapper（{@code MqMessageMapper} 是纯 SQL 接口，
 * 无单表 CRUD 需求）；实体存在是为了满足"表 → 实体 + Mapper + XML"的统一形态，
 * 以及未来若有 SELECT 需求时的映射载体。</p>
 */
@Data
@TableName("b_mq_message")
public class MqMessage {

    /** 主键，与 K1 信封、算法结果回调信封的 msgId 同源 */
    @TableId(type = IdType.AUTO)
    private Long id;

    /** 消息状态：0 待消费 1 消费中 2 待重试 3 已消费 4 最终失败（FrameConstants.MSG_STATUS_*） */
    private String msgStatus;

    /** 领取时间：claim 原子领取时写入 */
    @TableField("consume_start_time")
    private LocalDateTime consumeStartTime;

    /** 收口时间：成功(3)/最终失败(4)时写入 */
    @TableField("consume_time")
    private LocalDateTime consumeTime;

    /** 失败码，char(1)，只接单个码字符；成功时为 null */
    @TableField("fail_reason")
    private String failReason;

    /** 归属节点 = b_frame_node.id：claim 领取时写入，consumedTotal/failedTotal 按它统计 */
    @TableField("consume_node_id")
    private Long consumeNodeId;

    /** 表上 on update current_timestamp 自动维护，SQL 不显式写 */
    private LocalDateTime updateTime;
}
