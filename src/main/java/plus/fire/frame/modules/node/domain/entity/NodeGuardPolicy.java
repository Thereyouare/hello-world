package plus.fire.frame.modules.node.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

/**
 * 节点过载保护策略（b_node_guard_policy），执行端只读。
 *
 * <p>控制面按「节点分组（scope_type=1）」或「单节点（scope_type=2）」维护，节点级优先；
 * 本节点没有任何启用中的策略时，执行端<b>不做</b> CPU/内存过载自保。</p>
 *
 * <p><b>执行端边界</b>：只读（SELECT），不写。</p>
 */
@Data
@TableName("b_node_guard_policy")
public class NodeGuardPolicy {

    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 策略名称 */
    private String policyName;

    /** 生效范围：1 节点分组，2 单节点 */
    private String scopeType;

    /** 分组主键（scope_type=1 时生效） */
    private Long groupId;
    /** 节点主键（scope_type=2 时生效） */
    private Long nodeId;

    /** CPU 告警阈值（%） */
    private Integer cpuWarn;
    /** CPU 熔断阈值（%） */
    private Integer cpuFuse;
    /** 内存告警阈值（%） */
    private Integer memWarn;
    /** 内存熔断阈值（%） */
    private Integer memFuse;
    /** CPU 恢复阈值（%） */
    private Integer cpuRecover;
    /** 内存恢复阈值（%） */
    private Integer memRecover;
    /** 连续超阈值次数：达到才触发熔断，避免抖动误判 */
    private Integer continuousCount;

    /** 熔断动作：1 暂停领取新任务，2 暂停消费并挂起，3 全部停止 */
    private String fuseAction;

    /** 1 启用，0 停用 */
    private String status;

    /** 备注 */
    private String remark;
    /** 租户编号 */
    private String tenantId;

    /**
     * 策略签名：id + 五个判定字段，心跳里用它判断「控制面是否改过策略」，值没变就不重复应用。
     *
     * @return id 与阈值字段拼成的唯一签名串
     */
    public String signature() {
        return id + "|" + cpuFuse + "|" + cpuRecover + "|" + memFuse + "|" + memRecover + "|" + continuousCount;
    }
}
