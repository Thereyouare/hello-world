package plus.fire.frame.modules.device.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import plus.fire.frame.modules.node.domain.entity.NodeGuardPolicy;

/**
 * 读节点生效的过载保护策略（{@code b_node_guard_policy}），执行端只读。
 *
 * <p>SQL 统一放 {@code resources/mapper/NodeGuardPolicyMapper.xml}。</p>
 */
@Mapper
public interface NodeGuardPolicyMapper {

    /**
     * 取本节点生效的策略：单节点（scope_type=2）优先，其次所属分组（scope_type=1）。
     *
     * <p>{@code status='1'} 才生效；{@code groupId} 为 null 时分组分支自然不会命中
     * （SQL 里 {@code group_id = null} 恒为 unknown），等价于「没有分组策略」。</p>
     *
     * @param nodeId  本节点主键
     * @param groupId 本节点所属分组主键，可空
     * @return 没有绑定任何启用中的策略时返回 {@code null}
     */
    NodeGuardPolicy selectEffective(@Param("nodeId") Long nodeId, @Param("groupId") Long groupId);
}
