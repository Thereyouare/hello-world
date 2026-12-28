package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import plus.fire.frame.modules.node.domain.entity.FrameNode;

/**
 * 执行节点表访问。心跳只写快照列。
 *
 * <p>SQL 统一放 {@code resources/mapper/FrameNodeMapper.xml}。</p>
 */
@Mapper
public interface FrameNodeMapper extends BaseMapper<FrameNode> {

    /**
     * 按 node_name 查节点行（逻辑删除行排除）。
     *
     * @param nodeName 节点名
     * @return 节点行；不存在返回 null
     */
    FrameNode selectByNodeName(@Param("nodeName") String nodeName);

    /**
     * H4 下发的磁盘告警水位落库到本节点行：磁盘保护是节点级的，重启后不丢。
     * 执行端边界内只更新这一列（与 only update last_heartbeat_time 同属运行参数，不动业务列）。
     *
     * @return 影响行数
     */
    int updateDiskWarnPercent(@Param("nodeName") String nodeName, @Param("diskWarnPercent") Integer diskWarnPercent);
}
