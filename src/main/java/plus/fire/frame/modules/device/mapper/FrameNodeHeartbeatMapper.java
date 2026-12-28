package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import plus.fire.frame.modules.node.domain.entity.FrameNode;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 节点心跳快照回写。第二层 SQL，必须排在 b_node_metric 插入之后。
 *
 * <p>SQL 统一放 {@code resources/mapper/FrameNodeHeartbeatMapper.xml}。</p>
 */
@Mapper
public interface FrameNodeHeartbeatMapper extends BaseMapper<FrameNode> {

    /**
     * 心跳快照回写：只写快照列，last_heartbeat_time 用数据库 now()。
     *
     * @return 影响行数（0 表示节点行不存在或已删除）
     */
    int updateSnapshot(@Param("nodeName") String nodeName,
                       @Param("hostIp") String hostIp,
                       @Param("hostPort") Integer hostPort,
                       @Param("cpuCores") Integer cpuCores,
                       @Param("memTotal") Long memTotal,
                       @Param("diskFree") BigDecimal diskFree,
                       @Param("agentVersion") String agentVersion,
                       @Param("imageRootDir") String imageRootDir,
                       @Param("runningTasks") Integer runningTasks,
                       @Param("cpuUsage") BigDecimal cpuUsage,
                       @Param("memUsage") BigDecimal memUsage,
                       @Param("diskUsage") BigDecimal diskUsage);

    /**
     * 控制面补发 node_code：register_time 只在首次落值（ifnull），不覆盖既有注册时间。
     *
     * @return 影响行数
     */
    int fillNodeCode(@Param("nodeId") Long nodeId, @Param("nodeCode") String nodeCode, @Param("time") LocalDateTime time);
}
