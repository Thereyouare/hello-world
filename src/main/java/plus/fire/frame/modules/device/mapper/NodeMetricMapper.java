package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import plus.fire.frame.modules.node.domain.entity.NodeMetric;

/**
 * 节点性能采集表访问。
 */
@Mapper
public interface NodeMetricMapper extends BaseMapper<NodeMetric> {
}
