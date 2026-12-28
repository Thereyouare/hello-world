package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import plus.fire.frame.modules.capture.domain.entity.FrameCallLog;

/**
 * 接口调用记录表访问。
 */
@Mapper
public interface FrameCallLogMapper extends BaseMapper<FrameCallLog> {
}
