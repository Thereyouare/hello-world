package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;

/**
 * 抽帧任务表访问。读取与 11 列结果回写。
 */
@Mapper
public interface FrameTaskMapper extends BaseMapper<FrameTask> {
}
