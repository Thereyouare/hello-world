package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import plus.fire.frame.modules.ai.domain.entity.AiCallLog;

/**
 * AI 调用日志表访问。
 */
@Mapper
public interface AiCallLogMapper extends BaseMapper<AiCallLog> {
}
