package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import plus.fire.frame.modules.ai.entity.AiConfig;

import java.util.Collection;
import java.util.List;

/**
 * 算法配置表访问：执行端按配置 ID 批量取调用地址、超时、重试与状态。
 *
 * <p>只取这四列，<b>不读 app_key</b>：表里 app_key 是密文，明文由信封 secrets 下发，
 * 执行端一旦自己读密钥，解密职责就从上位控制面下沉到每台采集节点，安全面反而变大。</p>
 *
 * <p>SQL 统一放在 {@code resources/mapper/AiConfigMapper.xml}，接口只声明方法。</p>
 */
@Mapper
public interface AiConfigMapper extends BaseMapper<AiConfig> {

    /**
     * 按配置 ID 批量取算法配置（逻辑删除行排除，不按状态过滤——停用与否由调用方判定）。
     *
     * <p>方法名不带 {@code selectByIds}：BaseMapper 已有同签名的默认实现（按主键全列查），
     * 同名会被当成重写而报签名冲突。</p>
     *
     * @param ids 算法配置主键清单，来自任务快照 {@code b_frame_task.algo_ids}
     * @return 命中的配置行（含 api_url/timeout/retry_times/status）
     */
    List<AiConfig> selectConfigsByIds(@Param("ids") Collection<Long> ids);
}
