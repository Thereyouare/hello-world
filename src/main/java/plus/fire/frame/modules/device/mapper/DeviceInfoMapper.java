package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import plus.fire.frame.modules.device.domain.entity.DeviceInfoEntity;

/**
 * {@code b_device_info} 只读 Mapper：<b>取址时查 {@code member_key}</b>。
 *
 * <p>本类不提供任何写方法。执行端对该表只有 SELECT 权限
 * （{@code AGENTS.md} §5 的 2 张只读表之一），一旦这里出现 insert/update，
 * 就等于把"控制面写、执行端读"的边界改成了双向写。</p>
 */
@Mapper
public interface DeviceInfoMapper extends BaseMapper<DeviceInfoEntity> {
}
