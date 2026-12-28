package plus.fire.frame.modules.device.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.modules.device.domain.entity.DeviceInfoEntity;
import plus.fire.frame.modules.device.mapper.DeviceInfoMapper;
import plus.fire.frame.modules.device.service.DeviceInfoService;

/**
 * 设备主数据读取实现：先按主键命中，再退回按设备编码匹配。
 *
 * <p>不缓存：设备信息的读频率等于取址次数，取址本身是分钟级稀疏事件；
 * 加缓存只会多出一个需要失效的点。</p>
 *
 * <p>先按 {@code b_frame_task.device_id} 命中主键，查不到再退回按 {@code device_code} 匹配：
 * 任务行是控制面写的，主键理论上不会错，但退回一次能避免设备id填了通道id
 * 这种历史脏数据直接把任务打成失败码 2。</p>
 */
@Slf4j
@Component
public class DeviceInfoServiceImpl implements DeviceInfoService {

    private final DeviceInfoMapper deviceInfoMapper;

    public DeviceInfoServiceImpl(DeviceInfoMapper deviceInfoMapper) {
        this.deviceInfoMapper = deviceInfoMapper;
    }

    @Override
    public DeviceInfoEntity read(Long deviceId, String deviceCode) {
        DeviceInfoEntity row = null;
        if (deviceId != null) {
            row = deviceInfoMapper.selectById(deviceId);
        }
        if (row == null && deviceCode != null && !deviceCode.isBlank()) {
            QueryWrapper<DeviceInfoEntity> wrapper = new QueryWrapper<DeviceInfoEntity>()
                    .eq("device_id", deviceCode)
                    .last("limit 1");
            row = deviceInfoMapper.selectOne(wrapper);
        }
        if (row == null) {
            log.warn("取址前查设备信息失败 deviceId={} deviceCode={}", deviceId, deviceCode);
        }
        return row;
    }
}
