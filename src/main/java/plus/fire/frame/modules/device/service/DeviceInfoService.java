package plus.fire.frame.modules.device.service;

import plus.fire.frame.modules.device.domain.entity.DeviceInfoEntity;

/**
 * 设备主数据读取契约：按设备主键或编码读取取址需要的设备信息。
 */
public interface DeviceInfoService {

    /**
     * 读取设备精简单体。
     *
     * @return 查不到返回 null（属业务数据缺失，不抛异常）
     */
    DeviceInfoEntity read(Long deviceId, String deviceCode);
}
