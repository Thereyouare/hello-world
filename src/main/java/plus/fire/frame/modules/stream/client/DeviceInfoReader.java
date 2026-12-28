package plus.fire.frame.modules.stream.client;

import org.springframework.stereotype.Component;
import plus.fire.frame.modules.device.domain.entity.DeviceInfoEntity;
import plus.fire.frame.modules.device.service.DeviceInfoService;
import plus.fire.frame.modules.stream.domain.DeviceInfo;

/**
 * 把任务上的设备主键翻译成取址需要的设备三元组（读库，不缓存）。
 *
 * <p>为什么不做缓存：地址有缓存就够了，设备信息的读频率等于取址次数，
 * 而取址本身是分钟级稀疏事件；再给它加一层缓存只会多出一个需要失效点。</p>
 */
@Component
public class DeviceInfoReader {

    private final DeviceInfoService deviceInfoService;

    public DeviceInfoReader(DeviceInfoService deviceInfoService) {
        this.deviceInfoService = deviceInfoService;
    }

    /**
     * @return 查不到返回 null（由调用方转成失败码 2），不抛异常——
     *         设备没绑定属于业务数据缺失，不是程序错误
     */
    public DeviceInfo read(Long deviceId, String deviceCode) {
        DeviceInfoEntity row = deviceInfoService.read(deviceId, deviceCode);
        if (row == null) {
            return null;
        }
        return new DeviceInfo(deviceCode, row.getDeviceId(), row.getMemberKey());
    }
}
