package plus.fire.frame.modules.stream.domain;

/**
 * 取一次视频云地址所需的设备信息——<b>值对象，字段全部只读</b>。
 *
 * <p>三个字段来源不同，不能互相替代：</p>
 * <ul>
 * <li>{@code deviceCode}：任务快照 {@code b_frame_task.device_code}，用于日志与缓存键</li>
 * <li>{@code deviceId}：任务快照 {@code b_frame_task.device_id}，视频云认的设备编号</li>
 * <li>{@code memberKey}：按 {@code device_id} 读 {@code b_device_info.member_key}（只读表）</li>
 * </ul>
 *
 * <p>视频云的协议类型不放在这里：它固定为 {@code flv}（U4 裁定），是协议常量而不是设备属性，
 * 放进值对象只会让每个调用方都以为它能改。</p>
 */
public record DeviceInfo(String deviceCode, String deviceId, String memberKey) {

    public DeviceInfo {
        if (deviceCode == null || deviceCode.isBlank()) {
            throw new IllegalArgumentException("设备信息缺少设备编码");
        }
        if (deviceId == null || deviceId.isBlank()) {
            throw new IllegalArgumentException("设备信息缺少视频云设备编号");
        }
        // memberKey 允许为空：库里没维护时应当以「设备信息不完整」失败，而不是在这里抛，
        // 那样调用方就只能看到一个没有失败码的 IllegalArgumentException
    }

    /** 是否具备取址条件（缺 memberKey 时取不到地址，必须先判） */
    public boolean complete() {
        return memberKey != null && !memberKey.isBlank();
    }
}
