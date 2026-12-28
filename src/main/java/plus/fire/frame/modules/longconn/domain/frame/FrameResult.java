package plus.fire.frame.modules.longconn.domain.frame;

import java.time.LocalDateTime;

/**
 * 一次帧执行的产帧结果，只描述图片本身，不承载算法结果。
 *
 * <p>多任务合并取图时图片只有一份，各任务的帧记录写入与算法调用在 {@code FrameProcessor} 内按规则分别完成；
 * 本记录不落库、不触发算法调用，也不保存与任务相关的状态。</p>
 *
 * <p>record 的规范构造器与各分量访问器由编译器按分量自动生成，不校验参数非空或取值范围。</p>
 *
 * @param executionId 触发该次取图的执行标识，来自 {@code FrameExecution}；必填但本类型不校验非空
 * @param deviceCode 设备编码，用于标识取帧所属设备
 * @param imageUri 图片落盘后的相对存储路径，供帧记录与算法调用定位图片
 * @param imageBytes 编码后的图片字节，供算法调用直接使用
 * @param width 图片宽度（像素）
 * @param height 图片高度（像素）
 * @param grabTime 取帧完成时间，按业务时区取 {@code LocalDateTime.now()}
 * @param grabMs 从发起取帧到拿到帧的耗时（毫秒）
 * @param encodeMs 图片编码耗时（毫秒）
 */
public record FrameResult(String executionId, String deviceCode, String imageUri, byte[] imageBytes,
                          int width, int height, LocalDateTime grabTime, long grabMs, long encodeMs) {
}
