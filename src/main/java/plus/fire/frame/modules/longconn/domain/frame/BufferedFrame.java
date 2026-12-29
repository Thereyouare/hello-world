package plus.fire.frame.modules.longconn.domain.frame;

import java.awt.image.BufferedImage;

/**
 * 一次按需抽帧的图片结果，承载独立图片副本、视频源时间戳、本机接收时间、业务图片生成时间与帧序号。
 *
 * <p>图片是读取线程在收到抽帧请求后才从当前帧生成的新副本：请求方可直接缩放、编码，
 * 不会被读取线程的后续帧覆盖。记录本身不可变，但不深拷贝 image，调用方不得修改图像内容后再交给其他任务使用。
 * 本类不判断帧是否过期或可用，调用方需结合时间字段与单调时钟自行判定。</p>
 *
 * <p>三个时间字段口径不同，不能互相替代：{@code frameTimestamp} 来自解码器（视频源时间口径，可为 null 或 0，表示源未给出）；
 * {@code receiveTimeMillis} 是本机读取线程收到该帧的毫秒时间；{@code captureTimeMillis} 是本次业务图片生成的时间。
 * 不得把图片生成时间当作视频源拍摄时间。</p>
 *
 * <p>record 的规范构造器与各分量访问器由编译器按分量自动生成，不校验参数非空或取值范围。</p>
 *
 * @param image             本次按需生成的独立图片副本，必填但本类型不校验非空；为空时由读取方自行处理
 * @param frameTimestamp    解码器给出的视频源帧时间戳，单位与口径由解码器决定，可能为 null 或 0
 * @param receiveTimeMillis 读取线程收到该帧的本机毫秒时间戳，口径为 {@code System.currentTimeMillis()}
 * @param captureTimeMillis 业务图片生成时间，即收到抽帧请求后生成该图片的本机毫秒时间戳
 * @param sequence          当前会话内单调递增的帧序号，用于判断是否拿到了更新的帧
 */
public record BufferedFrame(BufferedImage image,
                            Long frameTimestamp,
                            long receiveTimeMillis,
                            long captureTimeMillis,
                            long sequence) {
}
