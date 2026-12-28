package plus.fire.frame.modules.longconn.domain.frame;

import java.awt.image.BufferedImage;

/**
 * 解码缓冲中的一帧，承载图片及采集时间、递增序号。
 *
 * <p>图片为读取线程新建的独立副本：读取方可直接缩放、编码，不会被读取线程的后续帧复用覆盖。
 * 记录本身不可变，但不深拷贝 image，调用方不得修改图像内容后再交给其他任务使用。
 * 本类不判断帧是否过期或可用，调用方需结合 {@code sequence} 与 {@code captureTimeMillis} 自行判定。</p>
 *
 * <p>record 的规范构造器与各分量访问器由编译器按分量自动生成，不校验参数非空或取值范围。</p>
 *
 * @param image 解码后的独立图片副本，必填但本类型不校验非空；为空时由读取方自行处理
 * @param captureTimeMillis 读取线程收到该帧时的毫秒时间戳（{@code System.currentTimeMillis()} 口径），用于判断帧的新鲜度
 * @param sequence 单调递增序号，可在同一缓冲的帧之间比较，用于判断是否拿到了新帧
 */
public record BufferedFrame(BufferedImage image, long captureTimeMillis, long sequence) {
}
