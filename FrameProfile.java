package plus.fire.frame.modules.longconn.domain.sampling;

import plus.fire.frame.modules.capture.domain.entity.FrameTask;

/**
 * 一次帧执行使用的图片参数不可变快照。
 *
 * <p>同一设备的多条规则在同一节拍合并取图时，取最密集规则的图片参数作为该次取图的统一参数，
 * 避免同一张图按多套尺寸或质量重复编码。本记录只承载参数，不执行编码、落盘或校验；
 * 各组件对应的访问器由记录类型自动生成并直接返回字段值。</p>
 *
 * @param width         目标宽度（像素），0 表示不缩放；由任务图片宽度配置提供，缺失时取 0
 * @param height        目标高度（像素），0 表示不缩放；由任务图片高度配置提供，缺失时取 0
 * @param imageQuality  JPEG 质量，任务未配置时取 80；本记录不校验其是否落在 1~100 范围内
 * @param format        图片格式，当前固定为 jpg
 * @param rotation      旋转角度，当前固定为 0
 * @param timestampMode 时间戳来源，当前固定为 grab（取图时刻）
 */
public record FrameProfile(int width, int height, int imageQuality, String format, int rotation, String timestampMode) {

    /**
     * 【方法职责】
     * 从任务快照构造该次取图使用的图片参数快照。
     *
     * <p>【业务行为】
     * 读取任务的图片宽度、高度与质量，宽高缺失时取 0 表示不缩放，质量缺失时取 80 兜底；
     * 格式固定为 jpg、旋转固定为 0、时间戳来源固定为 grab，不随任务配置变化。
     *
     * <p>【前置条件】
     * 调用方必须传入非空任务对象；本方法不校验任务中图片参数的实际取值范围。
     *
     * <p>【后置条件】
     * 返回新的不可变图片参数记录，不修改任务对象，也不影响后续任务的图片配置变化。
     *
     * <p>【异常语义】
     * 任务对象为 null 时在读取任务属性处抛出 NullPointerException；无受检异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只做参数提取与缺失兜底，不负责按参数缩放、编码或校验合法性，
     * 格式与时间戳来源不是任务可配置项，不能通过本方法改变。
     *
     * @param task 提供图片参数的任务快照，必填且不能为 null；其图片宽高与质量字段允许为空
     * @return 根据任务配置构造的图片参数快照，宽高缺失为 0、质量缺失为 80
     */
    public static FrameProfile from(FrameTask task) {
        int width = task.getImageWidth() == null ? 0 : task.getImageWidth();
        int height = task.getImageHeight() == null ? 0 : task.getImageHeight();
        // 质量缺失时按 80 兜底，保证后续编码始终有可用的质量参数。
        int quality = task.getImageQuality() == null ? 80 : task.getImageQuality();
        return new FrameProfile(width, height, quality, "jpg", 0, "grab");
    }
}
