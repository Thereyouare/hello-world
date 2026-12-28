package plus.fire.frame.modules.capture.entity;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 帧载体：一张图在单任务链路内存里的全部信息，三种来源共用同一个结构。
 *
 * <p><b>职责</b>：在「拉流抽帧（persist 生成）/ 复用历史图（buildReuseFrame 生成）→ 逐帧登记 →
 * 调算法」之间传递一张帧的字节、宽高、落盘相对路径、来源标记与各阶段耗时。</p>
 *
 * <p><b>字段分层</b>：{@code frameNo / imageBytes / width / height / relativePath / grabTime}
 * 是三种来源都必然有的；{@code streamUrl} 与各 {@code stage*Ms} 只有拉流抽帧才有值；
 * {@code reuse / reuseOfRecordId} 标记复用命中及其来源；{@code failures} 非空表示这一帧
 * 在拉流/落盘阶段已失败。需要 base64 的算法参数由模板拼装时从 {@code imageBytes} 现编。</p>
 *
 * <p><b>能力边界</b>：这不是数据库实体，只是执行链路内部的一次性内存载体，不落库、不被持久化。
 * 只承载帧数据，不负责读图、编码、落盘、调算法，也不负责判定任务成败——那些都由任务执行链路完成。</p>
 */
public class GrabbedFrame {

    /** 帧号：本任务内从 1 起的序号，复用图固定为 1 */
    public int frameNo;
    /** 图片字节（JPEG），复用图与拉流图都是最终可落盘、可识别的内容 */
    public byte[] imageBytes;
    /** 图片宽（像素） */
    public int width;
    /** 图片高（像素） */
    public int height;
    /** 落盘相对路径（yyyy/MM/dd/deviceCode/taskNo_frameNo.jpg），复用图为源图路径 */
    public String relativePath;
    /** 流地址：只有拉流抽帧来源才有值，复用图为 null */
    public String streamUrl;
    /** 图片抓取时间：拉流图为实际抓帧时刻，复用图为源记录的 grab_time */
    public LocalDateTime grabTime;
    /** 是否复用命中：true 表示本帧来自复用源而非本次拉流 */
    public boolean reuse;
    /** 复用来源记录主键：reuse=true 时指向被复用的 b_frame_grab_record.id */
    public Long reuseOfRecordId;
    /**
     * 这一帧承载的全部失败原因（拉流、落盘都会往里加）。
     *
     * <p>失败帧要单独落一行 success=0 的抽帧记录，而「为什么失败」是这一帧唯一的证据，
     * 不能等到任务收口再从共享列表里挑。字段为 null/空表示这一帧没失败。</p>
     */
    public List<String> failures;
    /** 拉流耗时（毫秒） */
    public int stageGrabMs;
    /** 解码耗时（毫秒） */
    public int stageDecodeMs;
    /** 编码耗时（毫秒） */
    public int stageEncodeMs;
    /** 推送耗时（毫秒） */
    public int stagePushMs;
}
