package plus.fire.frame.modules.capture.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 视频抽帧记录表（b_frame_grab_record），一帧一行。
 *
 * <p>它是<b>帧级业务结果</b>：控制面据它做复用匹配、图片列表与图片清理；抽帧成功写
 * {@code success=1}，失败也留一行 {@code success=0} 的证据（控制面的抽帧成功率按此统计）。</p>
 *
 * <p><b>执行端边界</b>：INSERT（每帧一行）；UPDATE 仅 {@code ai_*} 回填列；SELECT 仅
 * 复用源筛选（按设备+成功+真实抽帧+窗口）与图片清理。</p>
 */
@Data
@TableName("b_frame_grab_record")
public class FrameGrabRecord {

    /** 主键（雪花 id）：复用命中时被 reuseOfRecordId 引用 */
    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 租户编号 */
    private String tenantId;
    /** 设备主键（b_device_info.id，从任务快照带下来） */
    private Long deviceId;
    /** 设备编码：复用源筛选与落盘路径都按它 */
    private String deviceCode;
    /** 流地址（落库时截 500） */
    private String streamUrl;
    /** 流协议类型（rtsp/rtmp/flv/mp4） */
    private String streamType;
    /** 归属任务号：复用源筛选按它回查候选任务的算法清单 */
    private String taskNo;
    /** 帧号：本任务内从 1 起；整体失败留痕时写 0（FRAME_NO_FAILED） */
    private Integer frameNo;
    /** 主算法名（algo_json 第一条），只回填主算法，避免多算法互相覆盖 */
    private String algoName;
    /** 主算法版本 */
    private String algoVersion;
    /** 图片相对路径（yyyy/MM/dd/deviceCode/taskNo_frameNo.jpg） */
    private String imageUrl;
    /** 图片宽度（像素） */
    private Integer imageWidth;
    /** 图片高度（像素） */
    private Integer imageHeight;
    /** 图片抓取时间：复用图记录源图的 grab_time */
    private LocalDateTime grabTime;
    /** 抽帧是否成功：1 成功 / 0 失败 */
    private Integer success;
    /** 失败文案（成功为 null，「码 中文：详情」可反解失败码） */
    private String errorMessage;
    /** 是否复用命中：1 复用 / 0 本次抽帧 */
    private Integer reuseHit;
    /** 复用来源记录主键：reuse_hit=1 时指向被复用的记录 */
    private Long reuseOfRecordId;
    /** 拉流耗时（毫秒） */
    private Integer stageGrabMs;
    /** 解码耗时（毫秒） */
    private Integer stageDecodeMs;
    /** 编码耗时（毫秒） */
    private Integer stageEncodeMs;
    /** 推送耗时（毫秒） */
    private Integer stagePushMs;
    /** 主算法是否告警（1/0），只回填主算法 */
    private Integer aiHasAlarm;
    /** 主算法告警类型 */
    private String aiAlarmType;
    /** 主算法置信度（0~1） */
    private Double aiConfidence;
    /** 主算法识别是否成功（1/0） */
    private Integer aiSuccess;
    /** 主算法错误文案（截 500） */
    private String aiErrorMsg;
    /** 主算法识别完成时间 */
    private LocalDateTime aiRecognizeTime;
    private Long createDept;
    private Long createBy;
    private LocalDateTime createTime;
    /** 该帧图片保留天数（落盘时从任务快照带下来），清理按 create_time + 该值逐行判断 */
    private Integer imageKeepDays;
    private Long updateBy;
    private LocalDateTime updateTime;
}
