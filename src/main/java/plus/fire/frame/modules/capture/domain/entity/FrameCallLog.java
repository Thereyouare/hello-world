package plus.fire.frame.modules.capture.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 接口调用流水表（b_frame_call_log），每个接口每次尝试一行。
 *
 * <p>它是<b>旁证表</b>：回答"第几次尝试、调了哪个接口、耗时多少、HTTP 多少、报了什么错"，
 * 不承载业务结果。写不进去不能反过来判任务失败（CallLogService#write 内部吞掉写库异常）。
 * 非帧级调用（STREAM/VIDEO_CLOUD）的 frame_no 为空。</p>
 *
 * <p><b>执行端边界</b>：只 INSERT，不回写。</p>
 */
@Data
@TableName("b_frame_call_log")
public class FrameCallLog {

    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 租户编号（frame.tenant-id） */
    private String tenantId;
    /** 任务号 */
    private String taskNo;
    /** 任务主键（可空） */
    private Long taskId;
    /** 设备编码 */
    private String deviceCode;
    /** 执行节点编码（心跳服务提供） */
    private String nodeCode;
    /** 帧号；非帧级调用为空 */
    private Integer frameNo;
    /** 调用类型：STREAM / FILE / VIDEO_CLOUD / AI（FrameConstants.CALL_TYPE_*） */
    private String callType;
    /** 接口名（grab / save / reuse / streamUrl / 算法名等） */
    private String apiName;
    /** 尝试序号：本次执行内该步骤第几次尝试（1 起）；同任务重投会撞 uk_task_call，由写库吞异常兜住 */
    private Integer attemptNo;
    /** 调用开始时间 */
    private LocalDateTime beginTime;
    /** 调用结束时间 */
    private LocalDateTime endTime;
    /** 耗时（毫秒），begin/end 都非空才计算 */
    private Long costMs;
    /** 结果状态：1 成功 / 2 失败 */
    private String resultStatus;
    /** HTTP 状态码（可空） */
    private Integer httpStatus;
    /** 错误文案（截 500） */
    private String errorMessage;
    private LocalDateTime createTime;
    private String isDeleted;
}
