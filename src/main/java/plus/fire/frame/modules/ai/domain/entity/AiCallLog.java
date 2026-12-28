package plus.fire.frame.modules.ai.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 算法识别结果表（b_ai_call_log），每帧 × 每算法各一行，是算法结果的<b>权威表</b>。
 *
 * <p>与 b_frame_call_log（接口调用流水）不同：本表按「逐条结论」落行，逐条输出
 * （aggregate=5 行对齐）产出多条结论时一条一行，算法与行之间天然不覆盖；控制面按
 * {@code algo_id} 匹配告警规则、按 {@code task_no} 回查一条任务的全部算法结果。</p>
 *
 * <p><b>执行端边界</b>：只 INSERT，不回写；失败码列（fail_reason）是 char(1)，落库前必须
 * 收口成 1~6，不能把裸字符串直接写进去。</p>
 */
@Data
@TableName("b_ai_call_log")
public class AiCallLog {

    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 调用号：AI + 日期 + 随机段，唯一标识一次调用 */
    private String callNo;
    /** 租户编号 */
    private String tenantId;
    /** 通道/设备 ID（b_frame_task.device_id），告警按通道归集 */
    private Long channelId;
    /** 通道/设备名称 */
    private String channelName;
    /** 设备编码 */
    private String deviceCode;
    /** 帧号（识别用的第几帧） */
    private String frameNo;
    /** 算法名称 */
    private String algoName;
    /** 算法版本 */
    private String algoVersion;

    /** 抽帧任务号（b_frame_task.task_no）：控制面按它回查一条任务的全部算法结果 */
    private String taskNo;

    /** 抽帧记录ID（b_frame_grab_record.id）：这次识别用的是哪张图 */
    private Long grabRecordId;

    /** 算法配置ID（b_ai_config.id）：控制面按它匹配告警规则 */
    private Long algoId;

    /** 任务 ID（字符串，与 b_frame_task.task_no 同值） */
    private String taskId;
    /** 请求摘要：只记算法名与图片字节数，绝不记图片内容与密钥 */
    private String requestData;
    /** 响应原文（截断 8000 字符） */
    private String responseData;
    /** HTTP 状态码（异常时可为 null） */
    private Integer httpStatus;
    /** 是否告警：1 是 / 0 否 */
    private String hasAlarm;
    /** 告警类型（逐条输出时行值优先） */
    private String alarmType;
    /** 置信度（0~1，行值优先、缺省回主结果） */
    private Double confidence;
    /** 检测框坐标 */
    private String bbox;
    /** 调用是否成功：1 成功 / 0 失败 */
    private String success;
    /** 调用耗时（毫秒） */
    private Integer costTime;
    /** 重试次数 */
    private Integer retryCount;
    /** 算法平台 */
    private String aiPlatform;
    /** 失败码（char(1)，1~6），由 aiFailCode 收口后写入 */
    private String failReason;
    /** 错误文案（截 500） */
    private String errorMsg;
    private Long createDept;
    private Long createBy;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String isDeleted;
}
