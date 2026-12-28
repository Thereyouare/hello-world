package plus.fire.frame.modules.capture.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 抽帧任务表（b_frame_task）：任务行 + 生效参数快照。
 *
 * <p><b>执行端边界</b>：SELECT 全表；UPDATE 仅 11 个结果列（{@code status / begin_time /
 * end_time / api_begin_time / api_end_time / cost_ms / fail_reason / node_name / grab_time /
 * frame_no / update_time}）；参数快照列一律只读。</p>
 */
@Data
@TableName("b_frame_task")
public class FrameTask {

    /** 主键（雪花 id，控制面生成） */
    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 租户编号 */
    private String tenantId;
    /** 任务号：定位任务行的业务键，K1 信封与结果回写都靠它 */
    private String taskNo;
    /** 调度轮次号：同设备多轮调度的区分标识 */
    private String roundNo;
    /** 设备主键（b_device_info.id） */
    private Long deviceId;
    /** 设备编码：落盘路径与调用记录都按它归属 */
    private String deviceCode;
    /** 设备名称 */
    private String deviceName;
    /** 设备所属分组名（逗号分隔） */
    private String groupNames;
    /** 抽帧策略主键 */
    private Long strategyId;
    /** 抽帧策略名称 */
    private String strategyName;
    /** 算法名称串（逗号分隔，展示用；执行用 algo_ids/algo_json） */
    private String algoNames;
    /** 任务类型：1 取流抽帧 / 2 复用取图 */
    private Integer taskType;
    /** 任务状态：0 已生成 1 已投递 2 执行中 3 已完成 4 已失败 5 已跳过（执行端回写 2/3/4/5） */
    private Integer status;
    /** 跳过原因码（控制面写） */
    private Integer skipReason;
    /** 投递失败原因码（控制面写） */
    private Integer deliverFailReason;
    /** 失败文案（「码 中文：详情」，执行端回写，截 500） */
    private String failReason;
    /** 首帧号（执行端回写） */
    private Integer frameNo;
    /** 复用来源记录主键：复用任务命中时指向被复用的记录 */
    private Long reuseOfRecordId;
    /** 抓帧时间（执行端回写；复用图为源图 grab_time） */
    private LocalDateTime grabTime;
    /** 开始执行时间（执行端回写） */
    private LocalDateTime beginTime;
    /** 结束时间（执行端回写） */
    private LocalDateTime endTime;
    /** 总耗时（毫秒，执行端回写） */
    private Long costMs;
    /** 执行节点名（执行端回写） */
    private String nodeName;
    private String createBy;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String isDeleted;

    /*
     * 以下为生效参数快照列，执行端只读：控制面按抽帧策略在生成任务时写好，
     * 执行端照单使用、缺了就判失败，不猜兜底值。
     */

    /** 流协议类型（rtsp/rtmp/flv/mp4），决定 FFmpeg 协议参数分支 */
    private String streamType;
    /** 是否长连接任务：1 长连接 / 0 短流（控制面写的任务类型标记，执行端只读） */
    private Boolean isLongConnection;
    /** 长连接抽帧间隔（秒，控制面写入的任务快照，执行端只读） */
    private Integer samplingIntervalSeconds;
    /** 长连接断流重连间隔（秒，控制面写入的任务快照，执行端只读） */
    private Integer rebuildIntervalSeconds;
    /** 每次任务抓帧张数 */
    private Integer grabCount;
    /** 生效时段（HH:mm-HH:mm 展示串） */
    private String timeStart;
    /** 目标图片宽度（0/空 = 不缩放） */
    private Integer imageWidth;
    /** 目标图片高度（0/空 = 不缩放） */
    private Integer imageHeight;
    /** 图片压缩质量（1~100） */
    private Integer imageQuality;
    /** 拉流建连超时（秒），缺失判快照不完整 */
    private Integer connectTimeoutSeconds;
    /** 拉流读取超时（秒），缺失判快照不完整 */
    private Integer readTimeoutSeconds;
    /** 拉流重试次数（总尝试 = 该值 + 1） */
    private Integer retryCount;
    /** 重试退避间隔（秒） */
    private Integer retryBackoffSeconds;
    /** AI 识别最小间隔（秒） */
    private Integer aiMinIntervalSeconds;
    /** AI 识别并发度 */
    private Integer aiConcurrency;
    /** 熔断触发阈值（连续失败次数） */
    private Integer backoffThreshold;
    /** 熔断时长（分钟） */
    private Integer backoffSeconds;
    /** 每次失败后暂停秒数（自保参数） */
    private Integer pauseAfterFail;
    /** 复用开关：1 启用（复用任务据此筛选复用源） */
    private String reuseEnabled;
    /** 复用窗口（分钟）：本任务产出图片自抓帧起可被复用的有效期；缺失/≤0 视为不可复用（产出侧口径） */
    private Integer reuseWindowHours;
    /** 复用时段范围 */
    private String reuseRange;
    /** 复用图路径（旧口径，控制面指定；当前复用源改由执行端筛选） */
    private String reuseImagePath;
    /** 关联规则 ID 串（逗号分隔，控制面告警规则用） */
    private String ruleIds;
    /** 算法清单快照（JSON 数组，与 algo_ids 按位置对齐） */
    private String algoJson;
    /** 算法识别开始时间（执行端回写，首帧起） */
    private LocalDateTime apiBeginTime;
    /** 算法识别结束时间（执行端回写，末帧止） */
    private LocalDateTime apiEndTime;
    /** 图片保留天数：落盘时带到 grab_record，清理按行判断 */
    private Integer imageKeepDays;
    /** 算法配置 ID 列表（逗号分隔，对应 b_ai_config.id，顺序与 algo_json 一致） */
    private String algoIds;

    /** 算法调用建连超时（秒），调度生成任务时从抽帧策略快照过来 */
    private Integer aiConnectTimeoutSeconds;
}
