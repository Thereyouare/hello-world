package plus.fire.frame.modules.capture.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 抽帧任务表（b_frame_task）：任务行 + 生效参数快照。
 *
 * <p>字段清单与控制面 {@code plus.ruoyi.business.framestrategy.domain.FrameTask} 实体对齐
 * （2026-12-29 对表：旧列 {@code frame_no / node_name / reuse_of_record_id / reuse_range /
 * reuse_image_path / is_long_connection / sampling_interval_seconds / rebuild_interval_seconds}
 * 已随控制面改造移除；新增 {@code long_status / node_id / interval_seconds /
 * long_duration_minutes / algo_config_ids}）。改动列清单前先回控制面实体核对，两边必须同步。</p>
 *
 * <p><b>执行端边界</b>：SELECT 全表；UPDATE 仅 10 个结果列（{@code status / begin_time /
 * end_time / api_begin_time / api_end_time / cost_ms / fail_reason / node_id / grab_time /
 * update_time}）；参数快照列一律只读。</p>
 */
@Data
@TableName("b_frame_task")
public class FrameTask {

    /** 主键（雪花 id，控制面生成） */
    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 租户编号（TenantEntity 基类列，控制面写入） */
    private String tenantId;
    /** 任务号：定位任务行的业务键，K1 信封按它回库取参数 */
    private String taskNo;
    /** 所属轮次号（控制面调度轮次标识，执行端只读） */
    private String roundNo;
    /** 设备主键（b_device_info.id） */
    private Long deviceId;
    /** 设备编码：落盘路径与调用记录都按它归属 */
    private String deviceCode;
    /** 设备名称 */
    private String deviceName;
    /** 所属分组名称（多分组用逗号连接，控制面冗余写入） */
    private String groupNames;
    /** 生效策略主键 */
    private Long strategyId;
    /** 生效策略名称冗余 */
    private String strategyName;
    /** 本次要调的算法名称串（逗号分隔，展示用；执行用 algo_json/algo_config_ids） */
    private String algoNames;
    /** 任务类型：1 取流抽帧 / 2 复用取图 / 3 长流抽帧（字典 frame_task_type，执行端按 3 分流长连接链路） */
    private Integer taskType;
    /** 任务状态：0 已生成 1 已投递 2 执行中 3 已完成 4 已失败 5 已跳过（执行端回写 2/3/4） */
    private Integer status;
    /**
     * 长流任务状态：0 待派发 1 运行中 2 已停止 3 派发失败（字典 frame_long_task_status）。
     * 仅 task_type=3 行有意义；与 {@link #status} 是两套状态机，全部由控制面写，执行端只读。
     */
    private Integer longStatus;
    /** 跳过原因码：1~6（字典 frame_skip_reason，控制面写） */
    private Integer skipReason;
    /** 投递失败原因码：1 队列不可用 2 消息体积超限（控制面写） */
    private Integer deliverFailReason;
    /** 失败文案（「码 中文：详情」，执行端回写，截 500） */
    private String failReason;
    /** 抓帧时间（执行端回写；复用图为源图 grab_time） */
    private LocalDateTime grabTime;
    /** 执行开始时间（执行端回写） */
    private LocalDateTime beginTime;
    /** 执行结束时间（执行端回写） */
    private LocalDateTime endTime;
    /** 执行耗时（毫秒，执行端回写） */
    private Long costMs;
    /**
     * 执行节点主键（关联 b_frame_node.id）。
     * 执行端在 markRunning / markFinished 时回填自己的节点主键；控制面展示节点名时按它回查节点表。
     */
    private Long nodeId;
    /** 建档审计列（控制面基类字段，执行端只读不写） */
    private String createDept;
    private String createBy;
    private LocalDateTime createTime;
    private String updateBy;
    private LocalDateTime updateTime;
    /** 逻辑删除（0 正常 1 已删除，控制面写；执行端查询显式带 is_deleted='0'） */
    private String isDeleted;

    /*
     * 以下为生效参数快照列，执行端只读：控制面按抽帧策略在生成任务时写好，
     * 执行端照单使用、缺了就判失败，不猜兜底值。
     */

    /** 流类型（rtsp/rtmp/flv），执行端按它决定取哪一路地址；地址本身由执行端自管取址 */
    private String streamType;
    /** 本次抽几张（1~10） */
    private Integer grabCount;
    /**
     * 抽帧频率快照（秒）：长流任务按该频率在生效窗口内持续抽帧。
     * 一次性任务的间隔体现在调度侧，此列为 NULL（执行端只对 task_type=3 校验它）。
     */
    private Integer intervalSeconds;
    /** 抽帧时长快照（分钟）：长流任务每日生效窗口的持续时长，可跨天隔夜；仅 task_type=3 行写值 */
    private Integer longDurationMinutes;
    /** 生效时段开始时间 HH:mm（长流任务窗口起点，配合 long_duration_minutes 计算每日窗口） */
    private String timeStart;
    /** 图片宽度（像素，0/空 = 不缩放） */
    private Integer imageWidth;
    /** 图片高度（像素，0/空 = 不缩放） */
    private Integer imageHeight;
    /** 图片质量（1~100） */
    private Integer imageQuality;
    /** 取流连接超时（秒），缺失判快照不完整 */
    private Integer connectTimeoutSeconds;
    /** 取流读超时（秒），缺失判快照不完整 */
    private Integer readTimeoutSeconds;
    /** 失败重试次数（总尝试 = 该值 + 1） */
    private Integer retryCount;
    /** 重试退避基数（秒） */
    private Integer retryBackoffSeconds;
    /** 同一设备两次调 AI 的最小间隔（秒） */
    private Integer aiMinIntervalSeconds;
    /** AI 并发数 */
    private Integer aiConcurrency;
    /** 连续失败多少次开始退避 */
    private Integer backoffThreshold;
    /** 退避时长（秒） */
    private Integer backoffSeconds;
    /** 连续失败多少次后暂停该通道 */
    private Integer pauseAfterFail;
    /**
     * 是否允许复用图（历史快照列，1207 R2 起控制面不再写入新值；执行端不复用该列做判定）。
     *
     * @deprecated 复用判定已不看此列，保留仅为与控制面实体对齐
     */
    @Deprecated
    private String reuseEnabled;
    /** 复用图的有效时间窗（小时，0 = 不复用；1207 R1 起单位由分钟改为小时，执行端不读） */
    private Integer reuseWindowHours;
    /** 本次要匹配的告警规则 ID 串（逗号分隔；空串 = 只识别不告警，执行端只读） */
    private String ruleIds;
    /** 算法调用参数快照 JSON（不含 appKey，密钥只走队列） */
    private String algoJson;
    /** 算法目录 ID 列表（逗号分隔，对应 b_ai_config.id，顺序与 algo_json 一致；执行端按它做算法映射与复用筛源） */
    private String algoConfigIds;
    /** 算法建连超时（秒，源自抽帧策略）：执行端调算法网关时用，避免慢接口拖住整轮抽帧 */
    private Integer aiConnectTimeoutSeconds;
    /** 图片本地保留天数（执行端落盘时带到 grab_record，清理按行判断） */
    private Integer imageKeepDays;
    /** 接口调用开始时间（执行端写：第一次调外部接口的时刻） */
    private LocalDateTime apiBeginTime;
    /** 接口调用结束时间（执行端写：最后一次外部接口返回的时刻） */
    private LocalDateTime apiEndTime;
}
