package plus.fire.frame.modules.node.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 执行节点登记表（b_frame_node）。
 *
 * <p><b>执行端边界</b>：启动 INSERT 一次（9 列建档），之后只 UPDATE 心跳/指标快照列
 * （cpu/mem/disk 使用率、last_heartbeat_time、running_tasks 等）；{@code node_code} 允许
 * 在控制面补发场景由执行端代写（{@code fillNodeCode}，2026-12-18 裁定）；
 * {@code run_status}、{@code enable_status}、{@code subscribe_topics} 不写（控制面维护）。</p>
 */
@Data
@TableName("b_frame_node")
public class FrameNode {

    /** 主键（雪花 id）：nodeId 的来源，消费消息归属（b_mq_message.node_id）也用它 */
    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 租户编号：建档时写 frame.tenant-id */
    private String tenantId;

    /** 节点编码：控制面补发场景由执行端代写（fillNodeCode），平时只读回内存 */
    private String nodeCode;
    /** 节点名：执行端建档时写，任务结果列 node_name 与之一致 */
    private String nodeName;
    /** 节点主机 IP（建档时写） */
    private String hostIp;
    /** 节点服务端口（建档时写） */
    private Integer hostPort;
    /** 所属节点分组主键 */
    private Long groupId;
    /** 所属节点分组名 */
    private String groupName;
    /** 订阅主题：控制面 H3 下发，执行端不写 */
    private String subscribeTopics;
    /** Kafka 消费组名 */
    private String consumerGroup;
    /** 并发配额（最大并发任务数） */
    private Integer maxConcurrency;
    /** 指标采集项（逗号串：1CPU 2内存 3磁盘 4网络 5运行任务数） */
    private String metricItems;
    /** 指标采集间隔（秒），NULL 时心跳业务暂停、补值后随库同步自动恢复 */
    private Integer metricInterval;
    /** 指标保留天数 */
    private Integer metricKeepDays;
    /** 启用状态：控制面维护，执行端不写 */
    private String enableStatus;
    /** 运行状态：控制面维护，执行端不写 */
    private String runStatus;
    /** 运行中任务数（快照列，心跳回写） */
    private Integer runningTasks;
    /** CPU 使用率（%，快照列） */
    private BigDecimal cpuUsage;
    /** 内存使用率（%，快照列） */
    private BigDecimal memUsage;
    /** 磁盘使用率（%，快照列） */
    private BigDecimal diskUsage;
    /** 最近心跳时间（快照列，心跳回写） */
    private LocalDateTime lastHeartbeatTime;
    /** 最近一次判离线时间（控制面写） */
    private LocalDateTime lastOfflineTime;
    /** 熔断发生时间（快照列） */
    private LocalDateTime fuseTime;
    /** 熔断恢复时间（快照列） */
    private LocalDateTime recoverTime;
    /** 注册时间：建档时落值，fillNodeCode 只在为空时补（ifnull） */
    private LocalDateTime registerTime;
    /** 备注 */
    private String remark;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private String isDeleted;
    /** CPU 核数（快照列） */
    private Integer cpuCores;
    /** 内存总量（MB，快照列） */
    private Long memTotal;
    /** 磁盘剩余（GB，快照列） */
    private BigDecimal diskFree;
    /** 执行端版本号（快照列） */
    private String agentVersion;
    /** 图片根目录（{jar}/frames，快照列） */
    private String imageRootDir;
    /** 磁盘水位阈值（%）：节点级强制保护，来自本表，与过载保护策略无关 */
    private Integer diskWarnPercent;
}
