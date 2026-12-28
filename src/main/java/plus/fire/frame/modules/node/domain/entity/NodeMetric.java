package plus.fire.frame.modules.node.domain.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 节点性能采集表（b_node_metric），一行一个采集时刻，供控制面画历史曲线。
 *
 * <p><b>执行端边界</b>：只 INSERT，不回写。采集项与间隔由 H7 下发的内存配置控制，
 * 本表只负责落历史快照，不决定采集节奏。</p>
 */
@Data
@TableName("b_node_metric")
public class NodeMetric {

    @TableId(type = IdType.ASSIGN_ID)
    private Long id;

    /** 节点主键（b_frame_node.id） */
    private Long nodeId;
    /** 节点编码 */
    private String nodeCode;
    /** CPU 使用率（%） */
    private BigDecimal cpuUsage;
    /** 内存使用率（%） */
    private BigDecimal memUsage;
    /** 磁盘使用率（%） */
    private BigDecimal diskUsage;
    /** 入网速率（Kbps） */
    private BigDecimal netInKbps;
    /** 出网速率（Kbps） */
    private BigDecimal netOutKbps;
    /** 当前运行任务数 */
    private Integer runningTasks;
    /** 采集时间 */
    private LocalDateTime collectTime;
    /** 磁盘剩余（GB） */
    private BigDecimal diskFree;
}
