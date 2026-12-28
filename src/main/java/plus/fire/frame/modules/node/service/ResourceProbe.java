package plus.fire.frame.modules.node.service;

import java.math.BigDecimal;

/**
 * 节点资源采集契约：CPU、内存、磁盘采样，并维护磁盘告警水位阈值。
 */
public interface ResourceProbe {

    /** 采样一次本机资源 */
    Sample sample();

    /** 磁盘告警阈值百分比 */
    int warnPercent();

    /** 刷新磁盘告警阈值；<=0 的脏值不采纳 */
    void applyDiskWarnPercent(Integer value);

    /** 图片根目录的绝对路径字符串 */
    String imageRootDir();

    /** 采样快照 */
    class Sample {
        public int cpuCores;
        public BigDecimal cpuUsage;
        public BigDecimal memUsage;
        public long memTotalMb;
        public BigDecimal diskUsage;
        public BigDecimal diskFreeGb;
        public double diskFreePercent;
        public BigDecimal netInKbps = BigDecimal.ZERO;
        public BigDecimal netOutKbps = BigDecimal.ZERO;
    }
}
