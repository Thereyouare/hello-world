package plus.fire.frame.modules.node.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.utils.FramePaths;
import plus.fire.frame.modules.node.service.ResourceProbe;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * 节点资源采集：CPU、内存、磁盘。CPU 用进程视角，和压测口径一致。
 */
@Slf4j
@Component
public class ResourceProbeImpl implements ResourceProbe {

    private final Path imageRoot;
    private final com.sun.management.OperatingSystemMXBean osBean;
    private final MemoryMXBean memoryBean;

    private long lastCpuNanos = -1L;
    private long lastSampleTime = -1L;
    /** 上一轮成功的磁盘采样：采样失败时沿用，避免拿 0% 误触发磁盘保护 */
    private volatile double lastDiskFreePercent = -1;
    private volatile BigDecimal lastDiskFreeGb = BigDecimal.ZERO;
    private volatile BigDecimal lastDiskUsage = BigDecimal.ZERO;
    private volatile boolean diskSampleFailureLogged = false;
    /** 磁盘水位阈值（%），来自 b_frame_node.disk_warn_percent；节点还没建档时按 15% 强制保护 */
    private volatile int diskWarnPercent = 0;

    /** 默认图片根：{jar 目录}/frames；与 LocalImageStore 同一规则，但不在编译期依赖 image 模块 */
    @Autowired
    public ResourceProbeImpl() {
        this(FramePaths.imageRoot());
    }

    /** 测试或定制部署时直接指定根目录，避免去碰 jar 的实际目录 */
    public ResourceProbeImpl(Path imageRoot) {
        this.imageRoot = imageRoot;
        java.lang.management.OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
        this.osBean = bean instanceof com.sun.management.OperatingSystemMXBean sun ? sun : null;
        this.memoryBean = ManagementFactory.getMemoryMXBean();
    }

    public Sample sample() {
        Sample sample = new Sample();
        sample.cpuCores = Runtime.getRuntime().availableProcessors();
        sample.cpuUsage = BigDecimal.valueOf(processCpuPercent()).setScale(2, RoundingMode.HALF_UP);

        long heapMax = memoryBean.getHeapMemoryUsage().getMax();
        long heapUsed = memoryBean.getHeapMemoryUsage().getUsed();
        long totalMb = osBean != null ? osBean.getTotalMemorySize() / (1024 * 1024) : heapMax / (1024 * 1024);
        long usedMb = osBean != null
                ? (osBean.getTotalMemorySize() - osBean.getFreeMemorySize()) / (1024 * 1024)
                : heapUsed / (1024 * 1024);
        sample.memTotalMb = Math.max(totalMb, 1);
        double memPercent = usedMb * 100.0 / sample.memTotalMb;
        sample.memUsage = BigDecimal.valueOf(Math.min(100, Math.max(0, memPercent))).setScale(2, RoundingMode.HALF_UP);

        Path root = imageRoot;
        try {
            Files.createDirectories(root);
            FileStore store = Files.getFileStore(root);
            long total = store.getTotalSpace();
            long free = store.getUsableSpace();
            sample.diskFreeGb = BigDecimal.valueOf(free / 1024.0 / 1024 / 1024).setScale(1, RoundingMode.HALF_UP);
            double usedPercent = total > 0 ? (total - free) * 100.0 / total : 0;
            sample.diskUsage = BigDecimal.valueOf(usedPercent).setScale(2, RoundingMode.HALF_UP);
            sample.diskFreePercent = total > 0 ? free * 100.0 / total : 0;
            lastDiskFreeGb = sample.diskFreeGb;
            lastDiskUsage = sample.diskUsage;
            lastDiskFreePercent = sample.diskFreePercent;
            diskSampleFailureLogged = false;
        } catch (IOException e) {
            // 采不到就保持上一轮的值，绝不能用 0 当「可用率」——0 < 阈值会误触发磁盘保护、节点直接停领任务
            if (lastDiskFreePercent >= 0) {
                sample.diskFreeGb = lastDiskFreeGb;
                sample.diskUsage = lastDiskUsage;
                sample.diskFreePercent = lastDiskFreePercent;
                log.warn("磁盘采样失败（{}），沿用上一轮值 可用 {}%", e.getMessage(), lastDiskFreePercent);
            } else {
                // 首次就失败：没有旧值可留，也不能凭空触发保护，磁盘判定按「不保护」，只打一次醒目日志
                sample.diskFreeGb = BigDecimal.ZERO;
                sample.diskUsage = BigDecimal.ZERO;
                sample.diskFreePercent = 100;
                if (!diskSampleFailureLogged) {
                    diskSampleFailureLogged = true;
                    log.error("磁盘采样失败且无历史值（{}）：本轮不触发磁盘保护，请检查图片目录 {} 是否可访问",
                            e.getMessage(), root);
                }
            }
        }
        return sample;
    }

    /** 进程 CPU 使用率（%），按两次采样间隔计算；首次采样按运行总时长折算 */
    private double processCpuPercent() {
        if (osBean == null) {
            return 0;
        }
        long nowCpu = osBean.getProcessCpuTime();
        long now = System.nanoTime();
        double percent;
        if (lastCpuNanos < 0 || lastSampleTime < 0) {
            long uptimeNanos = ManagementFactory.getRuntimeMXBean().getUptime() * 1_000_000L;
            percent = uptimeNanos > 0 ? nowCpu * 100.0 / (uptimeNanos * Runtime.getRuntime().availableProcessors()) : 0;
        } else {
            long deltaCpu = nowCpu - lastCpuNanos;
            long deltaTime = now - lastSampleTime;
            percent = deltaTime > 0 ? deltaCpu * 100.0 / (deltaTime * Runtime.getRuntime().availableProcessors()) : 0;
        }
        lastCpuNanos = nowCpu;
        lastSampleTime = now;
        return Math.min(100, Math.max(0, percent));
    }

    /** 磁盘告警阈值百分比，来自 b_frame_node.disk_warn_percent（节点级强制保护，与过载策略无关） */
    public int warnPercent() {
        return diskWarnPercent;
    }

    /** 心跳或启动自检读到节点行后刷新阈值；小于等于 0 的脏值不采纳 */
    public void applyDiskWarnPercent(Integer value) {
        if (value != null && value > 0) {
            this.diskWarnPercent = value;
        }
    }

    /**
     * 图片根目录的绝对路径字符串。
     *
     * <p>不能写 {@code rootPath().toFile()}：在 {@code java -jar} 里启动时，
     * {@code getProtectionDomain().getCodeSource().getLocation()} 拿到的是 jar 内的
     * {@code ZipPath}，它的 {@code toFile()} 会抛 {@code UnsupportedOperationException}，
     * 表现为每跳心跳都失败一次。这里统一用 {@link Path#toString()}。</p>
     */
    public String imageRootDir() {
        return imageRoot.toAbsolutePath().normalize().toString();
    }
}
