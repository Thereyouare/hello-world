package plus.fire.frame.modules.node.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.ResourceProbe;
import plus.fire.frame.modules.node.service.SelfProtection;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 本地自保——<b>控制面联系不上时，自己给自己踩刹车</b>。
 *
 * <h2>它管两类完全不同的熔断</h2>
 * <ol>
 *   <li><b>资源过载熔断</b>（{@link #evaluate}）：CPU 或内存连续 N 次心跳超过熔断阈值就停。
 *       阈值<b>只能来自 {@code b_node_guard_policy}</b>：没绑定策略的节点根本不会被评估，
 *       因为"阈值该配多少"是运维的决定，执行端不自己编。<br>
 *       熔断动作分两级：先 {@code setFuse(1)} 暂停领新任务，再 {@code setOverloadFused(true)}
 *       停止订阅——手上已有的任务跑完就收手，不中断正在抽的帧。</li>
 *   <li><b>连续失败熔断</b>（{@link #onTaskFinished}）：同一节点连续 N 个任务失败，
 *       说明环境出了问题（流地址全废、算法网关挂了），继续拉任务只是浪费配额。
 *       阈值与熔断时长<b>都取任务快照</b>（{@code pause_after_fail} / {@code backoff_seconds}），
 *       快照没带就不熔断——同样是"不猜"。</li>
 * </ol>
 *
 * <h2>为什么"恢复"比"触发"苛刻</h2>
 * <p>触发用「或」：CPU <i>或</i> 内存任一超阈值就熔断（先保护自己）；
 * 恢复用「且」：CPU <i>且</i> 内存都回落到恢复阈值以下才解除（避免在阈值边缘反复横跳）。
 * 恢复阈值还会被夹到熔断阈值之下（{@link #applyPolicyThresholds}），
 * 防止策略配错成 recover ≥ fuse 导致"刚熔断就恢复"的抖动。</p>
 *
 * <h2>磁盘水位不在这里判断</h2>
 * <p>磁盘保护与策略无关，{@link #evaluate} 末尾只是顺带把水位写进 NodeRuntime；
 * 没有绑定策略的节点由心跳直接调 {@code nodeRuntime.setDiskExhausted}，
 * 所以磁盘永远是生效的。</p>
 */
@Slf4j
@Component
public class SelfProtectionImpl implements SelfProtection {

    private final NodeRuntime nodeRuntime;

    /** 本地并发上限，来自 frame.node.max-concurrency */
    private final int maxConcurrency;

    private final AtomicInteger overCount = new AtomicInteger();
    /** 本地熔断用的最大并发（取熔断前的配额） */
    private volatile int throttleQuota = -1;
    private volatile boolean throttled = false;

    /** 启动阈值：只有绑定了 b_node_guard_policy 的节点才会被评估，评估前一定先 applyPolicyThresholds */
    private volatile int cpuFuse;
    private volatile int cpuRecover;
    private volatile int memFuse;
    private volatile int memRecover;
    private volatile int continuousCount;

    /**
     * 阈值不再来自 frame.self-protection.*：心跳每次先读 b_node_guard_policy，
     * 命中策略才 {@link #evaluate}，并由 {@link #applyPolicyThresholds} 覆盖这里的初值。
     */
    public SelfProtectionImpl(FrameProperties properties, NodeRuntime nodeRuntime) {
        this.nodeRuntime = nodeRuntime;
        this.maxConcurrency = Math.max(1, properties.getNode().getMaxConcurrency());
        this.throttleQuota = Math.max(1, this.maxConcurrency / 2);
    }

    /**
     * 由 H1 指令下发的阈值（控制面主动调参时用）。
     *
     * <p>每个值都带 {@code > 0} 守卫：H1 报文的字段是可空的，null/0 表示「这次没带，
     * 沿用现有值」，而不是「把它设成 0」。这是与 {@link #applyPolicyThresholds} 最大的区别——
     * 那条路来自库里的策略，字段 NOT NULL，不存在"没带"的情况。</p>
     */
    public void applyThresholds(int cpuWarn, int cpuFuse, int cpuRecover, int memWarn, int memFuse, int memRecover,
                                Integer continuous) {
        if (cpuFuse > 0) {
            this.cpuFuse = cpuFuse;
        }
        if (cpuRecover > 0 && cpuRecover < this.cpuFuse) {
            this.cpuRecover = cpuRecover;
        }
        if (memFuse > 0) {
            this.memFuse = memFuse;
        }
        if (memRecover > 0 && memRecover < this.memFuse) {
            this.memRecover = memRecover;
        }
        if (continuous != null && continuous > 0) {
            this.continuousCount = continuous;
        }
        log.info("自保阈值已更新 cpu {}/{} mem {}/{} 连续 {}", this.cpuFuse, this.cpuRecover, this.memFuse, this.memRecover,
                this.continuousCount);
    }

    /**
     * 用库里绑定的策略（{@code b_node_guard_policy}）覆盖阈值。
     *
     * <p>与 {@link #applyThresholds} 的区别：这些值来自控制面维护的策略，不是「这次下发的是空值」，
     * 所以直接取策略值（策略字段在库里都是 NOT NULL），不做 {@code > 0} 守卫。</p>
     */
    public void applyPolicyThresholds(int cpuFuse, int cpuRecover, int memFuse, int memRecover, int continuous) {
        this.cpuFuse = cpuFuse;
        this.cpuRecover = Math.min(cpuRecover, cpuFuse - 1);
        this.memFuse = memFuse;
        this.memRecover = Math.min(memRecover, memFuse - 1);
        this.continuousCount = Math.max(1, continuous);
        this.overCount.set(0);
        log.info("过载保护策略生效 cpu {}/{} mem {}/{} 连续 {}", this.cpuFuse, this.cpuRecover, this.memFuse,
                this.memRecover, this.continuousCount);
    }

    /**
     * 解除本地自保并恢复配额，用于「节点没有绑定过载保护策略」或策略被停用/删除。
     *
     * @return 之前是否处于熔断状态（false 表示本来就没熔断）
     */
    public boolean releaseThrottle(String reason) {
        this.overCount.set(0);
        if (!this.throttled) {
            return false;
        }
        this.throttled = false;
        nodeRuntime.setFuse(0, reason);
        nodeRuntime.setOverloadFused(false, reason);
        nodeRuntime.setQuota(-1);
        log.info("{}", reason);
        return true;
    }

    /**
     * 每次心跳调一次：判过载（触发用「或」、恢复用「且」），顺带刷新磁盘水位。
     *
     * <p>调用前提：<b>本节点已绑定启用中的 {@code b_node_guard_policy}</b>，
     * 阈值已由 {@link #applyPolicyThresholds} 覆盖。未绑定的节点根本不会走到这里，
     * 否则全 0 的初值会让第一次采样就熔断。</p>
     *
     * <p>{@code overCount} 只在连续超阈值时累加、恢复正常即清零：
     * 这样"偶尔尖峰"不会熔断，只有"持续高位"才熔断；但因为恢复判据要求两个指标都回落，
     * 处于"CPU 回落了、内存还高"的中间态时计数保持不动，也不会误熔断。</p>
     */
    public void evaluate(ResourceProbe.Sample sample, int warnPercent) {
        double cpu = sample.cpuUsage == null ? 0 : sample.cpuUsage.doubleValue();
        double mem = sample.memUsage == null ? 0 : sample.memUsage.doubleValue();
        boolean over = cpu >= cpuFuse || mem >= memFuse;
        if (over) {
            int count = overCount.incrementAndGet();
            if (!throttled && count >= continuousCount) {
                throttled = true;
                nodeRuntime.setFuse(1, String.format("本地自保：CPU %.1f%%，内存 %.1f%%", cpu, mem));
                // 达到熔断阈值就不再订阅任何 Topic：先把已到的任务跑完，恢复前不再拉新消息
                nodeRuntime.setOverloadFused(true, String.format("本地自保：CPU %.1f%%，内存 %.1f%%", cpu, mem));
                nodeRuntime.setQuota(Math.max(1, Math.min(throttleQuota, maxConcurrency / 2)));
            }
        } else if (cpu <= cpuRecover && mem <= memRecover) {
            overCount.set(0);
            if (throttled) {
                throttled = false;
                nodeRuntime.setFuse(0, String.format("本地自保解除：CPU %.1f%%，内存 %.1f%%", cpu, mem));
                // 回到恢复阈值以下：解除停止订阅，由心跳调度按节点表里的清单重新订阅
                nodeRuntime.setOverloadFused(false, String.format("本地自保解除：CPU %.1f%%，内存 %.1f%%", cpu, mem));
                nodeRuntime.setQuota(-1);
            }
        }
        boolean diskLow = sample.diskFreePercent < warnPercent;
        nodeRuntime.setDiskExhausted(diskLow, sample.diskFreePercent);
    }

    /**
     * 连续失败达到阈值就熔断一会儿。
     *
     * <p>两个参数都来自任务快照（控制面按抽帧策略写进 b_frame_task）：
     * {@code pauseAfterFail} 连败几次熔断、{@code fuseMinutes} 熔断多久。
     * 任一缺失都走"不熔断 + 打日志"，执行端不替控制面决定熔断策略。</p>
     *
     * <p>熔断只设置 {@code localFuseUntil}（暂停领新任务），不会停止订阅——
     * 消息还会继续进来，只是被判为跳过。这是有意的：连续失败时问题在流地址或算法侧，
     * 不订阅反而会让控制面看不出节点还活着。</p>
     */
    public void onTaskFailed(Integer pauseAfterFail, Integer fuseMinutes) {
        int threshold = pauseAfterFail;
        int fails = consecutiveFails.incrementAndGet();
        if (fails >= threshold) {
            if (fuseMinutes == null || fuseMinutes < 1) {
                // 快照没带熔断时长就不熔断：执行端不再自己补一个「5 分钟」出来
                log.warn("任务快照未给出 backoff_seconds（熔断分钟数），达到连续失败 {} 次但不做本地熔断", fails);
                consecutiveFails.set(0);
                return;
            }
            nodeRuntime.fuseLocally(fuseMinutes, "连续失败 " + fails + " 次");
            consecutiveFails.set(0);
        }
    }

    /**
     * 按任务结果记账（连续失败熔断）。执行端以前根本没调这里，连续失败熔断形同虚设；
     * 现在由 {@code TaskServiceImpl} 在回写任务状态后、发 K2 之前统一调一次。
     *
     * <p>只看"任务失败"这一个信号：算法失败不算任务失败，所以不会触发这里的熔断——
     * 这是刻意的，否则一个算法网关 401 就能把整个节点停掉。</p>
     */
    public void onTaskFinished(int status, Integer pauseAfterFail, Integer fuseMinutes) {
        if (status == FrameConstants.TASK_STATUS_FAILED) {
            onTaskFailed(pauseAfterFail, fuseMinutes);
        } else {
            onTaskSucceeded();
        }
    }

    public void onTaskSucceeded() {
        consecutiveFails.set(0);
    }

    private final AtomicInteger consecutiveFails = new AtomicInteger();

    public boolean throttled() {
        return throttled;
    }

    public int consecutiveFails() {
        return consecutiveFails.get();
    }
}
