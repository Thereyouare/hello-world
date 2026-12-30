package plus.fire.frame.modules.node.domain;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * 节点运行态——<b>本节点此刻还能不能干活</b>。
 *
 * <p>对外只回答四件事：能不能领新任务、为什么不能、能不能继续消费、要不要立刻停消费。
 * 四者都同时取决于并发配额、熔断档位和磁盘水位，所以判定集中写在这里，各消费线程与心跳不再各判一套。</p>
 *
 * <p>状态本身由四个内聚的门禁分担：{@link ConcurrencyQuota}（并发）、{@link OverloadGuard}（熔断）、
 * {@link DiskGuard}（磁盘）、{@link MetricSettings}（采集），{@link NodeStatus}（停机与心跳）。
 * 它们读写同一份 {@link NodeState}，因此本类的判定看到的是同一时刻的一致视图。</p>
 */
@Slf4j
@Component
public class NodeRuntime {

    private final ConcurrencyQuota concurrency;
    private final OverloadGuard overload;
    private final DiskGuard disk;
    private final MetricSettings metrics;
    private final NodeStatus status;
    private final SubscriptionManager subscriptions;

    public NodeRuntime(FrameProperties properties, SubscriptionManager subscriptions) {
        NodeState state = new NodeState();
        this.concurrency = new ConcurrencyQuota(state, properties);
        this.overload = new OverloadGuard(state);
        this.disk = new DiskGuard(state);
        this.metrics = new MetricSettings(state);
        this.status = new NodeStatus(state);
        this.subscriptions = subscriptions;
    }

    // ---------------------------------------------------------------- 并发

    public int runningTasks() {
        return concurrency.runningTasks();
    }

    /** 占一个并发席位 */
    public int acquire() {
        return concurrency.acquire();
    }

    /** 归还并发席位，必须写在 finally 里 */
    public int release() {
        return concurrency.release();
    }

    public int effectiveConcurrency() {
        return concurrency.effectiveConcurrency();
    }

    public int effectiveConsumerCount() {
        return concurrency.effectiveConsumerCount();
    }

    public int nodeMaxConcurrency() {
        return concurrency.nodeMaxConcurrency();
    }

    public void setNodeMaxConcurrency(int maxConcurrency) {
        concurrency.setNodeMaxConcurrency(maxConcurrency);
    }

    public void setQuota(int quota) {
        concurrency.setQuota(quota);
    }

    public int quota() {
        return concurrency.quota();
    }

    // ---------------------------------------------------------------- 熔断

    public void setFuse(int action, String reason) {
        overload.setFuse(action, reason);
    }

    public int fuseAction() {
        return overload.fuseAction();
    }

    public void fuseLocally(int minutes, String reason) {
        overload.fuseLocally(minutes, reason);
    }

    public boolean locallyFused() {
        return overload.locallyFused();
    }

    public boolean isOverloadFused() {
        return overload.isOverloadFused();
    }

    public void setOverloadFused(boolean fused, String reason) {
        overload.setOverloadFused(fused, reason);
    }

    public void addOverloadListener(Consumer<Boolean> listener) {
        overload.addListener(listener);
    }

    public boolean takeOverloadRecoverPending() {
        return overload.takeOverloadRecoverPending();
    }

    // ---------------------------------------------------------------- 磁盘

    public void setDiskExhausted(boolean exhausted, double freePercent) {
        disk.setExhausted(exhausted, freePercent);
    }

    public void setDiskWarnPercent(int warnPercent) {
        disk.setWarnPercent(warnPercent);
    }

    public int diskWarnPercent() {
        return disk.warnPercent();
    }

    public boolean isDiskExhausted() {
        return disk.isExhausted();
    }

    public double diskFreePercent() {
        return disk.lastFreePercent();
    }

    // ---------------------------------------------------------------- 指标采集

    public boolean collects(String itemCode) {
        return metrics.collects(itemCode);
    }

    public Integer metricKeepDays() {
        return metrics.keepDays();
    }

    public String metricItems() {
        return metrics.items();
    }

    /** 库列/H7 下发的原始间隔值（可能为 null），供库值变更比对，不含兜底语义 */
    public Integer configuredMetricInterval() {
        return metrics.configuredInterval();
    }

    /**
     * 实际生效的心跳/采集间隔（秒）；null = 库列 metric_interval 尚未同步到合法值（部署错误，
     * 启动自检会拦截），调用方不得自行造默认值。
     */
    public Integer metricIntervalSeconds() {
        return metrics.intervalSeconds();
    }

    public void applyMetricConfig(String items, Integer interval, Integer keepDays) {
        metrics.apply(items, interval, keepDays);
    }

    // ---------------------------------------------------------------- 停机与心跳

    public void setStopping(boolean stopping) {
        if (stopping) {
            status.markStopping();
        }
    }

    public boolean isStopping() {
        return status.isStopping();
    }

    public boolean lastBeatOk() {
        return status.lastBeatOk();
    }

    public void setLastBeatOk(boolean ok) {
        status.setLastBeatOk(ok);
    }

    public long startedAt() {
        return status.startedAt();
    }

    /**
     * 算法结果回调连续失败次数。
     *
     * <p>写在这里而不是让状态快照去问 Kafka 生产者：PING 与心跳都从同一个地方取数，
     * 换传输层时不必再改状态快照的依赖。由 {@code AlgorithmResultPublisherImpl} 在发送成功/失败时喂进来。</p>
     */
    public long reportFailureCount() {
        return status.reportFailureCount();
    }

    public void setReportFailureCount(long count) {
        status.setReportFailureCount(count);
    }

    // ---------------------------------------------------------------- 流地址缓存

    /**
     * 流地址缓存计数。
     *
     * <p>由 {@code modules/stream} 累加、存活接口读出：取址模块不自己开计数器，
     * 存活快照也不必反过来依赖取址模块（依赖方向保持 stream → node 单向）。</p>
     */
    public void markCacheHit() {
        status.markCacheHit();
    }

    public void markCacheMiss() {
        status.markCacheMiss();
    }

    public void markLockTimeout() {
        status.markLockTimeout();
    }

    public void markCacheDegraded() {
        status.markCacheDegraded();
    }

    public long cacheHitCount() {
        return status.cacheHitCount();
    }

    public long cacheMissCount() {
        return status.cacheMissCount();
    }

    public long lockTimeoutCount() {
        return status.lockTimeoutCount();
    }

    public long cacheDegradedCount() {
        return status.cacheDegradedCount();
    }

    public double cacheHitRatio() {
        return status.cacheHitRatio();
    }

    // ---------------------------------------------------------------- 订阅清单

    public List<String> subscribedTopics() {
        return subscriptions.topics();
    }

    // ---------------------------------------------------------------- 判定

    /**
     * 能否领新任务。
     *
     * <p>条件取「与」：任何一个闸门关着就不能领。控制面档位 1（暂停领新）与 2（暂停消费）
     * 都还允许消费，只是不再领新任务；档位 3 连消费也停。</p>
     */
    public boolean canClaim() {
        return !status.isStopping()
                && !overload.isOverloadFused()
                && (overload.fuseAction() == 0 || overload.fuseAction() == 2)
                && !overload.locallyFused()
                && !disk.isExhausted();
    }

    /**
     * 停领原因，逐条可读，用于告警与排障。
     *
     * <p>按「最外层先停、最内层后停」的顺序列出，第一个往往是真正的起因。</p>
     */
    public List<String> claimBlockers() {
        List<String> reasons = new ArrayList<>();
        if (status.isStopping()) {
            reasons.add("停机中（停机标志已置位）");
        }
        if (overload.isOverloadFused()) {
            reasons.add("过载保护已触发（本地自保，已停止订阅）");
        }
        int action = overload.fuseAction();
        if (action != 0 && action != 2) {
            reasons.add("控制面 H1 熔断 fuseAction=" + action);
        }
        if (overload.locallyFused()) {
            reasons.add("本地连续失败熔断，剩余 " + overload.localFuseRemainSeconds() + " 秒");
        }
        String diskReason = disk.describe();
        if (diskReason != null) {
            reasons.add(diskReason);
        }
        return reasons;
    }

    /** 能否消费新消息：过载与档位 2/3 都要停，停机也要停 */
    public boolean canConsume() {
        return !status.isStopping()
                && !overload.isOverloadFused()
                && overload.fuseAction() != 2
                && overload.fuseAction() != 3;
    }

    /** 是否必须立刻停掉消费线程：停机或档位 3 */
    public boolean mustStopConsumer() {
        return status.isStopping() || overload.fuseAction() == 3;
    }
}
