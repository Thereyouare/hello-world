package plus.fire.frame.modules.node.domain;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 进程状态——<b>本节点是否还在正常接活、最近一次心跳有没有成功</b>。
 *
 * <p>停机标志置位一次就不再复位，置位之后消费线程不再领新任务，直到进程退出。
 * 心跳结果记在这里供存活接口回显，避免各服务各存一份。</p>
 *
 * <p>流地址缓存的命中/未命中/锁超时计数也收在这里：它们是"本节点运行得怎么样"的一部分，
 * 由取址模块累加、由存活快照读出，不额外开一个计数器对象（MIN-03）。</p>
 */
public final class NodeStatus {

    private final NodeState state;

    /** 最近一次心跳是否成功 */
    private volatile boolean lastBeatOk;

    /** 结果回写（K2）连续失败次数，发送成功一次即清零 */
    private volatile long reportFailureCount;

    /** 进程启动时刻（毫秒时间戳），存活接口据此算运行时长 */
    private final long startedAt = System.currentTimeMillis();

    /** 流地址本地/Redis 命中的次数 */
    private final AtomicLong cacheHitCount = new AtomicLong();

    /** 两级缓存都没命中、真正去取址的次数 */
    private final AtomicLong cacheMissCount = new AtomicLong();

    /** 取址锁等待超时次数：出现就说明同一设备在被多线程/多节点抢 */
    private final AtomicLong lockTimeoutCount = new AtomicLong();

    /** Redis 降级次数（每次异常都记，只用于观测；日志侧只 warn 一次） */
    private final AtomicLong cacheDegradedCount = new AtomicLong();

    public NodeStatus(NodeState state) {
        this.state = state;
    }

    public boolean isStopping() {
        return state.stopping;
    }

    public void markStopping() {
        state.stopping = true;
    }

    public boolean lastBeatOk() {
        return lastBeatOk;
    }

    public void setLastBeatOk(boolean ok) {
        this.lastBeatOk = ok;
    }

    public long reportFailureCount() {
        return reportFailureCount;
    }

    public void setReportFailureCount(long count) {
        this.reportFailureCount = count;
    }

    public long startedAt() {
        return startedAt;
    }

    // ---------------------------------------------------------------- 流地址缓存计数

    public void markCacheHit() {
        cacheHitCount.incrementAndGet();
    }

    public void markCacheMiss() {
        cacheMissCount.incrementAndGet();
    }

    public void markLockTimeout() {
        lockTimeoutCount.incrementAndGet();
    }

    public void markCacheDegraded() {
        cacheDegradedCount.incrementAndGet();
    }

    public long cacheHitCount() {
        return cacheHitCount.get();
    }

    public long cacheMissCount() {
        return cacheMissCount.get();
    }

    public long lockTimeoutCount() {
        return lockTimeoutCount.get();
    }

    public long cacheDegradedCount() {
        return cacheDegradedCount.get();
    }

    /**
     * 命中率，0~1，分母为 0 时返回 0。
     *
     * <p>用命中率而不是分别暴露两个计数：八章观察表要判的是"缓存有没有起作用"，
     * 两个绝对值还要调用方自己相除，容易算错也容易看错。</p>
     */
    public double cacheHitRatio() {
        long hit = cacheHitCount.get();
        long total = hit + cacheMissCount.get();
        return total == 0 ? 0.0 : (double) hit / total;
    }
}
