package plus.fire.frame.modules.node.domain;

import lombok.extern.slf4j.Slf4j;
import plus.fire.frame.config.properties.FrameProperties;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 并发配额——<b>本节点同时能干几件活</b>。
 *
 * <p>在途任务数只有这里在加减：消费者领下一条消息时 {@link #acquire()} 占位，
 * 任务结束后 {@link #release()} 归还（必须写在 finally 里，漏一次就永久少一个席位）。
 * 消费循环按 {@link #effectiveConcurrency()} 判断还能不能再拉一条。</p>
 *
 * <p>两个上限取小者：控制面配额（H1 下发或本地自保压下）与本地上限
 * （{@code b_frame_node.max_concurrency}，未同步到之前用配置文件值）。</p>
 */
@Slf4j
public final class ConcurrencyQuota {

    private final NodeState state;
    private final FrameProperties properties;

    /**
     * 自增计数放在 {@link AtomicInteger} 而不是普通 int：它被多条消费线程同时自增，
     * 普通 int 读改写会丢更新，丢掉的就是并发席位。
     */
    private final AtomicInteger runningTasks = new AtomicInteger();

    public ConcurrencyQuota(NodeState state, FrameProperties properties) {
        this.state = state;
        this.properties = properties;
    }

    public int runningTasks() {
        return runningTasks.get();
    }

    /** 占一个并发席位，返回占用后的在途任务数 */
    public int acquire() {
        return runningTasks.incrementAndGet();
    }

    /** 归还一个并发席位；下限夹到 0，防止重复归还把计数打成负数 */
    public int release() {
        return Math.max(runningTasks.decrementAndGet(), 0);
    }

    /**
     * 本节点允许的最大并发 = 本地上限 ∩ 控制面配额，兜底 1。
     *
     * <p>兜底 1 是因为并发为 0 会让消费循环彻底停摆，慢一点远好过不动。</p>
     */
    public int effectiveConcurrency() {
        int local = effectiveConsumerCount();
        int q = state.quota > 0 ? Math.min(local, state.quota) : local;
        return Math.max(q, 1);
    }

    /**
     * 消费线程数：取 {@code b_frame_node.max_concurrency}，心跳同步进来，未同步到之前用配置值。
     *
     * <p>每个消费线程持有自己分到的分区、同时跑一条任务，所以线程数就是本节点的分区份额。</p>
     */
    public int effectiveConsumerCount() {
        int nodeMax = state.nodeMaxConcurrency;
        if (nodeMax > 0) {
            return nodeMax;
        }
        return Math.max(1, properties.getNode().getMaxConcurrency());
    }

    public int nodeMaxConcurrency() {
        return state.nodeMaxConcurrency;
    }

    /** 心跳读到 b_frame_node.max_concurrency 后同步；变化打日志，便于对上控制面的改动时间点 */
    public void setNodeMaxConcurrency(int maxConcurrency) {
        if (maxConcurrency > 0 && maxConcurrency != state.nodeMaxConcurrency) {
            log.info("b_frame_node.max_concurrency 变更 {} -> {}，消费线程数随之调整",
                    state.nodeMaxConcurrency, maxConcurrency);
            state.nodeMaxConcurrency = maxConcurrency;
        }
    }

    public void setQuota(int quota) {
        state.quota = quota;
    }

    public int quota() {
        return state.quota;
    }
}
