package plus.fire.frame.modules.node.domain;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * 熔断闸门——<b>什么情况下不许再拉新任务</b>。
 *
 * <p>三个来源都落在这里，能否领任务只读这一处：</p>
 * <ul>
 *   <li>控制面 H1 档位 {@code fuseAction}：0 正常、1 暂停领新、2 暂停消费、3 全停；</li>
 *   <li>本地连续失败熔断 {@code localFuseUntil}，到期自动恢复；</li>
 *   <li>过载保护 {@code overloadFused}，由 CPU/内存阈值触发，恢复后要等心跳按节点表重新订阅。</li>
 * </ul>
 *
 * <p>过载触发时会回调监听者（消费者据此停止订阅）；恢复不直接回调，
 * 而是置 {@link #takeOverloadRecoverPending()}，由心跳在下一拍决定怎么恢复。</p>
 */
@Slf4j
public final class OverloadGuard {

    private final NodeState state;

    /**
     * 监听者用写时复制集合：回调发生在消费线程与心跳线程，遍历时不能被增删打断，
     * 而注册只发生在启动阶段，复制成本可以忽略。
     */
    private final List<Consumer<Boolean>> listeners = new CopyOnWriteArrayList<>();

    public OverloadGuard(NodeState state) {
        this.state = state;
    }

    /** 原子读 + 缓存：本地熔断到期一次就写回 0，避免每次都算时间差 */
    public boolean locallyFused() {
        long until = state.localFuseUntil;
        if (until <= 0L) {
            return false;
        }
        if (System.currentTimeMillis() < until) {
            return true;
        }
        state.localFuseUntil = 0L;
        return false;
    }

    public int localFuseRemainSeconds() {
        long until = state.localFuseUntil;
        long remain = until - System.currentTimeMillis();
        return remain <= 0L ? 0 : (int) ((remain + 999L) / 1000L);
    }

    /** 连续失败达到阈值时按下发时长熔断；时长不足 1 分钟视为控制面没要求熔断 */
    public void fuseLocally(int minutes, String reason) {
        if (minutes < 1) {
            log.warn("连续失败达到阈值但未下发熔断时长，仅记录不熔断：{}", reason);
            return;
        }
        state.localFuseUntil = System.currentTimeMillis() + minutes * 60_000L;
        log.warn("本地连续失败熔断 {} 分钟：{}", minutes, reason);
    }

    public void setFuse(int action, String reason) {
        state.fuseAction = action;
        log.warn("过载熔断动作切换为 {}（{}）", action, reason);
    }

    public int fuseAction() {
        return state.fuseAction;
    }

    public boolean isOverloadFused() {
        return state.overloadFused;
    }

    /**
     * 过载保护开关。
     *
     * <p>只在状态真的翻转时动作：调用方是心跳线程，每次采样都会调一次，
     * 不判变化就会在每拍都打印一遍同样的日志、回调一遍监听者。</p>
     */
    public void setOverloadFused(boolean fused, String reason) {
        if (state.overloadFused == fused) {
            return;
        }
        state.overloadFused = fused;
        if (fused) {
            state.overloadRecoverPending = false;
            log.warn("过载保护触发：{}", reason);
        } else {
            state.overloadRecoverPending = true;
            log.warn("过载保护解除：{}", reason);
        }
        for (Consumer<Boolean> listener : listeners) {
            listener.accept(fused);
        }
    }

    /** 监听者：参数为 true 表示刚触发过载，false 表示刚解除 */
    public void addListener(Consumer<Boolean> listener) {
        listeners.add(listener);
    }

    /** 取走「刚恢复」标记，取过一次即消费掉，避免重复走恢复流程 */
    public boolean takeOverloadRecoverPending() {
        if (!state.overloadRecoverPending) {
            return false;
        }
        state.overloadRecoverPending = false;
        return true;
    }

    public List<Consumer<Boolean>> listeners() {
        return listeners;
    }
}
