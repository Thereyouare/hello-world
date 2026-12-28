package plus.fire.frame.modules.node.domain;

import lombok.extern.slf4j.Slf4j;

/**
 * 磁盘水位闸门——<b>盘快满了就停止领新任务</b>。
 *
 * <p>落盘是本节点的硬依赖：抽帧成功但写不进盘，等于白跑还占着并发席位。
 * 所以水位低到告警线以下时，宁可停手等人工清理，也不继续往盘上堆图。</p>
 *
 * <p>水位阈值可由控制面 H4 下发，也可由心跳从 {@code b_frame_node} 同步，
 * 两者都是全局口径，不区分任务。</p>
 */
@Slf4j
public final class DiskGuard {

    private final NodeState state;

    public DiskGuard(NodeState state) {
        this.state = state;
    }

    public boolean isExhausted() {
        return state.diskExhausted;
    }

    /**
     * 心跳每拍刷新水位结论。
     *
     * <p>只在结论翻转时打日志：每拍都打会把「磁盘告警」的检索价值冲没。</p>
     */
    public void setExhausted(boolean exhausted, double freePercent) {
        state.lastDiskFreePercent = freePercent;
        if (state.diskExhausted == exhausted) {
            return;
        }
        state.diskExhausted = exhausted;
        if (exhausted) {
            log.warn("磁盘可用率 {}% 低于告警水位 {}%，停止领取新任务", text(freePercent), state.diskWarnPercent);
        } else {
            log.warn("磁盘可用率 {}% 回到告警水位 {}% 以上，恢复领取任务", text(freePercent), state.diskWarnPercent);
        }
    }

    public void setWarnPercent(int warnPercent) {
        state.diskWarnPercent = warnPercent;
    }

    public int warnPercent() {
        return state.diskWarnPercent;
    }

    public double lastFreePercent() {
        return state.lastDiskFreePercent;
    }

    /** 停领原因里的磁盘描述；水位正常时返回 null */
    public String describe() {
        if (!state.diskExhausted) {
            return null;
        }
        return String.format("磁盘水位不足（可用 %.2f%%，阈值 %d%%）",
                state.lastDiskFreePercent, state.diskWarnPercent);
    }

    private static String text(double value) {
        return String.format("%.2f", value);
    }
}
