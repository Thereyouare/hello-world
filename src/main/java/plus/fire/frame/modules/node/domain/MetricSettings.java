package plus.fire.frame.modules.node.domain;

import lombok.extern.slf4j.Slf4j;

/**
 * 指标采集设置——<b>心跳这一拍采哪几项、隔几秒采一次</b>。
 *
 * <p>采集项是 5 个开关拼成的逗号串：1 CPU / 2 内存 / 3 磁盘 / 4 网络 / 5 运行任务数。
 * 真源是 {@code b_frame_node} 的三列（启动时与每拍心跳随库同步），控制面 H7 可即时下发内存覆盖；
 * 控制面随后改库的，以库值为准（库是唯一真相）。</p>
 *
 * <p><b>采集间隔即心跳节拍</b>：{@link plus.fire.frame.modules.node.lifecycle.HeartbeatScheduler} 按它节流，
 * 控制面改一处即真正生效。
 * 间隔为 null 表示库列 {@code metric_interval} 尚未同步到合法值——此时心跳业务暂停（节点照常运行），
 * 控制面补值后随库同步自动恢复；这里不设任何默认值兜底——心跳是失联信号本身，
 * 静默落到某个魔法默认值会让"未配置"与"配置为该值"无法区分，问题只能靠日志显式暴露。</p>
 */
@Slf4j
public final class MetricSettings {

    /** 采集项：CPU */
    static final String ITEM_CPU = "1";
    /** 采集项：内存 */
    static final String ITEM_MEMORY = "2";
    /** 采集项：磁盘 */
    static final String ITEM_DISK = "3";
    /** 采集项：网络 */
    static final String ITEM_NETWORK = "4";
    /** 采集项：运行任务数 */
    static final String ITEM_TASKS = "5";

    private final NodeState state;

    public MetricSettings(NodeState state) {
        this.state = state;
    }

    /** 该采集项是否要采；未配置采集项表示全采 */
    public boolean collects(String itemCode) {
        String items = state.metricItems;
        if (items == null || items.isBlank()) {
            return true;
        }
        for (String item : items.split(",")) {
            if (item.trim().equals(itemCode)) {
                return true;
            }
        }
        return false;
    }

    public String items() {
        return state.metricItems;
    }

    public Integer keepDays() {
        return state.metricKeepDays;
    }

    /**
     * 实际生效的间隔（秒）：真源为库值/H7；尚未同步到合法值时返回 null，
     * 由调用方（启动自检 fail-fast、心跳节拍跳过）处理，不在本类造默认值。
     */
    public Integer intervalSeconds() {
        Integer interval = state.metricInterval;
        return (interval != null && interval > 0) ? interval : null;
    }

    /** 库列/H7 下发的原始值（可能为 null 或未生效值），用于变更比对与 H5 回显 */
    public Integer configuredInterval() {
        return state.metricInterval;
    }

    /**
     * H7 下发或库值同步。
     *
     * <p>null 表示本次不改：控制面可能只发其中一两项，缺省项沿用当前值，
     * 不能理解成「改回默认」。</p>
     */
    public void apply(String items, Integer interval, Integer keepDays) {
        if (items != null) {
            state.metricItems = items;
        }
        if (interval != null) {
            state.metricInterval = interval;
        }
        if (keepDays != null) {
            state.metricKeepDays = keepDays;
        }
        log.info("指标采集设置 items={} intervalSeconds={} keepDays={}",
                state.metricItems, intervalSeconds(), state.metricKeepDays);
    }
}
