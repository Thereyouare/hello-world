package plus.fire.frame.modules.node.domain;

/**
 * 本节点的内存运行态——并发、熔断、磁盘、采集设置四项的全部可变状态，都挂在同一个对象上。
 *
 * <p>这四项互相耦合：能否领任务要同时看熔断档位、过载标记、熔断截止时间和磁盘水位；
 * 领到任务前要先判并发配额。把它们放在一个对象里，判断和执行读的是同一份内存，
 * 不存在"查的时候还好、做的时候已经不是那样"的窗口。</p>
 *
 * <p>只有 {@link NodeRuntime} 内的组件持有本对象；其余类一律通过组件的方法操作，不直接改字段。</p>
 */
public final class NodeState {

    // ---- 并发：在途任务数、控制面配额、节点上限 ----

    /** 在途任务数 */
    int runningTasks;
    /** 控制面下发或本地自保压下来的并发上限；-1 表示没有配额限制 */
    int quota = -1;
    /** b_frame_node.max_concurrency，心跳同步；-1 表示还没读到库值 */
    int nodeMaxConcurrency = -1;

    // ---- 熔断：控制面档位、本地连续失败、过载保护 ----

    /** H1 熔断档位：0 未熔断 / 1 暂停领新 / 2 暂停消费 / 3 全停 */
    int fuseAction;
    /** 本地连续失败熔断的截止时刻（毫秒时间戳），0 表示不在熔断期 */
    long localFuseUntil;
    /** 过载保护已触发：停止订阅，在途任务跑完即收手 */
    boolean overloadFused;
    /** 过载已回到恢复阈值，等待按节点表重新订阅 */
    boolean overloadRecoverPending;

    // ---- 磁盘：水位告警 ----

    /** 可用率已低于告警水位 */
    boolean diskExhausted;
    /** 最近一次采样到的磁盘可用率（%） */
    double lastDiskFreePercent;
    /** 当前生效的磁盘告警水位（%） */
    int diskWarnPercent;

    // ---- 采集：H7 下发项 ----

    /** 采集项逗号串（1 CPU / 2 内存 / 3 磁盘 / 4 网络 / 5 运行任务数），null 表示全采 */
    String metricItems;
    /** 采集间隔（秒），null 表示沿用配置值 */
    Integer metricInterval;
    /** 指标保留天数，本进程只回显 */
    Integer metricKeepDays;

    // ---- 停机 ----

    /** 进程正在优雅停机 */
    boolean stopping;
}
