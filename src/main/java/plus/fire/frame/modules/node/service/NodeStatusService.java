package plus.fire.frame.modules.node.service;

import java.util.List;

/**
 * 节点状态快照契约：节点「现在能不能干活」的全部对外口径。
 */
public interface NodeStatusService {

    /** 生成一次状态快照 */
    Snapshot snapshot();

    /**
     * 节点状态快照。
     *
     * @param consumedTotal      本节点累计已消费消息数（b_mq_message 按 node_id 统计）
     * @param lastPollAt         最近一次真正拉到消息的毫秒时间戳，用来区分空转与卡住
     * @param reportFailureCount 算法结果回调发送连续失败次数，成功一次即清零
     * @param uptimeSeconds      进程启动至今的秒数
     * @param cacheHitRatio      流地址缓存命中率（0~1）
     * @param cacheMissCount     真正取址次数
     * @param lockTimeoutCount   取址锁等待超时次数
     */
    record Snapshot(String nodeCode,
                    String nodeName,
                    String version,
                    String hostIp,
                    int hostPort,
                    int runningTasks,
                    int effectiveConcurrency,
                    int quota,
                    int fuseAction,
                    boolean localFused,
                    boolean diskExhausted,
                    double diskFreePercent,
                    List<String> subscribedTopics,
                    boolean consumerActive,
                    long consumedTotal,
                    long failedTotal,
                    long reportFailureCount,
                    long lastPollAt,
                    boolean lastBeatOk,
                    boolean controlSecretConfigured,
                    int cpuCores,
                    long memTotalMb,
                    long uptimeSeconds,
                    double cacheHitRatio,
                    long cacheMissCount,
                    long lockTimeoutCount) {
    }
}
