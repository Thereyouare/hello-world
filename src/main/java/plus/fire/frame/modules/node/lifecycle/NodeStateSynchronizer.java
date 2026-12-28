package plus.fire.frame.modules.node.lifecycle;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.modules.node.domain.entity.FrameNode;
import plus.fire.frame.modules.device.mapper.FrameNodeMapper;
import plus.fire.frame.modules.node.service.ConsumerControl;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

import java.util.ArrayList;
import java.util.List;

/**
 * 库 → 执行端的单向同步通道：节点编码、订阅清单、消费线程数、指标设置。
 *
 * <p>执行端没有"定时重新加载配置"的机制，控制面改了库（节点编码、subscribe_topics、
 * max_concurrency、metric_interval 等）之后，只能等下一次心跳把变更带进内存。所以同步逻辑从心跳调度器里独立出来，
 * 由调度器在每拍调用，避免调度器既管时钟又管业务同步。</p>
 *
 * <p>同步只在库值真的变化时动作：每拍无条件重拉消费者，会让消费线程在两个心跳之间反复重建。
 * 订阅清单只改内存不落盘——库本来就能读到这份清单，无需再写一份缓存。</p>
 */
@Slf4j
@Component
public class NodeStateSynchronizer {

    private final HeartbeatService heartbeatService;
    private final NodeIdentityHolder identityHolder;
    private final ConsumerControl consumerControl;
    private final FrameNodeMapper frameNodeMapper;
    private final NodeRuntime nodeRuntime;
    private final SubscriptionManager subscriptions;

    /** 上一次从库里读到的 subscribe_topics，用于判断控制面是否改过这一栏 */
    private volatile List<String> lastDbTopics = List.of();

    public NodeStateSynchronizer(HeartbeatService heartbeatService,
                                 NodeIdentityHolder identityHolder,
                                 ConsumerControl consumerControl,
                                 FrameNodeMapper frameNodeMapper,
                                 NodeRuntime nodeRuntime,
                                 SubscriptionManager subscriptions) {
        this.heartbeatService = heartbeatService;
        this.identityHolder = identityHolder;
        this.consumerControl = consumerControl;
        this.frameNodeMapper = frameNodeMapper;
        this.nodeRuntime = nodeRuntime;
        this.subscriptions = subscriptions;
    }

    /**
     * 启动时把 {@code b_frame_node} 的指标三列（metric_items/metric_interval/metric_keep_days）
     * 同步进内存——心跳节拍的真源就在这里，启动自检据此判断 metric_interval 是否已配置。
     *
     * @return 节点行是否存在（false = 读行失败或库里查不到本节点；调用方打提示后照常走节拍检查，
     *         metric_interval 未同步自然落入暂停分支，库恢复后随拍自动心跳）
     */
    public boolean applyStartupNodeSettings() {
        FrameNode node = loadNode();
        if (node == null) {
            return false;
        }
        nodeRuntime.applyMetricConfig(node.getMetricItems(), node.getMetricInterval(), node.getMetricKeepDays());
        return true;
    }

    /**
     * 启动订阅：先写清单再重拉消费者——refresh() 读的是订阅清单，只重拉不写会让线程按旧清单起。
     * 清单为空时不起线程，等控制面下发切换指令。
     */
    public void applyStartupTopics() {
        List<String> topics = resolveStartupTopics();
        if (topics.isEmpty()) {
            log.warn("启动时 b_frame_node 与本地清单均无订阅 Topic，暂不启动消费者；等待控制面下发切换指令");
            return;
        }
        subscriptions.replace(topics, "启动恢复");
        log.info("启动订阅清单 {}，开始消费", topics);
        consumerControl.refresh();
    }

    /**
     * 启动时该订阅什么 Topic——「库是唯一真相，本地文件只是缓存」。
     *
     * <p>顺序：{@code b_frame_node.subscribe_topics}（控制面在节点管理页维护的期望值，逗号分隔）
     * → 读到就记进 {@code lastDbTopics}，否则下一个心跳会把同一份变更再应用一遍
     * → 库里为空才回落本地 topics.json（上一次切换指令的残留，用于"库里还没配"的过渡期）。</p>
     */
    private List<String> resolveStartupTopics() {
        FrameNode node;
        try {
            // 启动读节点行必须容错：注册成功后库瞬断，异常若冒到 ApplicationReadyEvent 整个进程会退出，
            // 与启动口径"库不可用时只落本地清单、不领任务，进程继续跑"矛盾
            node = frameNodeMapper.selectByNodeName(identityHolder.nodeName());
        } catch (RuntimeException e) {
            log.warn("启动读节点行失败：{}，回落本地清单", e.getMessage());
            node = null;
        }
        if (node != null) {
            List<String> fromDb = splitTopics(node.getSubscribeTopics());
            if (!fromDb.isEmpty()) {
                lastDbTopics = fromDb;
                log.info("启动订阅清单来源=b_frame_node.subscribe_topics：{}", fromDb);
                return fromDb;
            }
            log.info("b_frame_node 未配置 subscribe_topics（节点 {}），回落到本地清单", identityHolder.nodeName());
        } else {
            log.warn("b_frame_node 查不到节点 {}，回落到本地清单", identityHolder.nodeName());
        }
        List<String> local = new ArrayList<>(subscriptions.load().getTopics());
        if (!local.isEmpty()) {
            log.info("启动订阅清单来源=本地 topics.json：{}", local);
        }
        return local;
    }

    /** subscribe_topics 是 varchar(512) 逗号串，空串与多余逗号都要滤掉 */
    private List<String> splitTopics(String raw) {
        List<String> topics = new ArrayList<>();
        if (raw == null || raw.isBlank()) {
            return topics;
        }
        for (String part : raw.split(",")) {
            String topic = part.trim();
            if (!topic.isEmpty()) {
                topics.add(topic);
            }
        }
        return topics;
    }

    /**
     * 过载恢复后重新订阅。
     *
     * <p>先找库里的期望清单；库里也没配就退回落盘的上一次清单——
     * 否则一旦过载停过订阅，节点会一直挂着不干活，直到控制面手动再发一次清单。</p>
     */
    public void resumeAfterOverload() {
        List<String> topics = new ArrayList<>();
        FrameNode node = loadNode();
        if (node != null) {
            topics = splitTopics(node.getSubscribeTopics());
        }
        if (topics.isEmpty()) {
            topics = new ArrayList<>(subscriptions.load().getTopics());
        }
        if (topics.isEmpty()) {
            log.warn("过载已恢复，但库里与本地清单都没有订阅 Topic，保持停止状态");
            return;
        }
        log.info("过载已恢复，按清单重新订阅 {}", topics);
        subscriptions.restoreInMemory(topics, "过载恢复");
        consumerControl.refresh();
    }

    /** 库 → 执行端的同步：节点编码、订阅清单、消费线程数、指标设置 */
    public void syncFromDb() {
        FrameNode node = loadNode();
        if (node == null) {
            return;
        }
        syncNodeCode(node);
        syncSubscriptionFromDb(node);
        syncMetricSettings(node);
        followConsumerCount();
    }

    private FrameNode loadNode() {
        try {
            return frameNodeMapper.selectByNodeName(identityHolder.nodeName());
        } catch (RuntimeException e) {
            log.warn("心跳读节点行失败：{}", e.getMessage());
            return null;
        }
    }

    /** 控制面补发过节点编码时同步到内存，否则沿用本机配置 */
    private void syncNodeCode(FrameNode node) {
        String dbCode = node.getNodeCode();
        if (dbCode == null || dbCode.isBlank() || dbCode.equals(heartbeatService.nodeCode())) {
            return;
        }
        log.info("节点编码随库变更 {} -> {}", heartbeatService.nodeCode(), dbCode);
        heartbeatService.refreshNodeCode(dbCode);
    }

    /** 跟随库里的 subscribe_topics，只在库值真的变化时才动 */
    private void syncSubscriptionFromDb(FrameNode node) {
        List<String> dbTopics = splitTopics(node.getSubscribeTopics());
        if (dbTopics.equals(lastDbTopics)) {
            return;
        }
        lastDbTopics = dbTopics;
        if (dbTopics.isEmpty()) {
            return;
        }
        log.info("订阅清单随库变更：{}", dbTopics);
        subscriptions.restoreInMemory(dbTopics, "跟随 b_frame_node.subscribe_topics");
        consumerControl.refresh();
    }

    /**
     * 指标三列随库同步（心跳节拍真源就在 metric_interval 上）。
     *
     * <p>只在库值真的变化时 apply：apply 内部会打日志，每拍无条件调会让日志刷屏。
     * 库是唯一真相——H7 下发的内存值持续到控制面下次改库为止，库变更会覆盖它。</p>
     */
    private void syncMetricSettings(FrameNode node) {
        boolean changed = !equalsNullable(node.getMetricItems(), nodeRuntime.metricItems())
                || !equalsNullable(node.getMetricInterval(), nodeRuntime.configuredMetricInterval())
                || !equalsNullable(node.getMetricKeepDays(), nodeRuntime.metricKeepDays());
        if (changed) {
            nodeRuntime.applyMetricConfig(node.getMetricItems(), node.getMetricInterval(), node.getMetricKeepDays());
        }
    }

    /** null 与 null 视为相等，避免"库里没配、内存也没配"被误判成变更 */
    private boolean equalsNullable(Object a, Object b) {
        return a == null ? b == null : a.equals(b);
    }

    /** 消费线程数跟随 {@code b_frame_node.max_concurrency}，变化时重拉 */
    private void followConsumerCount() {
        if (nodeRuntime.nodeMaxConcurrency() <= 0) {
            return;
        }
        if (consumerControl.consumerCount() != nodeRuntime.effectiveConsumerCount()) {
            consumerControl.refresh();
        }
    }
}
