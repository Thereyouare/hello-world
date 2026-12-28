package plus.fire.frame.modules.node.lifecycle;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 节点生命周期调度器——只管<b>时钟</b>：启动自检、心跳节拍、把同步与回收交给相邻的专职类。
 *
 * <p>拆成三个类之后，本类只剩"什么时候做什么"：启动时校验/注册/探 Kafka；运行期按
 * {@code frame.node.heartbeat-tick-millis} 醒来看是否到心跳间隔，到点就发心跳、处理过载恢复；
 * 库 → 内存的同步交给 {@link NodeStateSynchronizer}，
 * 停机交给 {@link NodeOfflineHandler}。这样每类的变更理由互不牵连。</p>
 *
 * <h2>启动（{@link #onReady}，只跑一次）</h2>
 * <p>启动各步骤的失败语义（哪一步允许抛、其余失败为什么只记日志）在 {@link #onReady} 方法注释。</p>
 *
 * <h2>运行期（{@link #tick}）</h2>
 * <p>醒得比心跳间隔勤，是为了让过载恢复、订阅跟随、并发上限变更的响应延迟落在秒级而不是心跳周期级；
 * 心跳本身按 {@code b_frame_node.metric_interval}（库值，H7 可即时下发）走；
 * 间隔未就绪时心跳业务暂停（节点照常运行），补值后随库同步自动恢复。</p>
 */
@Slf4j
@Component
public class HeartbeatScheduler {

    private final HeartbeatService heartbeatService;
    private final NodeIdentityHolder identityHolder;
    private final SubscriptionManager subscriptions;
    private final NodeRuntime nodeRuntime;
    private final FrameProperties properties;
    private final NodeStateSynchronizer synchronizer;

    private volatile boolean started = false;
    /** 上一次心跳时间戳；是否真正采由心跳间隔决定 */
    private volatile long lastBeatAt = 0L;
    /**
     * 心跳业务是否因 metric_interval 未就绪而暂停。
     * 暂停不是停机：节点照常消费/响应 H5，只是不执行心跳写库；控制面补值后随库同步自动恢复，
     * 不需要重启——这正是"库值缺失不 fail-fast、由库同步自愈"的裁定口径（12151753 T3）。
     */
    private volatile boolean heartbeatPaused = false;

    public HeartbeatScheduler(HeartbeatService heartbeatService,
                              NodeIdentityHolder identityHolder,
                              SubscriptionManager subscriptions,
                              NodeRuntime nodeRuntime,
                              FrameProperties properties,
                              NodeStateSynchronizer synchronizer) {
        this.heartbeatService = heartbeatService;
        this.identityHolder = identityHolder;
        this.subscriptions = subscriptions;
        this.nodeRuntime = nodeRuntime;
        this.properties = properties;
        this.synchronizer = synchronizer;
    }

    /**
     * 启动自检：应用上下文就绪后只跑一次，完成「校验 → 建档 → 定节拍真源 → 恢复订阅」。
     *
     * <p><b>失败语义</b>：配置校验是唯一允许抛异常的一步，缺必填项属于部署错误，早失败早发现；
     * 其余步骤失败只记日志，进程继续跑——节点挂了控制面会当成失联，比"活着但报错"更难排查。
     * 库不可用时只落本地清单、不领任务：此时读 b_frame_node 必然抛异常，若放任它冒到
     * ApplicationReadyEvent，整个进程会退出，连 H5 都不再可访问，也就失去了
     * "控制面下发修正配置"的唯一通道。</p>
     */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        properties.validateRequired();
        identityHolder.validate();
        boolean dbOk = registerNode();
        if (dbOk) {
            // 注册成功才能读到本节点行：先把库里的指标三列带进内存，心跳节拍真源就在这里。
            // 返回 false 只可能是读行瞬间库又不可用——提示后照常走节拍检查，interval 未同步会落入暂停分支
            if (!synchronizer.applyStartupNodeSettings()) {
                log.warn("启动读节点行失败：metric 三列未同步，心跳节拍待库恢复后随拍同步");
            }
        }
        boolean kafkaOk = probeKafka();
        log.info("启动自检 nodeCode={} hostIp={}:{} / db={} / kafka={}",
                heartbeatService.nodeCode(), identityHolder.hostIp(), identityHolder.hostPort(),
                dbOk ? "ok" : "fail", kafkaOk ? "ok" : "fail");
        if (!dbOk) {
            // 文案固定为"节点注册失败"：此分支是 register 返回 null（建档没成），不是心跳写库失败
            log.error("节点注册失败：任务参数只能从库取，库不可用时不会领取任何任务");
            started = true;
            lastBeatAt = System.currentTimeMillis();
            return;
        }
        Integer intervalSeconds = nodeRuntime.metricIntervalSeconds();
        if (intervalSeconds == null || intervalSeconds <= 0) {
            // metric_interval 缺失不终止启动：心跳是失联信号本身，没有节拍源就暂停心跳业务而不是编一个默认值；
            // 节点照常运行，控制面补值后 syncFromDb 会把合法值带进内存，下一拍自动恢复，无需重启
            heartbeatPaused = true;
            log.error("心跳业务未执行：b_frame_node.metric_interval 未配置或非法（{}），节点照常运行但不心跳；控制面补值后自动恢复",
                    intervalSeconds);
        } else {
            boolean beat = heartbeatService.beat();
            nodeRuntime.setLastBeatOk(beat);
            log.info("心跳间隔生效 {}s（来源：metric_interval 库值/H7 下发）", intervalSeconds);
        }
        synchronizer.applyStartupTopics();
        started = true;
        lastBeatAt = System.currentTimeMillis();
    }

    /** 启动注册：把自身信息写进 b_frame_node 只此一次；首拍心跳延后到节拍真源检查之后 */
    private boolean registerNode() {
        boolean registered = heartbeatService.register() != null;
        nodeRuntime.setLastBeatOk(registered);
        return registered;
    }

    /**
     * 探一次 Kafka 连通性，只用于启动日志的口径统一，不阻断启动。
     */
    private boolean probeKafka() {
        String bootstrapServers = subscriptions.bootstrapServers();
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            log.warn("未配置 Kafka 地址，启动自检跳过 Kafka 探测");
            return false;
        }
        int timeoutMs = properties.getKafka().getAdminTimeoutMs();
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.describeCluster().clusterId().get(timeoutMs, TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            log.warn("Kafka 探测失败 bootstrapServers={}：{}", bootstrapServers, e.getMessage());
            return false;
        }
    }

    /**
     * 心跳时钟：调度固定按 {@code frame.node.heartbeat-tick-millis} 醒来，
     * 这里按心跳间隔决定这一拍要不要真正采一次。间隔真源是 {@code b_frame_node.metric_interval}
     * （库值随拍同步，H7 可即时覆盖，控制面随后改库以库为准）；
     * 尚未同步到合法值时暂停心跳业务（不退出、不造默认值），补值后随库同步自动恢复。
     */
    @Scheduled(fixedDelayString = "${frame.node.heartbeat-tick-millis}")
    public void tick() {
        if (!started) {
            return;
        }
        Integer intervalSeconds = nodeRuntime.metricIntervalSeconds();
        if (intervalSeconds == null || intervalSeconds <= 0) {
            // 暂停日志只在状态切换时打一条：tick 每 2 秒醒一次，无条件打会刷屏
            if (!heartbeatPaused) {
                heartbeatPaused = true;
                log.warn("心跳业务暂停：metric_interval 未同步到合法值，节点照常运行但不心跳；控制面补值后自动恢复");
            }
            synchronizer.syncFromDb();
            return;
        }
        if (heartbeatPaused) {
            heartbeatPaused = false;
            log.info("心跳业务恢复：metric_interval 已生效 {}s", intervalSeconds);
        }
        long intervalMillis = Math.max(1, intervalSeconds) * 1000L;
        long now = System.currentTimeMillis();
        if (now - lastBeatAt < intervalMillis) {
            synchronizer.syncFromDb();
            return;
        }
        lastBeatAt = now;
        // 每拍心跳输出生效间隔与来源：验证控制面配置是否真正生效，grep 本文案即得，无需长时间行为观察
        log.info("心跳间隔生效 {}s（来源：metric_interval 库值/H7 下发）", intervalSeconds);
        boolean ok = heartbeatService.beat();
        nodeRuntime.setLastBeatOk(ok);
        if (nodeRuntime.takeOverloadRecoverPending()) {
            synchronizer.resumeAfterOverload();
        }
        synchronizer.syncFromDb();
    }
}
