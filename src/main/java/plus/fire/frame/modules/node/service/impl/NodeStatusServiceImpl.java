package plus.fire.frame.modules.node.service.impl;

import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.ConsumerControl;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.node.service.NodeStatusService;
import plus.fire.frame.modules.node.service.ResourceProbe;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

/**
 * 存活与状态快照：节点「现在能不能干活」的全部对外口径。
 *
 * <p>每次生成都现场采一次样：心跳是周期性的，而调用方点「刷新」时期望的是此刻的
 * CPU、磁盘与在途任务数，不是上一拍的快照。采样本身只读系统文件，代价很小。</p>
 *
 * <p>数据来源收敛在两个接口上：节点自身的状态从 {@link NodeRuntime} 与
 * {@link SubscriptionManager} 读，消费侧的数字从 {@link ConsumerControl} 读。
 * 这里不认识 Kafka，换传输层不需要改状态快照。</p>
 */
@Component
public class NodeStatusServiceImpl implements NodeStatusService {

    private final NodeRuntime nodeRuntime;
    private final NodeIdentityHolder identityHolder;
    private final SubscriptionManager subscriptions;
    private final ConsumerControl consumerControl;
    private final ResourceProbe resourceProbe;
    private final FrameProperties properties;

    public NodeStatusServiceImpl(NodeRuntime nodeRuntime,
                                 NodeIdentityHolder identityHolder,
                                 SubscriptionManager subscriptions,
                                 ConsumerControl consumerControl,
                                 ResourceProbe resourceProbe,
                                 FrameProperties properties) {
        this.nodeRuntime = nodeRuntime;
        this.identityHolder = identityHolder;
        this.subscriptions = subscriptions;
        this.consumerControl = consumerControl;
        this.resourceProbe = resourceProbe;
        this.properties = properties;
    }

    /** 生成一次状态快照 */
    public Snapshot snapshot() {
        ResourceProbe.Sample sample = resourceProbe.sample();
        return new Snapshot(
                identityHolder.nodeCode(),
                identityHolder.nodeName(),
                properties.getVersion(),
                identityHolder.hostIp(),
                identityHolder.hostPort(),
                nodeRuntime.runningTasks(),
                nodeRuntime.effectiveConcurrency(),
                nodeRuntime.quota(),
                nodeRuntime.fuseAction(),
                nodeRuntime.locallyFused(),
                nodeRuntime.isDiskExhausted(),
                sample.diskFreePercent,
                subscriptions.topics(),
                consumerControl.isActive(),
                consumerControl.consumedTotal(),
                consumerControl.failedTotal(),
                nodeRuntime.reportFailureCount(),
                consumerControl.lastPollAt(),
                nodeRuntime.lastBeatOk(),
                !identityHolder.controlSecretMissing(),
                sample.cpuCores,
                sample.memTotalMb,
                Math.max(0L, (System.currentTimeMillis() - nodeRuntime.startedAt()) / 1000),
                nodeRuntime.cacheHitRatio(),
                nodeRuntime.cacheMissCount(),
                nodeRuntime.lockTimeoutCount());
    }
}
