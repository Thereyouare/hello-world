package plus.fire.frame.modules.node.domain;
import plus.fire.frame.support.TestSubscriptions;

import org.junit.jupiter.api.Test;
import plus.fire.frame.config.properties.FrameProperties;

import static org.assertj.core.api.Assertions.assertThat;
import plus.fire.frame.modules.node.domain.NodeRuntime;

/**
 * 节点运行态：领新任务的四个开关（停机、控制面熔断、本地熔断、磁盘水位）与并发上限取交集。
 */
class NodeRuntimeTest {

    private final FrameProperties properties = new FrameProperties();
    private final NodeRuntime runtime = new NodeRuntime(properties, TestSubscriptions.create(properties));

    @Test
    void 默认状态下可以领任务() {
        assertThat(runtime.canClaim()).isTrue();
        assertThat(runtime.canConsume()).isTrue();
    }

    @Test
    void 收到暂停领新指令后不再领新任务但仍然消费() {
        runtime.setFuse(1, "控制面：CPU 水位高");

        assertThat(runtime.canClaim()).isFalse();
        assertThat(runtime.canConsume()).isTrue();
    }

    @Test
    void 收到全停指令后既不领新也不消费() {
        runtime.setFuse(3, "控制面：全节点停机");

        assertThat(runtime.canClaim()).isFalse();
        assertThat(runtime.canConsume()).isFalse();
    }

    @Test
    void 本地连续失败熔断到期前不领任务() {
        runtime.fuseLocally(5, "连续 5 次失败");

        assertThat(runtime.locallyFused()).isTrue();
        assertThat(runtime.canClaim()).isFalse();
    }

    @Test
    void 磁盘不足时不领任务() {
        runtime.setDiskExhausted(true, 8.5);

        assertThat(runtime.canClaim()).isFalse();
        assertThat(runtime.isDiskExhausted()).isTrue();
    }

    @Test
    void 停机时既不领新也不消费() {
        runtime.setStopping(true);

        assertThat(runtime.canClaim()).isFalse();
        assertThat(runtime.canConsume()).isFalse();
    }

    @Test
    void 并发上限取本地与控制面配额的小者() {
        FrameProperties custom = new FrameProperties();
        custom.getNode().setMaxConcurrency(48);
        NodeRuntime node = new NodeRuntime(custom, TestSubscriptions.create(custom));

        assertThat(node.effectiveConcurrency()).isEqualTo(48);

        node.setQuota(20);
        assertThat(node.effectiveConcurrency()).isEqualTo(20);

        node.setQuota(-1);
        assertThat(node.effectiveConcurrency()).isEqualTo(48);
    }

    @Test
    void 在途计数随领取与释放增减() {
        int before = runtime.runningTasks();

        runtime.acquire();
        assertThat(runtime.runningTasks()).isEqualTo(before + 1);

        runtime.release();
        assertThat(runtime.runningTasks()).isEqualTo(before);
    }

    @Test
    void 正常时没有停领原因() {
        assertThat(runtime.claimBlockers()).isEmpty();
    }

    @Test
    void 磁盘不足时原因带可用率与阈值() {
        runtime.setDiskWarnPercent(15);
        runtime.setDiskExhausted(true, 8.5);

        assertThat(runtime.claimBlockers())
                .containsExactly("磁盘水位不足（可用 8.50%，阈值 15%）");
    }

    @Test
    void 多个原因同时成立时逐条列出() {
        runtime.setFuse(3, "控制面：全节点停机");
        runtime.fuseLocally(5, "连续 5 次失败");

        assertThat(runtime.claimBlockers())
                .anyMatch(text -> text.contains("控制面 H1 熔断 fuseAction=3"))
                .anyMatch(text -> text.contains("本地连续失败熔断"));
    }

    @Test
    void 未同步到库值时消费线程数用配置值() {
        FrameProperties custom = new FrameProperties();
        custom.getNode().setMaxConcurrency(48);
        NodeRuntime node = new NodeRuntime(custom, TestSubscriptions.create(custom));

        assertThat(node.effectiveConsumerCount()).isEqualTo(48);
    }

    @Test
    void 同步库值后消费线程数与并发上限都跟着库走() {
        FrameProperties custom = new FrameProperties();
        custom.getNode().setMaxConcurrency(48);
        NodeRuntime node = new NodeRuntime(custom, TestSubscriptions.create(custom));

        node.setNodeMaxConcurrency(3);

        assertThat(node.effectiveConsumerCount()).isEqualTo(3);
        assertThat(node.effectiveConcurrency()).isEqualTo(3);

        node.setQuota(2);
        assertThat(node.effectiveConcurrency()).isEqualTo(2);
        assertThat(node.effectiveConsumerCount()).isEqualTo(3);
    }
}
