package plus.fire.frame.modules.node.service.impl;
import plus.fire.frame.support.TestSubscriptions;

import org.junit.jupiter.api.Test;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.TestFrameProperties;
import plus.fire.frame.modules.image.storage.LocalImageStore;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.ResourceProbe;
import plus.fire.frame.modules.node.service.SelfProtection;

/**
 * 本地自保：CPU/内存连续超阈值才熔断，两个指标都回落到恢复线才解除，磁盘水位单独算。
 */
class SelfProtectionTest {

    private final FrameProperties properties = TestFrameProperties.create();
    private final NodeRuntime runtime = new NodeRuntime(properties, TestSubscriptions.create(properties));
    private final LocalImageStore imageStore = new LocalImageStore(java.nio.file.Path.of(System.getProperty("java.io.tmpdir"), "frame-probe-test"));
    private final SelfProtection protection = new SelfProtectionImpl(properties, runtime);

    /**
     * 阈值不再来自 frame.self-protection.*，改为心跳时按节点绑定策略
     * b_node_guard_policy 覆盖；用例里先显式给一套策略，等价于线上绑定了策略的节点。
     * cpuFuse 90 / cpuRecover 60 / memFuse 90 / memRecover 60 / 连续 3 次。
     */
    private SelfProtection protection() {
        protection.applyPolicyThresholds(90, 60, 90, 60, 3);
        return protection;
    }

    private ResourceProbe.Sample sample(double cpu, double mem, double diskFreePercent) {
        ResourceProbe.Sample sample = new ResourceProbe.Sample();
        sample.cpuCores = 8;
        sample.cpuUsage = BigDecimal.valueOf(cpu);
        sample.memUsage = BigDecimal.valueOf(mem);
        sample.memTotalMb = 32768L;
        sample.diskUsage = BigDecimal.valueOf(100 - diskFreePercent);
        sample.diskFreeGb = BigDecimal.valueOf(120);
        sample.diskFreePercent = diskFreePercent;
        return sample;
    }

    @Test
    void 未达连续次数时不熔断() {
        protection();
        protection.evaluate(sample(95.0, 95.0, 50.0), 15);
        protection.evaluate(sample(95.0, 95.0, 50.0), 15);

        assertThat(protection.throttled()).isFalse();
        assertThat(runtime.fuseAction()).isZero();
    }

    @Test
    void CPU连续超标达到阈值后熔断并降低并发() {
        protection();
        for (int i = 0; i < 3; i++) {
            protection.evaluate(sample(90.0, 10.0, 50.0), 15);
        }

        assertThat(protection.throttled()).isTrue();
        assertThat(runtime.fuseAction()).isEqualTo(1);
        assertThat(runtime.quota()).isGreaterThan(0);
        assertThat(runtime.canClaim()).isFalse();
    }

    @Test
    void 单个指标回落不足以解除熔断() {
        protection();
        for (int i = 0; i < 3; i++) {
            protection.evaluate(sample(90.0, 90.0, 50.0), 15);
        }
        assertThat(protection.throttled()).isTrue();

        protection.evaluate(sample(20.0, 95.0, 50.0), 15);

        assertThat(protection.throttled()).isTrue();
    }

    @Test
    void 两个指标都回落后解除熔断并恢复并发() {
        protection();
        for (int i = 0; i < 3; i++) {
            protection.evaluate(sample(90.0, 90.0, 50.0), 15);
        }
        protection.evaluate(sample(10.0, 20.0, 50.0), 15);

        assertThat(protection.throttled()).isFalse();
        assertThat(runtime.fuseAction()).isZero();
        assertThat(runtime.quota()).isEqualTo(-1);
        assertThat(runtime.canClaim()).isTrue();
    }

    @Test
    void 磁盘可用率低于告警水位时停止领新任务() {
        protection();
        protection.evaluate(sample(5.0, 10.0, 8.0), 15);

        assertThat(runtime.isDiskExhausted()).isTrue();
        assertThat(runtime.canClaim()).isFalse();

        protection.evaluate(sample(5.0, 10.0, 40.0), 15);
        assertThat(runtime.isDiskExhausted()).isFalse();
    }

    @Test
    void 连续失败达到任务阈值后进入本地熔断() {
        protection();
        for (int i = 0; i < 4; i++) {
            protection.onTaskFailed(5, 5);
        }
        assertThat(protection.consecutiveFails()).isEqualTo(4);
        assertThat(runtime.locallyFused()).isFalse();

        protection.onTaskFailed(5, 5);

        assertThat(runtime.locallyFused()).isTrue();
        assertThat(protection.consecutiveFails()).isZero();
    }

    @Test
    void 一次成功就清零连续失败计数() {
        protection();
        protection.onTaskFailed(5, 5);
        protection.onTaskFailed(5, 5);
        protection.onTaskSucceeded();

        assertThat(protection.consecutiveFails()).isZero();
    }

    @Test
    void 控制面下发的阈值覆盖默认值() {
        protection();
        protection.applyThresholds(60, 80, 60, 70, 90, 75, 10);

        for (int i = 0; i < 9; i++) {
            protection.evaluate(sample(85.0, 10.0, 50.0), 15);
        }
        assertThat(protection.throttled()).isFalse();

        protection.evaluate(sample(85.0, 10.0, 50.0), 15);
        assertThat(protection.throttled()).isTrue();
    }

    @Test
    void 资源探针能读到本机CPU核数与磁盘可用率() {
        ResourceProbe probe = new ResourceProbeImpl(imageStore.rootPath());
        ResourceProbe.Sample sample = probe.sample();

        assertThat(sample.cpuCores).isPositive();
        assertThat(sample.memTotalMb).isPositive();
        assertThat(sample.diskFreePercent).isBetween(0.0, 100.0);
    }
}
