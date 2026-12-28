package plus.fire.frame.modules.node.service.impl;
import plus.fire.frame.support.TestSubscriptions;

import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.capture.service.TaskOutcome;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.TestFrameProperties;

import static org.assertj.core.api.Assertions.assertThat;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.SelfProtection;

/**
 * 任务结果记账：失败累计到阈值才熔断，成功清零，非失败状态不熔断。
 */
class SelfProtectionTaskOutcomeTest {

    private final FrameProperties properties = TestFrameProperties.create();
    private final NodeRuntime runtime = new NodeRuntime(properties, TestSubscriptions.create(properties));
    private final SelfProtection protection = new SelfProtectionImpl(properties, runtime);

    @Test
    void 连续三次失败按任务阈值本地熔断() {
        protection.onTaskFinished(FrameConstants.TASK_STATUS_FAILED, 3, 5);
        protection.onTaskFinished(FrameConstants.TASK_STATUS_FAILED, 3, 5);
        assertThat(runtime.locallyFused()).isFalse();

        protection.onTaskFinished(FrameConstants.TASK_STATUS_FAILED, 3, 5);

        assertThat(runtime.locallyFused()).isTrue();
        assertThat(runtime.canClaim()).isFalse();
    }

    @Test
    void 成功后连续失败计数清零() {
        protection.onTaskFinished(FrameConstants.TASK_STATUS_FAILED, 3, 5);
        protection.onTaskFinished(FrameConstants.TASK_STATUS_FAILED, 3, 5);
        protection.onTaskFinished(FrameConstants.TASK_STATUS_DONE, 3, 5);

        assertThat(protection.consecutiveFails()).isZero();
        protection.onTaskFinished(FrameConstants.TASK_STATUS_FAILED, 3, 5);
        assertThat(runtime.locallyFused()).isFalse();
    }

    @Test
    void 跳过与重复投递不触发熔断() {
        protection.onTaskFinished(FrameConstants.TASK_STATUS_SKIPPED, 1, 5);
        protection.onTaskFinished(FrameConstants.TASK_STATUS_DONE, 1, 5);

        assertThat(runtime.locallyFused()).isFalse();
    }
}
