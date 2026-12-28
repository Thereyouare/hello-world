package plus.fire.frame.modules.ai.service.impl;

import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.ai.entity.AiConfig;
import plus.fire.frame.modules.ai.model.AlgoCallPlan;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.ai.service.AlgoCallPlanner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 算法调用取数口径：{@code b_ai_config} 优先、任务快照兜底；两者都缺即不可用，重试缺省 0。
 *
 * <p>这些用例直接钉住「表优先」这一条：没有它们，把回退顺序写反也能编译通过，线上表现为
 * 「配置改了但地址还是老的」这种最难查的偏差。</p>
 */
class AlgoCallPlannerTest {

    private final AlgoCallPlanner planner = new AlgoCallPlannerImpl();

    @Test
    void tableAddressAndNumbersOutrankSnapshot() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, 1),
                config("1", "https://config.example.com/algo/recognize", 30, 2));

        assertThat(plan.usable()).isTrue();
        assertThat(plan.targetUrl()).isEqualTo("https://config.example.com/algo/recognize");
        assertThat(plan.timeoutSeconds()).isEqualTo(30);
        assertThat(plan.retryTimes()).isEqualTo(2);
        assertThat(plan.source()).isEqualTo(AlgoCallPlan.Source.ALGO_CONFIG);
    }

    @Test
    void fallsBackToSnapshotTimeoutWhenTableOmitsIt() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, null),
                config("1", "https://config.example.com/algo/recognize", null, null));

        assertThat(plan.targetUrl()).isEqualTo("https://config.example.com/algo/recognize");
        assertThat(plan.timeoutSeconds()).isEqualTo(15);
        assertThat(plan.retryTimes()).isZero();
    }

    @Test
    void fallsBackToSnapshotRetryWhenTableOmitsIt() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, 3),
                config("1", "https://config.example.com/algo/recognize", 30, null));

        assertThat(plan.retryTimes()).isEqualTo(3);
        assertThat(plan.source()).isEqualTo(AlgoCallPlan.Source.ALGO_CONFIG);
    }

    @Test
    void fallsBackToSnapshotWhenConfigMissing() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, 2), null);

        assertThat(plan.usable()).isTrue();
        assertThat(plan.targetUrl()).isEqualTo("https://snapshot.example.com/v1/recognize");
        assertThat(plan.timeoutSeconds()).isEqualTo(15);
        assertThat(plan.retryTimes()).isEqualTo(2);
        assertThat(plan.source()).isEqualTo(AlgoCallPlan.Source.TASK_SNAPSHOT);
    }

    @Test
    void fallsBackToSnapshotWhenConfigDisabled() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, null),
                config("2", "https://config.example.com/algo/recognize", 30, 2));

        assertThat(plan.targetUrl()).isEqualTo("https://snapshot.example.com/v1/recognize");
        assertThat(plan.timeoutSeconds()).isEqualTo(15);
        assertThat(plan.retryTimes()).isZero();
        assertThat(plan.source()).isEqualTo(AlgoCallPlan.Source.TASK_SNAPSHOT);
    }

    @Test
    void fallsBackToSnapshotWhenConfigStillDraft() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, null),
                config("0", "https://config.example.com/algo/recognize", 30, 2));

        assertThat(plan.source()).isEqualTo(AlgoCallPlan.Source.TASK_SNAPSHOT);
        assertThat(plan.targetUrl()).isEqualTo("https://snapshot.example.com/v1/recognize");
    }

    @Test
    void fallsBackToSnapshotWhenConfigUrlIsRelative() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, null),
                config("1", "/algo/recognize", 30, 2));

        assertThat(plan.source()).isEqualTo(AlgoCallPlan.Source.TASK_SNAPSHOT);
        assertThat(plan.targetUrl()).isEqualTo("https://snapshot.example.com/v1/recognize");
        assertThat(plan.timeoutSeconds()).isEqualTo(15);
    }

    @Test
    void failsWhenNeitherAddressIsUsable() {
        AiConfig config = config("2", "", 30, 2);
        AlgoCallPlan plan = planner.plan(spec(null, 15, null), config);

        assertThat(plan.usable()).isFalse();
        assertThat(plan.targetUrl()).isNull();
        assertThat(plan.failReason()).contains("算法地址缺失").contains("配置状态=2");
    }

    @Test
    void failsWhenTimeoutMissingEverywhere() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", null, null),
                config("1", "https://config.example.com/algo/recognize", null, null));

        assertThat(plan.usable()).isFalse();
        assertThat(plan.failReason()).contains("算法超时缺失").contains("配置状态=1");
    }

    @Test
    void retryDefaultsToZeroWhenBothAbsent() {
        AlgoCallPlan plan = planner.plan(
                spec("https://snapshot.example.com/v1/recognize", 15, null),
                config("1", "https://config.example.com/algo/recognize", 30, null));

        assertThat(plan.usable()).isTrue();
        assertThat(plan.retryTimes()).isZero();
    }

    private static AlgorithmSpec spec(String apiUrl, Integer timeout, Integer retryTimes) {
        AlgorithmSpec spec = new AlgorithmSpec();
        spec.setName("烟火了望");
        spec.setApiUrl(apiUrl);
        spec.setTimeout(timeout);
        spec.setRetryTimes(retryTimes);
        return spec;
    }

    private static AiConfig config(String status, String apiUrl, Integer timeout, Integer retryTimes) {
        AiConfig config = new AiConfig();
        config.setStatus(status);
        config.setApiUrl(apiUrl);
        config.setTimeout(timeout);
        config.setRetryTimes(retryTimes);
        return config;
    }
}
