package plus.fire.frame.modules.longconn.domain.sampling;

import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 采样规则与采样计划的领域行为回归测试。
 *
 * <p>覆盖：首次触发按采集端启动基准对齐、过期触发时间推进、任务独立帧号计数、
 * 同设备多规则按最密集规则合并成一次取图、计划增删与连接代次/连接互斥。
 * 不启动 Spring 容器，领域对象直接 new。</p>
 */
class SamplingRuleTest {

    /**
     * 【方法职责】验证首次触发点取“启动基准 + k×间隔”的最近一个未来时刻，而不是到达时刻 + 间隔。
     *
     * <p>【前置条件】无；用例内构造时间与规则。</p>
     * <p>【后置条件】只做断言，无持久化或状态副作用。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】只验证单条规则的首次触发计算。</p>
     */
    @Test
    void firstTriggerAlignsToStartupBaseNotArrivalTime() {
        LocalDateTime now = LocalDateTime.now();
        long base = now.minusSeconds(3).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        SamplingRule rule = new SamplingRule(task("L-1"), null, List.of(), 5, 3, base);
        // 启动基准过去 3 秒、间隔 5 秒：首个触发点是基准 + 5 秒，而不是到达时刻 + 5 秒
        assertThat(rule.getNextTriggerAt()).isEqualTo(toLocal(base + 5000));
        assertThat(rule.getNextTriggerAt()).isAfter(now);
    }

    /**
     * 【方法职责】验证不同间隔的规则基于同一个启动基准对齐，10 秒规则的触发点落在 5 秒节拍上。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只做断言。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】只验证触发点对齐，不验证实际合并执行。</p>
     */
    @Test
    void twoRulesWithDifferentIntervalsShareTheSameBaseBeat() {
        LocalDateTime now = LocalDateTime.now();
        long base = now.minusSeconds(1).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        SamplingRule five = new SamplingRule(task("L-5"), null, List.of(), 5, 3, base);
        SamplingRule ten = new SamplingRule(task("L-10"), null, List.of(), 10, 3, base);
        LocalDateTime t5 = five.getNextTriggerAt();
        LocalDateTime t10 = ten.getNextTriggerAt();
        // 10 秒规则的触发点必须落在 5 秒节拍上（(t10 - base) 是 10 的整数倍），
        // 这样 10 秒到期时 5 秒规则（已推进到同一时刻）才会被合并进同一次取图
        assertThat(Duration.between(toLocal(base), t5).toMillis() % 5000).isZero();
        assertThat(Duration.between(toLocal(base), t10).toMillis() % 10000).isZero();
    }

    /**
     * 【方法职责】验证过期规则推进后触发时间严格落在当前时间之后，且距当前不足一个间隔。
     *
     * <p>【前置条件】规则已构造且构造后时间已过。</p>
     * <p>【后置条件】只修改测试对象的 nextTriggerAt。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证 advancePast 的时间推进语义。</p>
     */
    @Test
    void advancePastMovesStrictlyIntoFuture() {
        LocalDateTime now = LocalDateTime.now();
        long base = now.minusSeconds(12).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        SamplingRule rule = new SamplingRule(task("L-2"), null, List.of(), 5, 3, base);
        rule.advancePast(now);
        assertThat(rule.getNextTriggerAt()).isAfter(now);
        assertThat(Duration.between(now, rule.getNextTriggerAt()).toMillis()).isLessThan(5000);
    }

    /**
     * 【方法职责】验证帧号从 0 开始且每调用一次 incrementFrameNo 加 1。
     *
     * <p>【前置条件】新构造规则。</p>
     * <p>【后置条件】只修改测试对象的帧号。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证帧号计数，不涉及写库。</p>
     */
    @Test
    void frameNoStartedAtZeroAndIncrementsPerSuccess() {
        SamplingRule rule = new SamplingRule(task("L-3"), null, List.of(), 5, 3, System.currentTimeMillis());
        assertThat(rule.getFrameNo()).isZero();
        assertThat(rule.incrementFrameNo()).isEqualTo(1);
        assertThat(rule.incrementFrameNo()).isEqualTo(2);
    }

    /**
     * 【方法职责】验证规则停用后不再参与调度。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】测试对象状态变为停用。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证 isActive 判定。</p>
     */
    @Test
    void deactivateStopsRuleFromDispatch() {
        SamplingRule rule = new SamplingRule(task("L-4"), null, List.of(), 5, 3, System.currentTimeMillis());
        rule.deactivate();
        assertThat(rule.isActive()).isFalse();
    }

    /**
     * 【方法职责】验证同一设备多条规则按间隔排序、最密集规则决定合并执行的图片参数。
     *
     * <p>【前置条件】两条规则登记进同一计划。</p>
     * <p>【后置条件】只产生内存中的执行快照。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】只验证计划排序与执行快照生成，不触发真实取图。</p>
     */
    @Test
    void planMergesDueRulesIntoOneExecutionWithDensestFirst() {
        LocalDateTime now = LocalDateTime.now();
        long base = now.minusSeconds(12).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        SamplingRule ten = new SamplingRule(task("R-10"), null, List.of(), 10, 3, base);
        SamplingRule five = new SamplingRule(task("R-5"), null, List.of(), 5, 3, base);
        DeviceSamplingPlan plan = new DeviceSamplingPlan("DEV-1");
        plan.putRule(ten);
        plan.putRule(five);
        assertThat(plan.activeRules()).extracting(SamplingRule::getRuleId)
                .containsExactly("R-5", "R-10");
        assertThat(plan.densestActive().getRuleId()).isEqualTo("R-5");
        FrameExecution execution = FrameExecution.create(plan, plan.activeRules(), now);
        assertThat(execution.getRules()).extracting(FrameExecution.RuleSnapshot::ruleId)
                .containsExactly("R-5", "R-10");
        assertThat(execution.primaryFrameProfile()).isEqualTo(five.getFrameProfile());
    }

    /**
     * 【方法职责】验证移除最后一条规则后计划为空且无生效规则。
     *
     * <p>【前置条件】计划中仅一条规则。</p>
     * <p>【后置条件】计划规则集合为空。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证计划集合语义，不涉及实例关闭。</p>
     */
    @Test
    void removingLastRuleLeavesPlanEmpty() {
        DeviceSamplingPlan plan = new DeviceSamplingPlan("DEV-2");
        SamplingRule rule = new SamplingRule(task("R-1"), null, List.of(), 5, 3, System.currentTimeMillis());
        plan.putRule(rule);
        assertThat(plan.removeRule("R-1")).isSameAs(rule);
        assertThat(plan.isEmpty()).isTrue();
        assertThat(plan.hasActiveRules()).isFalse();
    }

    /**
     * 【方法职责】验证每次重连尝试都会推进连接代次，用于丢弃迟到的旧连接事件。
     *
     * <p>【前置条件】新建设备运行实例。</p>
     * <p>【后置条件】连接代次递增。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证代次生成。</p>
     */
    @Test
    void connectionGenerationIncrementsPerReconnectAttempt() {
        DeviceRuntime runtime = new DeviceRuntime("DEV-1");
        assertThat(runtime.nextConnectionGeneration()).isEqualTo(1);
        assertThat(runtime.nextConnectionGeneration()).isEqualTo(2);
    }

    /**
     * 【方法职责】验证连接锁同一时刻只能被一个调用持有，释放后可再次占用。
     *
     * <p>【前置条件】新建设备运行实例。</p>
     * <p>【后置条件】锁最终被释放。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存锁状态变化。</p>
     * <p>【能力边界】只验证互斥语义，不验证真实连接。</p>
     */
    @Test
    void connectLockIsExclusive() {
        DeviceRuntime runtime = new DeviceRuntime("DEV-2");
        assertThat(runtime.tryLockConnect()).isTrue();
        assertThat(runtime.tryLockConnect()).isFalse();
        runtime.unlockConnect();
        assertThat(runtime.tryLockConnect()).isTrue();
        runtime.unlockConnect();
    }

    /**
     * 【方法职责】构造测试用任务对象，只填任务号与设备编码。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】返回新的未持久化任务对象。</p>
     * <p>【异常语义】无。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】测试辅助方法，不参与生产逻辑。</p>
     *
     * @param taskNo 任务号，必填
     * @return 仅设置任务号与设备编码的任务对象
     */
    private static FrameTask task(String taskNo) {
        FrameTask task = new FrameTask();
        task.setTaskNo(taskNo);
        task.setDeviceCode("DEV-1");
        return task;
    }

    /**
     * 【方法职责】把毫秒时间戳按 JVM 默认时区转换为本地时间，供触发点断言使用。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】返回转换后的本地时间。</p>
     * <p>【异常语义】无。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】测试辅助方法，不做时区调整。</p>
     *
     * @param millis 自 Unix 纪元起的毫秒时间戳
     * @return 对应本地时间
     */
    private static LocalDateTime toLocal(long millis) {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneId.systemDefault());
    }
}
