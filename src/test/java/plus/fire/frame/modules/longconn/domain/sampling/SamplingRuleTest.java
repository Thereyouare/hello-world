package plus.fire.frame.modules.longconn.domain.sampling;

import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 采样规则、采样计划与抽帧请求的领域行为回归测试。
 *
 * <p>覆盖：批次模型下的节拍判定（未调度立即出拍、调度后按各自间隔推进）、
 * 生效时段开闭门控、帧号入口预留不回收、规则停用与热更、计划的规则集合
 * 管理与设备统一图片参数约束、请求快照的封口刷新语义。
 * 不启动 Spring 容器，领域对象直接 new。</p>
 */
class SamplingRuleTest {

    /**
     * 【方法职责】验证规则构造入口的参数收口：缺任务快照、间隔或重建间隔非正、时间窗缺失一律拒绝。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只做断言。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】只验证构造校验，不涉及调度。</p>
     */
    @Test
    void constructorRejectsMissingTaskNonPositiveIntervalAndNullWindow() {
        assertThatThrownBy(() -> new SamplingRule(null, null, List.of(), 5, 3, ExecutionWindow.allDay()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SamplingRule(task("R-0"), null, List.of(), 0, 3, ExecutionWindow.allDay()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SamplingRule(task("R-0"), null, List.of(), 5, 0, ExecutionWindow.allDay()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SamplingRule(task("R-0"), null, List.of(), 5, 3, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 【方法职责】验证规则标识与任务号同源、策略标识仅在任务携带时存在。
     *
     * <p>【前置条件】构造带/不带策略标识的任务各一条。</p>
     * <p>【后置条件】只做断言。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】只验证标识派生。</p>
     */
    @Test
    void ruleIdTracksTaskNoAndStrategyIdFollowsTaskSnapshot() {
        SamplingRule rule = new SamplingRule(task("R-1"), null, List.of(), 5, 3, ExecutionWindow.allDay());
        assertThat(rule.getRuleId()).isEqualTo("R-1");
        assertThat(rule.getTaskNo()).isEqualTo("R-1");
        assertThat(rule.getStrategyId()).isNull();
        assertThat(rule.isActive()).isTrue();

        FrameTask withStrategy = task("R-2");
        withStrategy.setStrategyId(42L);
        SamplingRule strategyRule = new SamplingRule(withStrategy, null, List.of(), 5, 3, ExecutionWindow.allDay());
        assertThat(strategyRule.getStrategyId()).isEqualTo("42");
    }

    /**
     * 【方法职责】验证首次判定未调度即立即出拍，调度后下一节拍为“出拍时刻 + 各自间隔”。
     *
     * <p>【前置条件】两条不同间隔的规则基于同一调度时刻出拍。</p>
     * <p>【后置条件】只修改测试对象的调度状态。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证规则级节拍，不验证调度器合并。</p>
     */
    @Test
    void firstBeatExecutesImmediatelyThenAdvancesByOwnInterval() {
        ZonedDateTime now = at(8, 0, 0);
        SamplingRule five = rule("R-5", 5);
        SamplingRule ten = rule("R-10", 10);

        // 未调度过：时段开着就立即出拍，不以启动时刻为基准补历史节拍
        assertThat(five.canExecute(now)).isTrue();

        five.markScheduled(now.toInstant());
        ten.markScheduled(now.toInstant());
        // 出拍时刻本身不再出拍；各自按自己的间隔推进
        assertThat(five.canExecute(now)).isFalse();
        assertThat(five.canExecute(now.plusSeconds(5))).isTrue();
        assertThat(five.canExecute(now.plusSeconds(4))).isFalse();
        assertThat(ten.canExecute(now.plusSeconds(5))).isFalse();
        assertThat(ten.canExecute(now.plusSeconds(10))).isTrue();
    }

    /**
     * 【方法职责】验证生效时段关闭时规则不出拍：即使节拍已到也不执行。
     *
     * <p>【前置条件】规则生效时段为 08:00-09:00。</p>
     * <p>【后置条件】只修改测试对象的调度状态。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证时段门控，不验证时段结束后的重新起步节奏。</p>
     */
    @Test
    void windowClosedBlocksBeatEvenWhenDue() {
        SamplingRule rule = new SamplingRule(task("R-W"), null, List.of(), 5, 3,
                ExecutionWindow.parse("08:00-09:00"));
        // 时段外（10:00）：即使从未调度过也不出拍
        assertThat(rule.canExecute(at(10, 0, 0))).isFalse();
        // 时段内（08:30）：未调度过立即出拍
        assertThat(rule.canExecute(at(8, 30, 0))).isTrue();
        // 节拍已到且时段开启（08:35）：正常出拍
        rule.markScheduled(at(8, 30, 0).toInstant());
        assertThat(rule.canExecute(at(8, 35, 0))).isTrue();
        // 节拍早已到期但时段已关闭（09:30）：不出拍
        assertThat(rule.canExecute(at(9, 30, 0))).isFalse();
    }

    /**
     * 【方法职责】验证帧号从 1 起递增，停用后已预留的帧号不回收、计数不重置。
     *
     * <p>【前置条件】新构造规则。</p>
     * <p>【后置条件】只修改测试对象的帧号与状态。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证帧号预留，不涉及写库。</p>
     */
    @Test
    void reserveFrameNoStartsAtOneAndNeverRecycles() {
        SamplingRule rule = rule("R-3", 5);
        assertThat(rule.reserveFrameNo()).isEqualTo(1);
        assertThat(rule.reserveFrameNo()).isEqualTo(2);
        // 停用后帧号继续递增：跳拍轮次在帧号序列上留空洞，便于排查失败轮次
        rule.deactivate();
        assertThat(rule.reserveFrameNo()).isEqualTo(3);
    }

    /**
     * 【方法职责】验证规则停用后不再参与调度，状态进入 DISABLED。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】测试对象状态变为停用。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证 isActive 判定。</p>
     */
    @Test
    void deactivateStopsRuleFromDispatch() {
        SamplingRule rule = rule("R-4", 5);
        assertThat(rule.canExecute(at(8, 0, 0))).isTrue();
        rule.deactivate();
        assertThat(rule.isActive()).isFalse();
        assertThat(rule.getStatus()).isEqualTo(RuleStatus.DISABLED);
        assertThat(rule.canExecute(at(8, 0, 0))).isFalse();
    }

    /**
     * 【方法职责】验证热更间隔从生效时刻起按新间隔重排节拍，非正间隔直接拒绝。
     *
     * <p>【前置条件】规则已按 5 秒间隔调度过。</p>
     * <p>【后置条件】只修改测试对象的间隔与下一节拍。</p>
     * <p>【异常语义】非法间隔抛出 AssertionError 或 IllegalArgumentException。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证间隔热更，不验证配置版本推进（由计划负责）。</p>
     */
    @Test
    void updateIntervalReschedulesFromEffectiveAt() {
        SamplingRule rule = rule("R-H1", 5);
        ZonedDateTime t0 = at(8, 0, 0);
        rule.markScheduled(t0.toInstant());
        Instant effectiveAt = t0.plusSeconds(1).toInstant();
        rule.updateInterval(10, effectiveAt);
        assertThat(rule.getIntervalSeconds()).isEqualTo(10);
        // 新节拍 = 生效时刻 + 新间隔，而不是旧节拍 + 新间隔
        assertThat(rule.canExecute(t0.plusSeconds(1).plusSeconds(9))).isFalse();
        assertThat(rule.canExecute(t0.plusSeconds(1).plusSeconds(10))).isTrue();

        assertThatThrownBy(() -> rule.updateInterval(0, effectiveAt))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 【方法职责】验证热更生效时段在下一个判定轮即按新窗口执行，空窗口直接拒绝。
     *
     * <p>【前置条件】规则初始为全天窗口。</p>
     * <p>【后置条件】只修改测试对象的窗口。</p>
     * <p>【异常语义】null 窗口抛出 IllegalArgumentException。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证窗口替换。</p>
     */
    @Test
    void updateExecutionWindowReplacesWindowForNextBeat() {
        SamplingRule rule = rule("R-H2", 5);
        assertThat(rule.canExecute(at(10, 0, 0))).isTrue();
        rule.updateExecutionWindow(ExecutionWindow.parse("08:00-09:00"));
        assertThat(rule.getExecutionWindow()).isEqualTo(ExecutionWindow.parse("08:00-09:00"));
        assertThat(rule.canExecute(at(10, 0, 0))).isFalse();
        assertThat(rule.canExecute(at(8, 30, 0))).isTrue();

        assertThatThrownBy(() -> rule.updateExecutionWindow(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 【方法职责】验证计划的规则集合语义：按间隔与规则号排序、最密集规则居首、
     * 设备统一图片参数不一致即拒绝、移除最后一条规则后清空设备口径。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只产生内存中的计划状态变化。</p>
     * <p>【异常语义】图片参数不一致时抛出 IllegalArgumentException。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证计划集合语义，不触发真实取图。</p>
     */
    @Test
    void planOrdersRulesByIntervalAndEnforcesUnifiedProfile() {
        DeviceSamplingPlan plan = new DeviceSamplingPlan("DEV-1");
        SamplingRule ten = rule("R-10", 10);
        ten.deactivate();
        SamplingRule tenAgain = rule("R-10", 10);
        SamplingRule five = rule("R-5", 5);
        plan.putRule(ten);
        plan.putRule(five);
        // 停用规则不参与排序与合并
        plan.putRule(tenAgain);
        assertThat(plan.activeRules()).extracting(SamplingRule::getRuleId)
                .containsExactly("R-5", "R-10");
        assertThat(plan.densestActive().getRuleId()).isEqualTo("R-5");
        // 首条规则登记时确定设备口径；后续规则口径不一致直接拒绝
        assertThat(plan.getDeviceFrameProfile()).isEqualTo(five.getFrameProfile());
        FrameTask wideTask = task("R-640");
        wideTask.setImageWidth(640);
        wideTask.setImageHeight(480);
        assertThatThrownBy(() -> plan.putRule(new SamplingRule(wideTask, null, List.of(), 5, 3, ExecutionWindow.allDay())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("统一图片参数");

        // 移除命中返回规则实例并推进版本；未命中返回 null 且不动版本
        assertThat(plan.removeRule("R-5")).isSameAs(five);
        assertThat(plan.removeRule("R-5")).isNull();
        assertThat(plan.densestActive().getRuleId()).isEqualTo("R-10");
        assertThat(plan.removeRule("R-10")).isSameAs(tenAgain);
        assertThat(plan.isEmpty()).isTrue();
        assertThat(plan.hasActiveRules()).isFalse();
        // 最后一条规则摘除后设备口径一并清空，下一批规则可换一套图片参数
        assertThat(plan.getDeviceFrameProfile()).isNull();
    }

    /**
     * 【方法职责】验证配置版本只在真实规则变更时推进，替换与摘除各计一次、空操作不计。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只产生内存中的版本变化。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证版本推进，不验证在途执行的丢弃判定。</p>
     */
    @Test
    void planVersionAdvancesOnRealChangesOnly() {
        DeviceSamplingPlan plan = new DeviceSamplingPlan("DEV-2");
        assertThat(plan.getConfigVersion()).isZero();
        plan.putRule(rule("R-1", 5));
        assertThat(plan.getConfigVersion()).isEqualTo(1);
        // 同规则号覆盖：返回旧规则并推进版本
        assertThat(plan.putRule(rule("R-1", 5))).isNotNull();
        assertThat(plan.getConfigVersion()).isEqualTo(2);
        assertThat(plan.removeRule("R-1")).isNotNull();
        assertThat(plan.getConfigVersion()).isEqualTo(3);
        // 移除不存在的规则不推进版本，避免空操作制造伪配置变更
        assertThat(plan.removeRule("R-1")).isNull();
        assertThat(plan.getConfigVersion()).isEqualTo(3);
    }

    /**
     * 【方法职责】验证计划停止后写入新规则会恢复为 ACTIVE。
     *
     * <p>【前置条件】计划被标记 STOPPED。</p>
     * <p>【后置条件】计划状态恢复 ACTIVE。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证计划状态恢复。</p>
     */
    @Test
    void planReactivatesAfterStoppedWhenRuleWritten() {
        DeviceSamplingPlan plan = new DeviceSamplingPlan("DEV-3");
        plan.markStopped();
        assertThat(plan.isActive()).isFalse();
        assertThat(plan.getStatus()).isEqualTo(PlanStatus.STOPPED);
        plan.putRule(rule("R-9", 5));
        assertThat(plan.isActive()).isTrue();
    }

    /**
     * 【方法职责】验证重建间隔取生效规则的最小值，空计划按 1 秒兜底。
     *
     * <p>【前置条件】两条不同重建间隔的规则。</p>
     * <p>【后置条件】只做断言。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】只验证内存计算。</p>
     */
    @Test
    void minRebuildIntervalTakesMinimumOfActiveRules() {
        DeviceSamplingPlan plan = new DeviceSamplingPlan("DEV-4");
        assertThat(plan.minRebuildIntervalSeconds()).isEqualTo(1);
        plan.putRule(new SamplingRule(task("R-A"), null, List.of(), 5, 7, ExecutionWindow.allDay()));
        plan.putRule(new SamplingRule(task("R-B"), null, List.of(), 10, 3, ExecutionWindow.allDay()));
        assertThat(plan.minRebuildIntervalSeconds()).isEqualTo(3);
    }

    /**
     * 【方法职责】验证请求入口预留帧号、封口刷新只换处理口径不动轮次身份。
     *
     * <p>【前置条件】规则已构造且存在一条新版本规则实例。</p>
     * <p>【后置条件】只产生内存中的请求快照。</p>
     * <p>【异常语义】规则标识不匹配的刷新抛出 IllegalArgumentException。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证请求快照语义，不涉及批次派发。</p>
     */
    @Test
    void requestReservesFrameNoOnceAndRefreshKeepsRoundIdentity() {
        DeviceSamplingPlan plan = new DeviceSamplingPlan("DEV-5");
        SamplingRule rule = rule("R-Q", 5);
        plan.putRule(rule);

        Instant scheduledAt = at(8, 0, 0).toInstant();
        StrategyExecutionRequest request = StrategyExecutionRequest.of(rule, scheduledAt, plan.getConfigVersion());
        assertThat(request.getFrameNo()).isEqualTo(1);
        assertThat(request.getConfigVersion()).isEqualTo(plan.getConfigVersion());
        assertThat(request.getScheduledAt()).isEqualTo(scheduledAt);
        assertThat(request.getFrameProfile()).isEqualTo(rule.getFrameProfile());

        // 再次生成请求：帧号继续递增，轮次身份只按 ruleId 判等
        StrategyExecutionRequest second = StrategyExecutionRequest.of(rule, scheduledAt, plan.getConfigVersion());
        assertThat(second.getFrameNo()).isEqualTo(2);
        assertThat(request).isEqualTo(second);

        // 封口刷新：任务/信封/算法/图片参数换成最新规则，帧号与提交版本保持不变
        FrameTask latestTask = task("R-Q");
        latestTask.setImageWidth(640);
        latestTask.setImageHeight(480);
        SamplingRule latest = new SamplingRule(latestTask, null, List.of(), 5, 3, ExecutionWindow.allDay());
        StrategyExecutionRequest refreshed = request.refreshFrom(latest);
        assertThat(refreshed.getFrameNo()).isEqualTo(1);
        assertThat(refreshed.getConfigVersion()).isEqualTo(request.getConfigVersion());
        assertThat(refreshed.getScheduledAt()).isEqualTo(scheduledAt);
        assertThat(refreshed.getTask()).isSameAs(latestTask);
        assertThat(refreshed.getFrameProfile().width()).isEqualTo(640);
        assertThat(refreshed).isEqualTo(request);

        assertThatThrownBy(() -> request.refreshFrom(rule("R-OTHER", 5)))
                .isInstanceOf(IllegalArgumentException.class);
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
     * 【方法职责】构造默认参数的采样规则：全天窗口、指定抽帧间隔、重建间隔 3 秒。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】返回新的规则对象。</p>
     * <p>【异常语义】无。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】测试辅助方法，不参与生产逻辑。</p>
     *
     * @param taskNo          任务号，同时作为规则标识
     * @param intervalSeconds 抽帧间隔（秒）
     * @return 新构造的采样规则
     */
    private static SamplingRule rule(String taskNo, int intervalSeconds) {
        return new SamplingRule(task(taskNo), null, List.of(), intervalSeconds, 3, ExecutionWindow.allDay());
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
     * 【方法职责】构造当天指定时分秒的业务时区时刻，供节拍判定使用。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】返回转换后的时刻。</p>
     * <p>【异常语义】无。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】测试辅助方法。</p>
     *
     * @param hour   小时（24 小时制）
     * @param minute 分钟
     * @param second 秒
     * @return 当天该时刻的业务时区时间
     */
    private static ZonedDateTime at(int hour, int minute, int second) {
        return LocalDateTime.of(2026, 12, 29, hour, minute, second).atZone(ZoneId.systemDefault());
    }
}
