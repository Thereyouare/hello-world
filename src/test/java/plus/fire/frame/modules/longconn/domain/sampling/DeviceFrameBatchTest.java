package plus.fire.frame.modules.longconn.domain.sampling;

import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 设备级抽帧批次的合并、封口与状态机回归测试。
 *
 * <p>覆盖：批次构造参数收口、同 ruleId 幂等合并、领取与让出（aborted 回退）、
 * 封口复核固化快照、单向状态机与失败终态。不启动 Spring 容器，领域对象直接 new。</p>
 */
class DeviceFrameBatchTest {

    private static final Instant SCHEDULED_AT = Instant.parse("2026-12-29T08:00:00Z");

    /**
     * 【方法职责】验证批次构造入口的参数收口：缺设备、缺设备图片参数、缺调度基准一律拒绝。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只做断言。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】只验证构造校验。</p>
     */
    @Test
    void constructorRejectsMissingDeviceProfileOrSchedule() {
        assertThatThrownBy(() -> new DeviceFrameBatch(null, defaultProfile(), SCHEDULED_AT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DeviceFrameBatch("  ", defaultProfile(), SCHEDULED_AT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DeviceFrameBatch("DEV-1", null, SCHEDULED_AT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DeviceFrameBatch("DEV-1", defaultProfile(), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 【方法职责】验证合并窗口内的请求按 ruleId 幂等去重，封口后再合并一律拒绝。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只产生内存中的批次状态。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证合并语义。</p>
     */
    @Test
    void addRequestDeduplicatesByRuleIdAndRejectsAfterSeal() {
        DeviceFrameBatch batch = newBatch();
        batch.addRequest(request("R-A"));
        // 同 ruleId 跨提交重复：保留第一条，不产生重复轮次
        batch.addRequest(request("R-A"));
        batch.addRequest(request("R-B"));
        assertThat(batch.requestsSnapshot()).extracting(StrategyExecutionRequest::getRuleId)
                .containsExactly("R-A", "R-B");
        assertThat(batch.primaryTask().getTaskNo()).isEqualTo("R-A");

        batch.markCapturing();
        batch.seal(revalidator -> revalidator);
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.IMAGE_READY);
        assertThat(batch.acceptsMerge()).isFalse();
        assertThat(batch.addRequest(request("R-C"))).isFalse();
        assertThat(batch.requestsSnapshot()).extracting(StrategyExecutionRequest::getRuleId)
                .containsExactly("R-A", "R-B");
    }

    /**
     * 【方法职责】验证批次领取互斥与让出回退：aborted 后回到等待态，请求集合原样保留。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只产生内存中的批次状态。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证领取/让出语义。</p>
     */
    @Test
    void markCapturingClaimsOnceAndAbortedReleases() {
        DeviceFrameBatch batch = newBatch();
        batch.addRequest(request("R-A"));
        assertThat(batch.markCapturing()).isTrue();
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.CAPTURING);
        // 第二次领取失败：批次已被占用
        assertThat(batch.markCapturing()).isFalse();

        // 领取后未能执行（线程池拒绝等）：回退等待态，下一轮重新领取
        batch.markAborted();
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.WAITING_CAPTURE);
        assertThat(batch.acceptsMerge()).isTrue();
        assertThat(batch.markCapturing()).isTrue();
        assertThat(batch.requestsSnapshot()).extracting(StrategyExecutionRequest::getRuleId)
                .containsExactly("R-A");
    }

    /**
     * 【方法职责】验证封口只在 CAPTURING 状态允许，封口后固化复核结果且不再受规则变化影响。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】只产生内存中的批次状态。</p>
     * <p>【异常语义】非 CAPTURING 封口抛出 IllegalStateException。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证封口语义，不验证复核函数的业务实现。</p>
     */
    @Test
    void sealRequiresCapturingStateAndFixatesSnapshot() {
        DeviceFrameBatch batch = newBatch();
        batch.addRequest(request("R-A"));
        // 等待态封口视为链路缺陷，直接拒绝
        assertThatThrownBy(() -> batch.seal(revalidator -> revalidator))
                .isInstanceOf(IllegalStateException.class);

        batch.markCapturing();
        // 复核函数剔除请求后：固化集合与返回值一致
        List<StrategyExecutionRequest> sealed = batch.seal(revalidator -> List.of(request("R-A")));
        assertThat(sealed).extracting(StrategyExecutionRequest::getRuleId).containsExactly("R-A");
        assertThat(batch.getSealedRequests()).containsExactlyElementsOf(sealed);
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.IMAGE_READY);
        // 原始请求快照不受复核影响：失败留痕仍能看到合并时的完整集合
        assertThat(batch.requestsSnapshot()).extracting(StrategyExecutionRequest::getRuleId)
                .containsExactly("R-A");
    }

    /**
     * 【方法职责】验证正常链路的单向状态机：等待 → 抽帧 → 图片就绪 → 分发 → 完成。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】批次进入完成终态。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证状态迁移顺序。</p>
     */
    @Test
    void happyPathStateMachineIsOneWay() {
        DeviceFrameBatch batch = newBatch();
        batch.addRequest(request("R-A"));
        batch.markCapturing();
        batch.seal(revalidator -> revalidator);
        assertThat(batch.markDistributing()).isTrue();
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.DISTRIBUTING);
        // 领取与封口在分发阶段不再被允许
        assertThat(batch.markCapturing()).isFalse();
        batch.markCompleted();
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.COMPLETED);
        assertThat(batch.isTerminal()).isTrue();
        assertThat(batch.getFailReason()).isNull();
    }

    /**
     * 【方法职责】验证失败终态记录失败原因，终态后不再接受任何迁移，请求快照保留供排查。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】批次进入失败终态。</p>
     * <p>【异常语义】断言失败时抛出 AssertionError。</p>
     * <p>【副作用】仅内存状态变化。</p>
     * <p>【能力边界】只验证失败收口。</p>
     */
    @Test
    void markFailedEntersTerminalAndIgnoresLaterTransitions() {
        DeviceFrameBatch batch = newBatch();
        batch.addRequest(request("R-A"));
        batch.markCapturing();
        batch.markFailed("取图失败：连接超时");
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.FAILED);
        assertThat(batch.getFailReason()).isEqualTo("取图失败：连接超时");
        assertThat(batch.isTerminal()).isTrue();
        assertThat(batch.acceptsMerge()).isFalse();
        assertThat(batch.markCapturing()).isFalse();
        batch.markCompleted();
        assertThat(batch.getStatus()).isEqualTo(DeviceFrameBatchStatus.FAILED);
        // 失败后的二次失败不覆盖首次原因
        batch.markFailed("图片落盘失败");
        assertThat(batch.getFailReason()).isEqualTo("取图失败：连接超时");
        assertThat(batch.requestsSnapshot()).extracting(StrategyExecutionRequest::getRuleId)
                .containsExactly("R-A");
    }

    /**
     * 【方法职责】构造默认设备参数的空批次。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】返回新的批次对象。</p>
     * <p>【异常语义】无。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】测试辅助方法。</p>
     *
     * @return 归属 DEV-1、使用默认图片参数、调度基准固定的批次
     */
    private static DeviceFrameBatch newBatch() {
        return new DeviceFrameBatch("DEV-1", defaultProfile(), SCHEDULED_AT);
    }

    /**
     * 【方法职责】构造默认图片参数快照（宽高 0 不缩放、质量 80）。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】返回新的参数快照。</p>
     * <p>【异常语义】无。</p>
     * <p>【副作用】无。</p>
     * <p>【能力边界】测试辅助方法。</p>
     *
     * @return 默认图片参数
     */
    private static FrameProfile defaultProfile() {
        return FrameProfile.from(task("R-A"));
    }

    /**
     * 【方法职责】按规则生成一条抽帧请求（帧号在入口预留）。
     *
     * <p>【前置条件】无。</p>
     * <p>【后置条件】规则帧号计数推进。</p>
     * <p>【异常语义】无。</p>
     * <p>【副作用】规则帧号计数推进。</p>
     * <p>【能力边界】测试辅助方法。</p>
     *
     * @param taskNo 任务号（同时作为规则标识）
     * @return 预留了帧号的抽帧请求
     */
    private static StrategyExecutionRequest request(String taskNo) {
        SamplingRule rule = new SamplingRule(task(taskNo), null, List.of(), 5, 3, ExecutionWindow.allDay());
        return StrategyExecutionRequest.of(rule, SCHEDULED_AT, 1);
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
     * @param taskNo 任务号
     * @return 仅设置任务号与设备编码的任务对象
     */
    private static FrameTask task(String taskNo) {
        FrameTask task = new FrameTask();
        task.setTaskNo(taskNo);
        task.setDeviceCode("DEV-1");
        return task;
    }
}
