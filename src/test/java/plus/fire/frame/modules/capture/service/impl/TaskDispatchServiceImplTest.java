package plus.fire.frame.modules.capture.service.impl;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.capture.service.TaskOutcome;
import plus.fire.frame.modules.capture.service.TaskService;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.message.service.TaskReportPublisher;
import plus.fire.frame.modules.longconn.service.RuntimeManager;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.support.TestSubscriptions;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 一条已解析信封的走向：领不到就安静退出、领到才执行并落消息状态与回 K2。
 *
 * <p>「领不到」是这里的核心分支：不执行、不写任何行、不发 K2、不计失败——
 * 结果归抢到它的那条线程写，本线程连记账都无权做。
 * 计数（consumedTotal/failedTotal）是 b_mq_message 按 node_id 的库统计，
 * 这里用 stub 验证委托关系而不是计数本身。</p>
 */
class TaskDispatchServiceImplTest {

    private static final Long NODE_ID = 5L;

    private final FrameProperties properties = new FrameProperties();
    private final NodeRuntime nodeRuntime = new NodeRuntime(properties, TestSubscriptions.create(properties));
    private final TaskService taskService = mock(TaskService.class);
    private final TaskStateService taskState = mock(TaskStateService.class);
    private final TaskReportPublisher publisher = mock(TaskReportPublisher.class);
    private final HeartbeatService heartbeatService = mock(HeartbeatService.class);
    private final RuntimeManager runtimeManager = mock(RuntimeManager.class);

    private final TaskDispatchServiceImpl dispatch =
            new TaskDispatchServiceImpl(nodeRuntime, taskService, taskState, publisher, heartbeatService,
                    runtimeManager);

    private TaskEnvelope envelope() {
        TaskEnvelope envelope = new TaskEnvelope();
        envelope.setMsgId(11L);
        envelope.setTaskId(22L);
        envelope.setTaskNo("T001");
        envelope.setDeviceCode("D001");
        return envelope;
    }

    @Test
    void 领不到消息时不执行不写库不回K2也不计失败() {
        when(heartbeatService.nodeId()).thenReturn(NODE_ID);
        when(taskState.claim(11L, NODE_ID)).thenReturn(false);

        dispatch.handle(envelope());

        verify(taskService, never()).execute(any(), any());
        verify(taskState, never()).markMessage(any(), any(), any());
        verify(publisher, never()).publish(any(), any(), any());
        assertThat(nodeRuntime.runningTasks()).as("没领到就不该占并发名额").isZero();
    }

    @Test
    void 信封缺msgId时无法领取直接退出() {
        when(heartbeatService.nodeId()).thenReturn(NODE_ID);
        when(taskState.claim(isNull(), eq(NODE_ID))).thenReturn(false);
        TaskEnvelope noMsgId = new TaskEnvelope();
        noMsgId.setTaskId(22L);
        noMsgId.setTaskNo("T001");

        dispatch.handle(noMsgId);

        verify(taskState).claim(isNull(), eq(NODE_ID));
        verify(taskService, never()).execute(any(), any());
        verify(taskState, never()).markMessage(any(), any(), any());
        verify(publisher, never()).publish(any(), any(), any());
    }

    @Test
    void 执行成功后消息落已消费并回K2() {
        when(heartbeatService.nodeId()).thenReturn(NODE_ID);
        when(taskState.claim(11L, NODE_ID)).thenReturn(true);
        TaskOutcome outcome = new TaskOutcome(
                "T001", 22L, 11L, FrameConstants.TASK_STATUS_DONE, null, null,
                LocalDateTime.now(), 1, 900L, 1);
        when(taskService.execute(any(), isNull())).thenReturn(outcome);
        when(taskState.countConsumed(NODE_ID)).thenReturn(42L);

        dispatch.handle(envelope());

        // 领取（0/2 → 1，含 node_id 归属）由 claim 内部写，dispatch 只负责收口一次终态
        ArgumentCaptor<String> status = ArgumentCaptor.forClass(String.class);
        verify(taskState).markMessage(eq(11L), status.capture(), isNull());
        assertThat(status.getValue()).isEqualTo(FrameConstants.MSG_STATUS_CONSUMED);
        verify(publisher).publish(11L, 22L, "T001");
        // consumedTotal 是按 node_id 的库统计委托，不再有内存计数
        assertThat(dispatch.consumedTotal()).isEqualTo(42L);
        assertThat(nodeRuntime.runningTasks()).isZero();
    }

    @Test
    void 执行失败时消息落最终失败并带失败码() {
        when(heartbeatService.nodeId()).thenReturn(NODE_ID);
        when(taskState.claim(11L, NODE_ID)).thenReturn(true);
        when(taskState.countFailed(NODE_ID)).thenReturn(7L);
        TaskOutcome outcome = new TaskOutcome(
                "T001", 22L, 11L, FrameConstants.TASK_STATUS_FAILED, "1 拉流超时：connect timeout",
                FrameConstants.FAIL_GRAB_TIMEOUT, LocalDateTime.now(), null, 900L, 0);
        when(taskService.execute(any(), isNull())).thenReturn(outcome);

        dispatch.handle(envelope());

        verify(taskState).markMessage(eq(11L), eq(FrameConstants.MSG_STATUS_FAILED),
                eq(FrameConstants.FAIL_GRAB_TIMEOUT));
        assertThat(dispatch.failedTotal()).isEqualTo(7L);
    }

    @Test
    void 执行抛异常时仍落最终失败且释放配额() {
        when(heartbeatService.nodeId()).thenReturn(NODE_ID);
        when(taskState.claim(11L, NODE_ID)).thenReturn(true);
        when(taskService.execute(any(), isNull())).thenThrow(new IllegalStateException("boom"));

        dispatch.handle(envelope());

        verify(taskState).markMessage(eq(11L), eq(FrameConstants.MSG_STATUS_FAILED),
                eq(FrameConstants.FAIL_PROCESS_ERROR));
        verify(publisher).publish(11L, 22L, "T001");
        assertThat(nodeRuntime.runningTasks()).as("异常路径也必须释放并发名额").isZero();
    }

    @Test
    void 跳过型结果按已消费记账() {
        when(heartbeatService.nodeId()).thenReturn(NODE_ID);
        when(taskState.claim(11L, NODE_ID)).thenReturn(true);
        when(taskState.countFailed(NODE_ID)).thenReturn(3L);
        TaskOutcome outcome = new TaskOutcome(
                "T001", 22L, 11L, FrameConstants.TASK_STATUS_SKIPPED, "任务行不存在",
                null, null, null, 5L, 0);
        when(taskService.execute(any(), isNull())).thenReturn(outcome);

        dispatch.handle(envelope());

        verify(taskState).markMessage(eq(11L), eq(FrameConstants.MSG_STATUS_CONSUMED), isNull());
        // failedTotal 是库统计委托：跳过型消息落 3，不影响 failedTotal 的返回值
        assertThat(dispatch.failedTotal()).isEqualTo(3L);
    }
}
