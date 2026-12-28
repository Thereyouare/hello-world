package plus.fire.frame.modules.capture.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.FrameTaskTest;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;
import plus.fire.frame.modules.image.storage.LocalImageStore;
import plus.fire.frame.modules.stream.domain.StreamAddress;

import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.SelfProtection;
import plus.fire.frame.modules.stream.service.StreamAddressService;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.capture.service.TaskOutcome;
import plus.fire.frame.modules.capture.service.impl.TaskServiceImpl;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.ai.service.AiInvokeService;

/**
 * 任务成败收口：失败必须写 status=4 并带可解析的 fail_reason，跳过必须不被记成失败。
 *
 * <p>这几个用例把 {@code TaskServiceImpl.execute()} 的出口逐个钉住：
 * 任务行不存在、抢执行权失败（都算"跳过"），抽帧阶段抛 {@link plus.fire.frame.common.exception.FrameException}
 * （必须落 4 且失败码原样带出），以及"任务已完成仍被重投"必须照常执行（任务级幂等已删除）。
 * 曾经的写法是"起手写 3、失败分支不改 status"，所以断言里对
 * {@code TASK_STATUS_DONE} 的排除和 {@code FAIL_PROCESS_ERROR} 的取值都要写死。</p>
 */
class TaskExecutorStatusTest {

    @BeforeAll
    static void initTableInfo() {
        // markFinished 用 LambdaUpdateWrapper 拼列名，需要 MyBatis-Plus 的列缓存先生成
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), FrameTask.class);
    }

    private final TaskStateService taskState = mock(TaskStateService.class);
    private final FrameGrabRecordMapper grabRecordMapper = mock(FrameGrabRecordMapper.class);
    private final CallLogService callLog = mock(CallLogService.class);
    private final AiInvokeService aiInvoke = mock(AiInvokeService.class);
    private final SelfProtection selfProtection = mock(SelfProtection.class);
    private final NodeRuntime nodeRuntime = mock(NodeRuntime.class);
    private final NodeIdentityHolder identity = mock(NodeIdentityHolder.class);
    private final FrameProperties properties = new FrameProperties();
    private final LocalImageStore imageStore = mock(LocalImageStore.class);
    /** 取址是唯一路径：走 grab 的用例需要打取址桩，未走 grab 的用例不打也不受影响 */
    private final StreamAddressService streamAddressService = mock(StreamAddressService.class);

    private final TaskServiceImpl executor = new TaskServiceImpl(taskState, imageStore, grabRecordMapper,
            callLog, aiInvoke, selfProtection, nodeRuntime, identity, properties, streamAddressService);

    /** 取址成功桩：地址指向本机 1 号端口（无进程监听），单测不会真的等超时 */
    private void stubResolveOk() {
        when(streamAddressService.resolve(any())).thenReturn(new StreamAddress(
                "34020000001320000001", "rtsp://127.0.0.1:1/fire-test",
                FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV, LocalDateTime.now().plusSeconds(300)));
    }

    private TaskEnvelope envelope() {
        TaskEnvelope envelope = new TaskEnvelope();
        envelope.setTaskNo("T-001");
        envelope.setTaskId(100L);
        envelope.setMsgId(200L);
        return envelope;
    }

    @Test
    void 任务行不存在时按跳过收口且不回写任务行() {
        when(taskState.loadByTaskNo("T-001")).thenReturn(null);

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_SKIPPED);
        assertThat(outcome.skipped()).isTrue();
        assertThat(outcome.success()).isFalse();
        // 脏消息：任务行都没读到，消息行要能看出是"处理异常"而不是安静成功
        assertThat(outcome.failCode()).isEqualTo(FrameConstants.FAIL_PROCESS_ERROR);
        assertThat(outcome.failReason()).contains("任务行不存在");
        verify(taskState, never()).markFinished(anyString(), any(Integer.class), anyString(), anyString(),
                any(), any(), any(), any(), any());
    }

    @Test
    void 任务已完成时重复投递照常执行_执行端不再做任务状态判断() {
        FrameTask task = new FrameTaskTest().done();
        when(taskState.loadByTaskNo("T-001")).thenReturn(task);
        when(identity.nodeName()).thenReturn("node-a");
        when(taskState.markRunning("T-001", "node-a")).thenReturn(true);
        when(aiInvoke.parseAlgorithms(any())).thenReturn(List.of());
        stubResolveOk();

        TaskOutcome outcome = executor.execute(envelope(), null);

        // 裁定⑧：任务级幂等已删除，准入只在消息行上按 msg_status 卡一次；
        // 重投的"已完成"任务会真的重新跑（重复的记录行由控制面回写护栏挡住任务行二次改写）
        verify(taskState).markRunning("T-001", "node-a");
        assertThat(outcome.status()).isNotEqualTo(FrameConstants.TASK_STATUS_SKIPPED);
    }

    @Test
    void 抢执行权失败时按跳过收口() {
        FrameTask task = new FrameTaskTest().done();
        when(taskState.loadByTaskNo("T-001")).thenReturn(task);
        when(identity.nodeName()).thenReturn("node-a");
        when(taskState.markRunning("T-001", "node-a")).thenReturn(false);

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_SKIPPED);
        assertThat(outcome.failCode()).isNull();
        verify(taskState, never()).markFinished(anyString(), any(Integer.class), anyString(), anyString(),
                any(), any(), any(), any(), any());
    }

    @Test
    void 抽帧失败时任务必须落为失败并把失败码带出去() {
        // 快照缺 connect/read 超时：取址成功后 grab() 会在超时检查处抛 FAIL_STREAM_INVALID（不会真的去连流）
        FrameTask task = new FrameTaskTest().runningWithoutTimeout();
        when(taskState.loadByTaskNo("T-001")).thenReturn(task);
        when(identity.nodeName()).thenReturn("node-a");
        when(taskState.markRunning("T-001", "node-a")).thenReturn(true);
        when(aiInvoke.parseAlgorithms(any())).thenReturn(List.of());
        stubResolveOk();

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_FAILED);
        assertThat(outcome.success()).isFalse();
        assertThat(outcome.skipped()).isFalse();
        assertThat(outcome.failCode()).isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
        assertThat(outcome.failReason()).startsWith(String.valueOf(FrameConstants.FAIL_STREAM_INVALID));
        assertThat(FrameConstants.parseFailCode(outcome.failReason())).isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
        // 收口必须真的写库，且写的是 4
        verify(taskState).markFinished(eq("T-001"), eq(FrameConstants.TASK_STATUS_FAILED), eq("node-a"),
                anyString(), isNull(), isNull(), isNull(), isNull(), any());
        verify(selfProtection).onTaskFinished(eq(FrameConstants.TASK_STATUS_FAILED), any(), any());
    }

    @Test
    void 取址失败不会被误判成功() {
        // 取址失败：grab() 写一条 VIDEO_CLOUD 调用记录后抛 FAIL_STREAM_INVALID
        FrameTask task = new FrameTaskTest().grabReady(0);
        when(taskState.loadByTaskNo("T-001")).thenReturn(task);
        when(identity.nodeName()).thenReturn("node-a");
        when(taskState.markRunning("T-001", "node-a")).thenReturn(true);
        when(aiInvoke.parseAlgorithms(any())).thenReturn(List.of());
        when(streamAddressService.resolve(any())).thenThrow(
                new FrameException(FrameConstants.FAIL_STREAM_INVALID, "视频云取址失败"));

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_FAILED);
        assertThat(outcome.failReason()).contains("视频云取址失败");
        verify(callLog).write(eq("T-001"), anyLong(), any(), any(), anyString(), eq("streamUrl"), any(Integer.class),
                any(), any(), eq(false), isNull(), anyString());
    }
}
