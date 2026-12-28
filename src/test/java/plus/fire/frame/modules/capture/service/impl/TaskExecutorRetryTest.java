package plus.fire.frame.modules.capture.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.FrameTaskTest;
import plus.fire.frame.modules.capture.domain.entity.FrameGrabRecord;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;
import plus.fire.frame.modules.image.storage.LocalImageStore;

import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.SelfProtection;
import plus.fire.frame.modules.stream.domain.StreamAddress;
import plus.fire.frame.modules.stream.service.StreamAddressService;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.capture.service.TaskOutcome;
import plus.fire.frame.modules.capture.service.impl.TaskServiceImpl;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.ai.service.AiInvokeService;

/**
 * 抽帧重试与失败留痕。
 *
 * <p>钉住两件事：</p>
 * <ol>
 *   <li>{@code b_frame_task.retry_count} 必须真的被用上——N 次重试意味着最多 N+1 次拉流，
 *       且每次尝试都各写一行 {@code b_frame_call_log}（attempt_no 不同，不会撞唯一键）；</li>
 *   <li>整体失败时必须留一行 {@code b_frame_grab_record(success=0)}，帧号为
 *       {@link FrameConstants#FRAME_NO_FAILED}，error_message 是「码 中文：详情」。</li>
 * </ol>
 *
 * <p>流地址指向本机 1 号端口（没有进程监听），连接会被立刻拒绝，单测不会真的等超时。</p>
 */
class TaskExecutorRetryTest {

    @BeforeAll
    static void initTableInfo() {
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
    /** 取址是唯一路径：成功用例打"取到本机不可连地址"的桩，失败用例在各自用例里改打抛异常的桩 */
    private final StreamAddressService streamAddressService = mock(StreamAddressService.class);

    private final TaskServiceImpl executor = new TaskServiceImpl(taskState, imageStore, grabRecordMapper,
            callLog, aiInvoke, selfProtection, nodeRuntime, identity, properties, streamAddressService);

    /** 取址成功桩：地址指向本机 1 号端口（无进程监听），连接立刻被拒，单测不会真的等超时 */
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

    private void armRunning(FrameTask task) {
        stubResolveOk();
        when(taskState.loadByTaskNo("T-001")).thenReturn(task);
        when(identity.nodeName()).thenReturn("node-a");
        when(taskState.markRunning("T-001", "node-a")).thenReturn(true);
        when(aiInvoke.parseAlgorithms(any())).thenReturn(List.of());
    }

    @Test
    void 拉流失败时按任务快照的retryCount真的重试() {
        FrameTask task = new FrameTaskTest().grabReady(2);
        armRunning(task);

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_FAILED);
        // retry_count=2 → 共 3 次尝试，每次一行 STREAM 调用记录
        verify(callLog, times(3)).write(eq("T-001"), anyLong(), any(), any(), eq("STREAM"), eq("grab"),
                any(Integer.class), any(), any(), eq(false), isNull(), anyString());
    }

    @Test
    void 每次尝试的调用记录attempt_no互不相同() {
        FrameTask task = new FrameTaskTest().grabReady(2);
        armRunning(task);

        executor.execute(envelope(), null);

        ArgumentCaptor<Integer> attemptNos = ArgumentCaptor.forClass(Integer.class);
        verify(callLog, atLeastOnce()).write(eq("T-001"), anyLong(), any(), any(), eq("STREAM"), eq("grab"),
                attemptNos.capture(), any(), any(), eq(false), isNull(), anyString());
        List<Integer> captured = attemptNos.getAllValues();
        assertThat(captured).hasSize(3);
        // 同一任务、同一 call_type/api_name、frame_no 都为 null，唯一键靠 attempt_no 区分
        assertThat(captured).doesNotHaveDuplicates();
    }

    @Test
    void 重试次数为0时只尝试一次() {
        FrameTask task = new FrameTaskTest().grabReady(0);
        armRunning(task);

        executor.execute(envelope(), null);

        verify(callLog, times(1)).write(eq("T-001"), anyLong(), any(), any(), eq("STREAM"), eq("grab"),
                any(Integer.class), any(), any(), eq(false), isNull(), anyString());
    }

    @Test
    void 抽帧整体失败时留一行success为0的抽帧记录() {
        FrameTask task = new FrameTaskTest().grabReady(0);
        armRunning(task);

        executor.execute(envelope(), null);

        ArgumentCaptor<FrameGrabRecord> captor = ArgumentCaptor.forClass(FrameGrabRecord.class);
        verify(grabRecordMapper, times(1)).insert(captor.capture());
        FrameGrabRecord record = captor.getValue();
        assertThat(record.getSuccess()).isEqualTo(0);
        assertThat(record.getTaskNo()).isEqualTo("T-001");
        assertThat(record.getFrameNo()).isEqualTo(FrameConstants.FRAME_NO_FAILED);
        // 失败码要能反解出来，否则控制面只能看到一坨中文
        assertThat(FrameConstants.parseFailCode(record.getErrorMessage()))
                .isIn(FrameConstants.FAIL_GRAB_TIMEOUT, FrameConstants.FAIL_STREAM_INVALID);
    }

    @Test
    void 缺少超时参数时也要留失败记录且不重试() {
        // runningWithoutTimeout()：快照缺 connect/read 超时，grab() 直接判快照不完整，不该重试
        FrameTask task = new FrameTaskTest().runningWithoutTimeout();
        armRunning(task);

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_FAILED);
        assertThat(outcome.failCode()).isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
        // 只有「缺超时参数」那一条 STREAM 调用记录，没有 attempt 2/3
        verify(callLog, times(1)).write(eq("T-001"), anyLong(), any(), any(), eq("STREAM"), eq("grab"),
                anyInt(), any(), any(), eq(false), isNull(), anyString());
        verify(grabRecordMapper, times(1)).insert(any(FrameGrabRecord.class));
    }

    @Test
    void 取址失败时也要留失败记录() {
        FrameTask task = new FrameTaskTest().grabReady(0);
        armRunning(task);
        // 覆盖 armRunning 的成功桩：取址失败（设备未绑定/视频云不可用），任务判失败码 2
        when(streamAddressService.resolve(any())).thenThrow(
                new FrameException(FrameConstants.FAIL_STREAM_INVALID, "视频云取址失败"));

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_FAILED);
        assertThat(outcome.failCode()).isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
        ArgumentCaptor<FrameGrabRecord> captor = ArgumentCaptor.forClass(FrameGrabRecord.class);
        verify(grabRecordMapper, times(1)).insert(captor.capture());
        assertThat(captor.getValue().getSuccess()).isEqualTo(0);
        // 取址失败时还没拿到地址，失败记录的地址列留空
        assertThat(captor.getValue().getStreamUrl()).isNull();
        assertThat(captor.getValue().getErrorMessage()).contains("视频云取址失败");
    }
}
