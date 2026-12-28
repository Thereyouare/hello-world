package plus.fire.frame.modules.capture.service.impl;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DuplicateKeyException;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.retry.DbRetry;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.TestFrameProperties;
import plus.fire.frame.modules.capture.domain.entity.FrameCallLog;
import plus.fire.frame.modules.device.mapper.FrameCallLogMapper;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.capture.service.impl.CallLogServiceImpl;

/**
 * 调用记录唯一键是 uk_task_call(task_no, call_type, api_name, frame_no, attempt_no)：
 * 同一任务同一算法在第 2 帧上不能继续用 attempt_no=1，否则第二次插入撞唯一键被静默吞掉，算法调用记录直接丢。
 */
class CallLogServiceTest {

    private final FrameCallLogMapper mapper = mock(FrameCallLogMapper.class);
    private final HeartbeatService heartbeatService = mock(HeartbeatService.class);
    private final FrameProperties properties = TestFrameProperties.create();
    private final DbRetry dbRetry = new DbRetry(properties);
    private final CallLogService service = new CallLogServiceImpl(mapper, dbRetry, heartbeatService, properties);

    @Test
    void 同一任务同一算法的第二次调用必须给出不同的尝试序号() {
        when(heartbeatService.nodeCode()).thenReturn("N1");
        when(mapper.insert(any(FrameCallLog.class))).thenReturn(1);
        LocalDateTime begin = LocalDateTime.now();
        LocalDateTime end = begin.plusSeconds(1);

        service.write("T1", 1L, "DEV1", 1, FrameConstants.CALL_TYPE_AI, "fire-smoke", 1, begin, end, true, 200, null);
        service.write("T1", 1L, "DEV1", 1, FrameConstants.CALL_TYPE_AI, "fire-smoke", 2, begin, end, true, 200, null);

        ArgumentCaptor<FrameCallLog> captor = ArgumentCaptor.forClass(FrameCallLog.class);
        verify(mapper, times(2)).insert(captor.capture());
        assertThat(captor.getAllValues()).extracting(FrameCallLog::getAttemptNo).containsExactly(1, 2);
    }

    /**
     * 调用日志是旁证，写库失败（例如撞 uk_task_call）不能把任务打成失败。
     *
     * <p>曾经这里是 {@code dbRetry.run(...)} 直接抛，一条 DuplicateKeyException 穿透到
     * {@code TaskServiceImpl.execute()} 的兜底 catch，整单任务就被判成"6 处理异常"。</p>
     */
    @Test
    void 写调用日志失败不许抛出异常() {
        when(heartbeatService.nodeCode()).thenReturn("N1");
        when(mapper.insert(any(FrameCallLog.class)))
                .thenThrow(new DuplicateKeyException("uk_task_call 冲突"));
        LocalDateTime begin = LocalDateTime.now();

        // 不抛即通过：这里就是断言本身
        service.write("T1", 1L, "DEV1", 1, FrameConstants.CALL_TYPE_STREAM, "grab", 101, begin,
                begin, true, null, null);

        // 已经重试过写库次数上限（默认 writeRetryCount），说明是"重试完仍失败后吞掉"，不是压根没写
        verify(mapper, times(properties.getDb().getWriteRetryCount() + 1)).insert(any(FrameCallLog.class));
    }

    @Test
    void 记录内容按入参落列() {
        when(heartbeatService.nodeCode()).thenReturn("N1");
        when(mapper.insert(any(FrameCallLog.class))).thenReturn(1);
        LocalDateTime begin = LocalDateTime.now();

        service.write("T1", 7L, "DEV1", FrameConstants.FRAME_NO_FAILED, FrameConstants.CALL_TYPE_STREAM, "grab",
                201, begin, begin.plusNanos(50_000_000L), false, 500, "连不上");

        ArgumentCaptor<FrameCallLog> captor = ArgumentCaptor.forClass(FrameCallLog.class);
        verify(mapper).insert(captor.capture());
        FrameCallLog record = captor.getValue();
        assertThat(record.getTaskNo()).isEqualTo("T1");
        assertThat(record.getTaskId()).isEqualTo(7L);
        assertThat(record.getFrameNo()).isEqualTo(FrameConstants.FRAME_NO_FAILED);
        assertThat(record.getCallType()).isEqualTo(FrameConstants.CALL_TYPE_STREAM);
        assertThat(record.getApiName()).isEqualTo("grab");
        assertThat(record.getAttemptNo()).isEqualTo(201);
        assertThat(record.getResultStatus()).isEqualTo("2");
        assertThat(record.getHttpStatus()).isEqualTo(500);
        assertThat(record.getErrorMessage()).isEqualTo("连不上");
        assertThat(record.getNodeCode()).isEqualTo("N1");
        assertThat(record.getCostMs()).isEqualTo(50L);
    }
}
