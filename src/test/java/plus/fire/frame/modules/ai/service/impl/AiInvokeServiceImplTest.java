package plus.fire.frame.modules.ai.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.ai.domain.entity.AiCallLog;
import plus.fire.frame.modules.ai.model.AiFrameContext;
import plus.fire.frame.modules.ai.model.AiResult;
import plus.fire.frame.modules.ai.model.AiTaskContext;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.ai.service.AiCallLogService;
import plus.fire.frame.modules.ai.service.AiClient;
import plus.fire.frame.modules.device.mapper.AiCallLogMapper;
import plus.fire.frame.modules.device.mapper.AiConfigMapper;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 算法识别编排：清单解析、脏配置 ID 容错、失败码收口、主算法回填与失败不影响任务。
 */
class AiInvokeServiceImplTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final AiClient aiClient = mock(AiClient.class);
    private final AiCallLogService aiCallLogService = mock(AiCallLogService.class);
    private final AiCallLogMapper aiCallLogMapper = mock(AiCallLogMapper.class);
    private final AiConfigMapper aiConfigMapper = mock(AiConfigMapper.class);
    private final FrameGrabRecordMapper grabRecordMapper = mock(FrameGrabRecordMapper.class);

    private final AiInvokeServiceImpl service = new AiInvokeServiceImpl(objectMapper, aiClient, aiCallLogService,
            aiCallLogMapper, aiConfigMapper, grabRecordMapper);

    @BeforeEach
    void stubDefaults() {
        // 算法配置表在这里不读库：单测没有 DataSource，算法一律回退任务快照
        when(aiConfigMapper.selectConfigsByIds(any())).thenReturn(List.of());
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any())).thenReturn(successResult());
    }

    private AlgorithmSpec spec(String name) {
        AlgorithmSpec spec = new AlgorithmSpec();
        spec.setName(name);
        spec.setVersion("v1");
        spec.setPlatform("tele");
        spec.setTimeout(10);
        return spec;
    }

    private AiTaskContext taskContext(String algoIds) {
        return new AiTaskContext("T-001", 100L, 9L, "dev", "DEV-9", "node-a", "tenant-1",
                algoIds, 5, Map.of());
    }

    private AiFrameContext frameContext() {
        return new AiFrameContext(1, new byte[]{1, 2, 3}, "2026/12/25/DEV-9/T-001_1.jpg", LocalDateTime.now());
    }

    private AiResult successResult() {
        AiResult result = new AiResult();
        result.setSuccess(true);
        result.setHasAlarm("0");
        result.setRetryCount(0);
        return result;
    }

    private AiResult failedResult(String failReason) {
        AiResult result = new AiResult();
        result.setSuccess(false);
        result.setFailReason(failReason);
        result.setErrorMsg("算法调用超时 10s");
        result.setRetryCount(0);
        return result;
    }

    @Test
    void 算法列表为空时返回空列表() {
        assertThat(service.parseAlgorithms(null)).isEmpty();
        assertThat(service.parseAlgorithms("  ")).isEmpty();
        assertThat(service.parseAlgorithms("[]")).isEmpty();
    }

    @Test
    void 算法列表解析出名称与地址() {
        String json = """
                [{"name":"smoke","version":"v1","platform":"fire-ai","apiUrl":"http://ai.local/rec",
                  "appId":"app-1","region":"cn-north","deviceUuid":"dev-1","timeout":5,"retryTimes":1,"callMode":"sync"}]
                """;

        var algorithms = service.parseAlgorithms(json);

        assertThat(algorithms).hasSize(1);
        assertThat(algorithms.get(0).getName()).isEqualTo("smoke");
        assertThat(algorithms.get(0).getApiUrl()).isEqualTo("http://ai.local/rec");
    }

    @Test
    void 算法JSON损坏时返回空列表而不是抛异常() {
        assertThat(service.parseAlgorithms("{not-json")).isEmpty();
    }

    @Test
    void algo_ids里有脏片段时只跳过该位置不打断算法调用() {
        AiTaskContext task = taskContext("11,abc,33");
        List<AlgorithmSpec> algorithms = List.of(spec("algo-a"), spec("algo-b"), spec("algo-c"));
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any())).thenReturn(successResult());

        service.invokeFrame(task, frameContext(), 500L, algorithms);

        // 三个算法都要真的被调过：一个脏 ID 不应该让整条任务的算法调用作废
        verify(aiClient, times(3)).recognize(any(), any(), any(), any(), any(), any(), any());
        verify(aiCallLogMapper, times(3)).insert(any(AiCallLog.class));
        verify(aiCallLogService, times(3)).writeAiCall(eq("T-001"), eq(100L), eq("DEV-9"), eq(1),
                anyString(), anyInt(), any(), any(), eq(true), any(), any());
        // 主算法是清单第一条，只回填一次
        verify(grabRecordMapper, times(1)).updateAiSuccess(eq(500L), eq("algo-a"), eq("v1"),
                eq(0), any(), any(), any());
    }

    @Test
    void 裸字符串失败码写库前收口为合法失败码() {
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(failedResult("没有任何数字的失败原因"));

        service.invokeFrame(taskContext("11"), frameContext(), 500L, List.of(spec("algo-a")));

        ArgumentCaptor<AiCallLog> captor = ArgumentCaptor.forClass(AiCallLog.class);
        verify(aiCallLogMapper).insert(captor.capture());
        String stored = captor.getValue().getFailReason();
        assertThat(stored).isNotNull();
        // char(1) 只能装一个字符，且必须是 1~6
        assertThat(stored).hasSize(1);
        assertThat(FrameConstants.parseFailCode(stored)).isBetween(FrameConstants.FAIL_GRAB_TIMEOUT,
                FrameConstants.FAIL_PROCESS_ERROR);
    }

    @Test
    void 合法失败码原样落库不被改写() {
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(failedResult(String.valueOf(FrameConstants.FAIL_GRAB_TIMEOUT)));

        service.invokeFrame(taskContext("11"), frameContext(), 500L, List.of(spec("algo-a")));

        ArgumentCaptor<AiCallLog> captor = ArgumentCaptor.forClass(AiCallLog.class);
        verify(aiCallLogMapper).insert(captor.capture());
        assertThat(captor.getValue().getFailReason()).isEqualTo("1");
        verify(grabRecordMapper).updateAiFailure(eq(500L), eq("algo-a"), eq("v1"), eq("算法调用超时 10s"), any());
    }

    @Test
    void 主算法成功时回填汇总列且失败的非主算法不覆盖() {
        AiResult ok = successResult();
        ok.setHasAlarm("1");
        ok.setAlarmType("smoke");
        ok.setConfidence(0.93);
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(ok, failedResult("没有数字"));

        service.invokeFrame(taskContext("11,22"), frameContext(), 500L,
                List.of(spec("algo-a"), spec("algo-b")));

        verify(grabRecordMapper).updateAiSuccess(eq(500L), eq("algo-a"), eq("v1"), eq(1), eq("smoke"),
                eq(0.93), any());
        verify(grabRecordMapper, never()).updateAiFailure(any(), any(), any(), any(), any());
    }

    @Test
    void 主算法失败时只回填失败列() {
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(failedResult("没有数字"));

        service.invokeFrame(taskContext("11,22"), frameContext(), 500L,
                List.of(spec("algo-a"), spec("algo-b")));

        verify(grabRecordMapper, times(1)).updateAiFailure(eq(500L), eq("algo-a"), eq("v1"),
                eq("算法调用超时 10s"), any());
        verify(grabRecordMapper, never()).updateAiSuccess(any(), any(), any(), any(), any(), any(), any());
        verify(aiCallLogMapper, times(2)).insert(any(AiCallLog.class));
    }

    @Test
    void 抽帧记录主键为空时不回填() {
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any())).thenReturn(successResult());

        service.invokeFrame(taskContext("11"), frameContext(), null, List.of(spec("algo-a")));

        verify(grabRecordMapper, never()).updateAiSuccess(any(), any(), any(), any(), any(), any(), any());
        verify(grabRecordMapper, never()).updateAiFailure(any(), any(), any(), any(), any());
        verify(aiCallLogMapper, times(1)).insert(any(AiCallLog.class));
    }

    @Test
    void 逐条输出时每条结论各落一行并按行值取告警与置信度() {
        AiResult result = successResult();
        result.setHasAlarm("0");
        result.setConfidence(0.1);
        result.setResultRows(List.of(
                Map.of("hasAlarm", "true", "alarmType", "smoke", "confidence", "0.88", "box", "0,0,1,1"),
                Map.of("hasAlarm", "false", "alarmType", "none", "confidence", "0.12", "box", "1,1,2,2")));
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any())).thenReturn(result);

        service.invokeFrame(taskContext("11"), frameContext(), 500L, List.of(spec("algo-a")));

        ArgumentCaptor<AiCallLog> captor = ArgumentCaptor.forClass(AiCallLog.class);
        verify(aiCallLogMapper, times(2)).insert(captor.capture());
        List<AiCallLog> rows = captor.getAllValues();
        assertThat(rows.get(0).getHasAlarm()).isEqualTo("1");
        assertThat(rows.get(0).getAlarmType()).isEqualTo("smoke");
        assertThat(rows.get(0).getConfidence()).isEqualTo(0.88);
        assertThat(rows.get(1).getHasAlarm()).isEqualTo("0");
        assertThat(rows.get(1).getConfidence()).isEqualTo(0.12);
    }

    @Test
    void 读取配置表异常时回退任务快照照常调用() {
        when(aiConfigMapper.selectConfigsByIds(any())).thenThrow(new RuntimeException("配置库抖动"));
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any())).thenReturn(successResult());

        service.invokeFrame(taskContext("11"), frameContext(), 500L, List.of(spec("algo-a")));

        verify(aiClient).recognize(any(), any(), isNull(), any(), any(), eq(5), any());
        verify(aiCallLogMapper, times(1)).insert(any(AiCallLog.class));
    }

    @Test
    void 算法结果字段按任务现场写入明细表() {
        AiResult result = successResult();
        result.setAlarmType("fire");
        result.setRawResponse("raw");
        result.setHttpStatus(200);
        result.setCostMs(120);
        result.setRetryCount(1);
        when(aiClient.recognize(any(), any(), any(), any(), any(), any(), any())).thenReturn(result);

        service.invokeFrame(taskContext("11"), frameContext(), 500L, List.of(spec("algo-a")));

        ArgumentCaptor<AiCallLog> captor = ArgumentCaptor.forClass(AiCallLog.class);
        verify(aiCallLogMapper).insert(captor.capture());
        AiCallLog row = captor.getValue();
        assertThat(row.getTenantId()).isEqualTo("tenant-1");
        assertThat(row.getChannelId()).isEqualTo(9L);
        assertThat(row.getDeviceCode()).isEqualTo("DEV-9");
        assertThat(row.getTaskNo()).isEqualTo("T-001");
        assertThat(row.getGrabRecordId()).isEqualTo(500L);
        assertThat(row.getFrameNo()).isEqualTo("1");
        assertThat(row.getAlgoName()).isEqualTo("algo-a");
        assertThat(row.getAlgoId()).isEqualTo(11L);
        assertThat(row.getSuccess()).isEqualTo("1");
        assertThat(row.getRetryCount()).isEqualTo(1);
    }
}
