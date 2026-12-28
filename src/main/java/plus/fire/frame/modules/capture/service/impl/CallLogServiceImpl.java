package plus.fire.frame.modules.capture.service.impl;

import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.ai.service.AiCallLogService;
import plus.fire.frame.modules.capture.service.CallLogService;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.retry.DbRetry;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.capture.domain.entity.FrameCallLog;
import plus.fire.frame.modules.device.mapper.FrameCallLogMapper;
import plus.fire.frame.modules.node.service.HeartbeatService;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * 逐接口调用记录。每次外部调用一行，唯一键 uk_task_call 保证同一次执行内重试不重复插入。
 *
 * <p>唯一键是 (task_no, call_type, api_name, frame_no, attempt_no)，attempt_no 只记
 * "本步骤第几次尝试"：同一任务被控制面重复投递时，后一次执行的记录会与先前的撞唯一键，
 * 由 {@link #write} 的吞异常逻辑兜住——调用流水是旁证，丢行不影响任何业务结果。</p>
 *
 * <p><b>这条日志是旁证，不是主数据</b>：抽帧、落盘、算法调用已经成功了，
 * 不能因为"记录这一行"写不进去就把整个任务判失败——那等于让观测手段反过来决定业务结果。
 * 所以 {@link #write} 内部吞掉写库异常，只留 ERROR 日志。</p>
 */
@Slf4j
@Component
public class CallLogServiceImpl implements CallLogService, AiCallLogService {

    private final FrameCallLogMapper mapper;
    private final DbRetry dbRetry;
    private final HeartbeatService heartbeatService;
    private final FrameProperties properties;

    public CallLogServiceImpl(FrameCallLogMapper mapper, DbRetry dbRetry, HeartbeatService heartbeatService,
                          FrameProperties properties) {
        this.mapper = mapper;
        this.dbRetry = dbRetry;
        this.heartbeatService = heartbeatService;
        this.properties = properties;
    }

    /**
     * {@inheritDoc}
     *
     * <p>实现口径：租户取 {@code frame.tenant-id}、nodeCode 取心跳服务；errorMessage 超 500 截断；
     * result_status 成功记 1、失败记 2；cost_ms 由 begin/end 现算。写库经 {@link DbRetry} 重试后
     * 仍失败只留 ERROR 日志、不向调用方抛——调用流水是旁证，不能反过来决定任务成败。</p>
     */
    public void write(String taskNo, Long taskId, String deviceCode, Integer frameNo, String callType,
                      String apiName, int attemptSeq, LocalDateTime beginTime, LocalDateTime endTime,
                      boolean success, Integer httpStatus, String errorMessage) {
        FrameCallLog record = new FrameCallLog();
        // 租户编号统一取 frame.tenant-id，不再写死也不取任务快照：执行端只认本节点配置
        record.setTenantId(properties.getTenantId());
        record.setTaskNo(taskNo);
        record.setTaskId(taskId);
        record.setDeviceCode(deviceCode);
        record.setNodeCode(heartbeatService.nodeCode());
        record.setFrameNo(frameNo);
        record.setCallType(callType);
        record.setApiName(apiName == null ? "" : apiName);
        record.setAttemptNo(attemptSeq);
        record.setBeginTime(beginTime);
        record.setEndTime(endTime);
        record.setCostMs(beginTime != null && endTime != null
                ? Duration.between(beginTime, endTime).toMillis() : null);
        record.setResultStatus(success ? "1" : "2");
        record.setHttpStatus(httpStatus);
        record.setErrorMessage(truncate(errorMessage, 500));
        record.setCreateTime(LocalDateTime.now());
        record.setIsDeleted("0");
        try {
            dbRetry.run("b_frame_call_log", () -> mapper.insert(record));
        } catch (RuntimeException e) {
            // 调用日志是旁证：写不进去只留痕，不能因此让抽帧任务失败。
            // 曾经这里直接抛，撞唯一键时一条 DuplicateKeyException 就能把整单任务打成失败。
            log.error("写 b_frame_call_log 失败 taskNo={} callType={} apiName={} attemptNo={}：{}",
                    record.getTaskNo(), record.getCallType(), record.getApiName(), record.getAttemptNo(),
                    e.getMessage());
        }
    }

    /** 错误文案截断到列宽上限，超长只留前缀（排障够用且不撑爆列） */
    private String truncate(String text, int max) {
        if (text == null) {
            return null;
        }
        return text.length() > max ? text.substring(0, max) : text;
    }

    /**
     * {@inheritDoc}
     *
     * <p>实现口径：算法调用流水固定 call_type=AI，复用本类 {@link #write} 的统一落库与吞异常逻辑。</p>
     */
    public void writeAiCall(String taskNo, Long taskId, String deviceCode, Integer frameNo,
                            String apiName, int attemptSeq, LocalDateTime beginTime, LocalDateTime endTime,
                            boolean success, Integer httpStatus, String errorMessage) {
        write(taskNo, taskId, deviceCode, frameNo, FrameConstants.CALL_TYPE_AI, apiName, attemptSeq,
                beginTime, endTime, success, httpStatus, errorMessage);
    }
}
