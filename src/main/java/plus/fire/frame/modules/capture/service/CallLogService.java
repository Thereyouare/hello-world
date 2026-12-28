package plus.fire.frame.modules.capture.service;

import java.time.LocalDateTime;

/**
 * 接口调用流水（{@code b_frame_call_log}）：每个接口每次尝试一行。
 *
 * <p>写库异常在本层吞掉：调用流水是旁证表，不能因为记流水失败把已经抽到的帧、
 * 已经写好的调用结果一起回滚（AGENTS §6 的失败策略）。</p>
 */
public interface CallLogService {

    /**
     * 写一行接口调用记录（b_frame_call_log），每次外部调用一行。
     *
     * <p>【业务行为】把一次调用的入参、起止时间、耗时、结果与错误拼成一行插入；
     * 写库异常在本层吞掉——调用流水是旁证表，不能因记流水失败回滚已经抽到的帧。</p>
     *
     * <p>【前置条件】无额外调用前置条件；各参数允许 null/空，由实现截断兜底。</p>
     *
     * <p>【后置条件】成功则 b_frame_call_log 多一行；写库失败只留 ERROR 日志，不抛异常。</p>
     *
     * <p>【异常语义】内部吞掉所有写库异常，绝不向调用方抛。</p>
     *
     * <p>【副作用】仅 insert b_frame_call_log，无消息、无文件、无状态变化。</p>
     *
     * <p>【能力边界】只落调用流水，不判定调用成败、不触发重试；尝试计数由调用方经 attemptSeq 传入。</p>
     *
     * @param taskNo       任务号
     * @param taskId       任务 id（可空）
     * @param deviceCode   设备编码
     * @param frameNo      帧号；非帧级调用（STREAM/VIDEO_CLOUD）传 -1
     * @param callType     调用类型（STREAM/FILE/VIDEO_CLOUD/AI，见 FrameConstants.CALL_TYPE_*）
     * @param apiName      接口名（可空，落库前兜底为空串）
     * @param attemptSeq   本次执行内该步骤第几次尝试（1 起，跨重试累加）
     * @param beginTime    调用开始时间（可空）
     * @param endTime      调用结束时间（可空；begin/end 都非空才计 cost_ms）
     * @param success      调用是否成功
     * @param httpStatus   HTTP 状态码（可空）
     * @param errorMessage 错误文案（可空，超 500 截断）
     */
    void write(String taskNo, Long taskId, String deviceCode, Integer frameNo, String callType,
               String apiName, int attemptSeq, LocalDateTime beginTime, LocalDateTime endTime,
               boolean success, Integer httpStatus, String errorMessage);
}
