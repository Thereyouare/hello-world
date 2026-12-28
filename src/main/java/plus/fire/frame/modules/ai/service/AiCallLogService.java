package plus.fire.frame.modules.ai.service;

import java.time.LocalDateTime;

/**
 * 算法调用流水（{@code b_frame_call_log}，call_type=AI）写入端口。
 *
 * <p>接口定义在算法模块（调用方），由调用日志服务实现，避免算法模块反向依赖任务执行链路。
 * 写库异常由实现层吞掉：调用流水是旁证表，不能因记流水失败影响算法结果落库。</p>
 */
public interface AiCallLogService {

    /**
     * 写一行算法接口调用记录（{@code b_frame_call_log}，call_type=AI）。
     *
     * <p>【业务行为】每次算法接口调用尝试写一行，记录接口名、尝试序号、起止时间、结果与错误；
     * 写库异常由实现层吞掉，只留 ERROR 日志。</p>
     *
     * <p>【前置条件】无额外调用前置条件；各参数允许 null/空，由实现截断兜底。</p>
     *
     * <p>【后置条件】成功则 b_frame_call_log 多一行；写库失败只留 ERROR 日志，不抛异常。</p>
     *
     * <p>【异常语义】实现层内部吞掉所有写库异常，绝不向调用方抛。</p>
     *
     * <p>【副作用】仅 insert b_frame_call_log，无消息、无文件、无状态变化。</p>
     *
     * <p>【能力边界】只落算法调用流水，不判定调用成败、不触发重试；尝试序号由调用方传入。</p>
     *
     * @param taskNo       任务号
     * @param taskId       任务 id（可空）
     * @param deviceCode   设备编码
     * @param frameNo      帧号
     * @param apiName      算法接口名（算法名）
     * @param attemptSeq   本次执行内该算法第几次尝试（1 起，跨重试累加）
     * @param beginTime    调用开始时间（可空）
     * @param endTime      调用结束时间（可空；begin/end 都非空才计 cost_ms）
     * @param success      调用是否成功
     * @param httpStatus   HTTP 状态码（可空）
     * @param errorMessage 错误文案（可空，超 500 截断）
     */
    void writeAiCall(String taskNo, Long taskId, String deviceCode, Integer frameNo,
                     String apiName, int attemptSeq, LocalDateTime beginTime, LocalDateTime endTime,
                     boolean success, Integer httpStatus, String errorMessage);
}
