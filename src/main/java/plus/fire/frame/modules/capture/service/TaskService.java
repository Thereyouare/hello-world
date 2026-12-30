package plus.fire.frame.modules.capture.service;

import plus.fire.frame.common.contract.TaskEnvelope;

/**
 * 抽取任务执行能力：一条任务从「读任务行」到「回写 11 列收口」的完整链路。
 *
 * <p>接口在能力层，消费者只依赖它，不关心实现类里抓帧、落盘、算法调用的细节；
 * 实现类仍是单类不拆（AGENTS §2），拆开只发生在包结构上，不发生在时序上。</p>
 */
public interface TaskService {

    /**
     * 执行一条抽帧任务，返回可回传给控制面的结果。
     *
     * <p>【业务行为】读任务行 → 抢占 → 拉流/复用 → 落盘登记 → 调算法 → 收口 → 熔断记账。</p>
     *
     * <p>【前置条件】消息已被领取（claim 由编排层 handle 完成）；任务行存在由本方法自校验，
     * 缺失自收口跳过。</p>
     *
     * <p>【后置条件】正常返回时 b_frame_task 已是终态（成功 3 / 失败 4）；跳过路径不写任务行。</p>
     *
     * <p>【异常语义】抽帧/复用链异常转失败结果；登记与收口写库失败会向上抛，
     * 由编排层 catch 后记消息失败——"不抛给消费线程"是编排层的兜底承诺。</p>
     *
     * <p>【副作用】落 b_frame_grab_record / b_ai_call_log / b_frame_call_log、回写任务状态列、
     * 图片落盘、更新熔断计数；算法识别成功后的回调信封在本链路内已发（识别链路职责），
     * b_mq_message 由调用方完成。</p>
     *
     * <p>【能力边界】不做消息领取与位点提交；抽帧失败不重投；算法失败不判任务失败。</p>
     *
     * @param envelope K1 报文（taskNo/taskId/msgId/secrets），msgId 必有、taskNo 定位任务行、taskId 可空
     * @param reason   重新执行的原因（可为 null，仅进日志，不参与判定）
     * @return TaskOutcome：status 三态（成功 3 / 失败 4 / 跳过 5），failCode 成功为 null、跳过视分支带 6 或 null
     */
    TaskOutcome execute(TaskEnvelope envelope, String reason);
}
