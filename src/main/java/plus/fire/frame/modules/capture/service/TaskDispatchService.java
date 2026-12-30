package plus.fire.frame.modules.capture.service;

import plus.fire.frame.common.contract.TaskEnvelope;

/**
 * 单条任务消息的「领取 → 执行 → 落消息行」编排。
 *
 * <p>与消费线程的分工：消费线程只管 poll、报文体积与反序列化、位点提交；
 * 本接口只管一条已经解析好的信封怎么走完业务闭环。这样 {@code TaskConsumerGroup}
 * 不再直接碰 claim/执行/回写，换传输方式（手动 poll 或 {@code @KafkaListener}）
 * 只换消费侧，业务闭环不动。任务闭环不发任何 Kafka 消息——算法识别成功后的
 * 回调（frame-task-report）由识别链路自己发，与任务收口解耦。</p>
 */
public interface TaskDispatchService {

    /**
     * 处理一条已经通过体积与反序列化校验的信封，走完「领取 → 执行 → 落消息行」闭环。
     *
     * <p>【业务行为】先领取（claim 0/2 → 1），领不到直接返回（什么都不写、不计失败）；
     * 领到再执行、回写 b_mq_message，顺序不可颠倒。本闭环不发 Kafka 消息。</p>
     *
     * <p>【前置条件】envelope 已通过体积与反序列化校验（由消费层保证）。</p>
     *
     * <p>【后置条件】正常路径 b_mq_message 已到终态（3/4）；领取失败路径无任何落库；
     * 兜底写库失败（见异常语义 ②）时消息行可能停留在执行中(1)——claim 只认 0/2，
     * 该消息不会再被领取，需控制面或人工介入。</p>
     *
     * <p>【异常语义】业务链（execute → 回写）的异常在本方法内 catch，
     * 记消息失败，不打断消费线程。两处写库点不在兜底范围内，异常会向上抛：
     * ① claim 领取（在兜底 try 之前，DB 异常直接逃逸）；② catch 兜底里的 markMessage
     * （进兜底说明 DB 已异常，兜底写库可能二次失败）——消费线程不能因此假设本方法零异常，
     * poll 循环需自留保护。配额 acquire/release 自身不抛。</p>
     *
     * <p>【副作用】改 b_mq_message、更新成功/失败计数、占用并释放并发配额。</p>
     *
     * <p>【能力边界】只管一条信封的业务闭环，不负责 poll/报文校验/位点提交（消费层职责）。</p>
     *
     * @param envelope 已解析的 K1 信封，msgId 用于领取与回写，必填
     */
    void handle(TaskEnvelope envelope);

    /** @return 已执行完（含跳过）的消息累计数，供节点快照展示 */
    long consumedTotal();

    /** @return 业务失败的消息累计数（不含消费侧脏报文），供节点快照展示 */
    long failedTotal();
}
