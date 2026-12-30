package plus.fire.frame.modules.capture.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.capture.service.TaskDispatchService;
import plus.fire.frame.modules.capture.service.TaskOutcome;
import plus.fire.frame.modules.capture.service.TaskService;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.longconn.service.RuntimeManager;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.node.domain.NodeRuntime;

/**
 * 一条任务消息的业务闭环：领取 → 执行或分流 → 回写 b_mq_message。
 *
 * <h2>顺序不能动</h2>
 * <p>先领取（{@code b_mq_message} 0/2 → 1）再执行，执行完落 3/4 终态。
 * 领取晚于执行的话两个节点会同时抽同一路流；终态不落库，重启后这条消息会被重新领取。</p>
 *
 * <h2>没领到 ≠ 失败</h2>
 * <p>领取失败（消息已被别的线程领走、或信封缺 {@code msgId}）不是本条消息的执行结果，
 * 所以什么都不写：不改消息行、不写任务行，也不计入失败数——结果归领到它的那条线程写。
 * 任务行不存在的重投同理，由 {@link TaskService} 按「跳过」收口，记成已消费（3）。</p>
 *
 * <h2>计数走库不走内存</h2>
 * <p>consumedTotal/failedTotal 不再用内存原子类（重启会归零），改为按 {@code node_id}
 * 统计 {@code b_mq_message} 终态行——领取时写入归属（{@code HeartbeatService.nodeId()}），
 * 快照/心跳时查库；消息处理路径上零新增 SQL。</p>
 *
 * <h2>不负责向控制端发送业务消息</h2>
 * <p>本类只维护采集端自己的消息消费状态，不承担任务进度上报；算法识别结果的回传
 * 由算法调用链路在本地回写完成后发出（见 {@code AiInvokeService}），不从这里走。</p>
 *
 * <h2>为什么从消费者里拆出来</h2>
 * <p>原实现同时管报文校验、领取、执行、计数，
 * 消费线程和业务编排粘在一个类里；拆开后消费侧只判断"这条报文能不能读"，
 * 业务侧只判断"领不领得到、跑成什么样"，两边的失败计数也各归各的。</p>
 */
@Slf4j
@Component
public class TaskDispatchServiceImpl implements TaskDispatchService {

    private final NodeRuntime nodeRuntime;
    private final TaskService taskService;
    private final TaskStateService taskState;
    private final HeartbeatService heartbeatService;
    private final RuntimeManager runtimeManager;

    public TaskDispatchServiceImpl(NodeRuntime nodeRuntime,
                                   TaskService taskService,
                                   TaskStateService taskState,
                                   HeartbeatService heartbeatService,
                                   RuntimeManager runtimeManager) {
        this.nodeRuntime = nodeRuntime;
        this.taskService = taskService;
        this.taskState = taskState;
        this.heartbeatService = heartbeatService;
        this.runtimeManager = runtimeManager;
    }

    /** {@inheritDoc}：本节点累计已消费数，真源是 b_mq_message 按 node_id 的终态统计 */
    @Override
    public long consumedTotal() {
        return taskState.countConsumed(heartbeatService.nodeId());
    }

    /** {@inheritDoc}：本节点累计最终失败数，真源同上 */
    @Override
    public long failedTotal() {
        return taskState.countFailed(heartbeatService.nodeId());
    }

    /**
     * 处理一条已解析信封：领取 → 执行或分流 → 回写 b_mq_message。
     *
     * <p>【业务行为】claim 领不到直接返回（什么都不写、不计失败）；领到后长连接任务分流到
     * 长连接线程池、普通任务同步执行，最后按 status 回写消息行。领取即写入 node_id 归属。</p>
     *
     * <p>【异常语义】业务链异常在本方法 catch 兜底记消息失败，
     * 但 claim 在兜底 try 之前、DB 异常会直接向上抛——
     * "不抛消费线程"不是本方法能兑现的绝对承诺，poll 循环需自留保护。</p>
     *
     * <p>【后置条件】兜底写库也失败时消息行可能停留在执行中(1)，claim 只认 0/2，
     * 该消息不会再被领取，需控制面或人工介入。</p>
     */
    @Override
    public void handle(TaskEnvelope envelope) {
        Long msgId = envelope.getMsgId();
        Long taskId = envelope.getTaskId();

        // 闸门放在任何副作用之前：领不到就不进入执行，也不写任何行；领取即写入 node_id 归属
        if (!taskState.claim(msgId, heartbeatService.nodeId())) {
            return;
        }
        // 长流任务按信封 taskType 分流：交给长连接线程池，不占短任务并发名额，也不阻塞消费线程
        if (Integer.valueOf(FrameConstants.TASK_TYPE_LONG_STREAM).equals(envelope.getTaskType())) {
            handleLongConnection(envelope);
            return;
        }
        nodeRuntime.acquire();
        try {
            executeAndUpdateMessageState(envelope, msgId, taskId);
        } catch (Exception e) {
            log.error("任务处理异常 taskNo={} msgId={}", envelope.getTaskNo(), msgId, e);
            taskState.markMessage(msgId, FrameConstants.MSG_STATUS_FAILED, FrameConstants.FAIL_PROCESS_ERROR);
        } finally {
            nodeRuntime.release();
        }
    }

    /**
     * 执行一条任务并把消费结果落到 b_mq_message。
     *
     * <p>【业务行为】执行 → 按 status 判成败 → 回写 b_mq_message（3/4）。
     * 失败码直接取 {@code TaskOutcome.failCode()} 数值，不从 fail_reason 文案反解。
     * {@code TaskOutcome} 只承载采集端自己的执行结果，不作为向控制端回传业务数据的来源；
     * consumedTotal/failedTotal 已改为按 node_id 查库统计，不在本方法维护。</p>
     *
     * <p>【前置条件】消息已被领取（claim 通过，node_id 已写入归属），并发配额已占用。</p>
     *
     * <p>【后置条件】b_mq_message 到终态（3/4）。</p>
     *
     * <p>【异常语义】不捕获——异常由 {@link #handle} 统一兜底记消息失败。</p>
     *
     * <p>【副作用】写 b_mq_message。</p>
     *
     * <p>【能力边界】只负责「执行 + 回写消息状态」这一段，领取与配额释放由 {@link #handle} 负责；
     * 不向控制端发送任何业务消息。</p>
     *
     * @param envelope 已解析的 K1 信封
     * @param msgId    消息行 id（领取时已校验非空）
     * @param taskId   任务 id（可空，信封未带时用 outcome 里的）
     */
    private void executeAndUpdateMessageState(TaskEnvelope envelope, Long msgId, Long taskId) {
        TaskOutcome outcome = taskService.execute(envelope, null);
        boolean ok = outcome.success() || outcome.skipped();
        log.info("[消费] {} 任务结束 taskNo={} status={} costMs={} frameCount={} failReason={}",
                Thread.currentThread().getName(), outcome.taskNo(), outcome.status(), outcome.costMs(),
                outcome.frameCount(), outcome.failReason() == null ? "-" : outcome.failReason());
        // 失败码直接取 Outcome 里的数值，不从 fail_reason 文案反解（文案一改就会解错）
        taskState.markMessage(msgId, ok ? FrameConstants.MSG_STATUS_CONSUMED : FrameConstants.MSG_STATUS_FAILED,
                outcome.failCode());
    }

    /**
     * 长连接任务分流：消息领取后把到达处理交给长连接线程池，消费线程立刻回收并把消息记为已消费。
     *
     * <p>submitArrival 只负责投递，返回不代表连接已建立、抽帧或算法已完成，任务后续状态
     * 由长连接运行期维护；这里的 markMessage 维护的是采集端内部的消息消费状态。</p>
     */
    private void handleLongConnection(TaskEnvelope envelope) {
        Long msgId = envelope.getMsgId();
        try {
            runtimeManager.submitArrival(envelope);
            taskState.markMessage(msgId, FrameConstants.MSG_STATUS_CONSUMED, null);
        } catch (Exception e) {
            log.error("长连接任务分流异常 taskNo={} msgId={}", envelope.getTaskNo(), msgId, e);
            taskState.markMessage(msgId, FrameConstants.MSG_STATUS_FAILED, FrameConstants.FAIL_PROCESS_ERROR);
        }
    }
}
