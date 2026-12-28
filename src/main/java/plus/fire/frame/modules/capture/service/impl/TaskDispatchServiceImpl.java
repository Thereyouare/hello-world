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
import plus.fire.frame.modules.message.service.TaskReportPublisher;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.node.domain.NodeRuntime;

/**
 * 一条任务消息的业务闭环：领取 → 执行 → 回写 b_mq_message → 发 K2。
 *
 * <h2>顺序不能动</h2>
 * <p>先领取（{@code b_mq_message} 0/2 → 1）再执行，先落 3/4 再发 K2。顺序反了控制面会在库里还是
 * "执行中"时就收到"已完成"，对账时对不上；而先执行后领取则两个节点会同时抽同一路流。</p>
 *
 * <h2>没领到 ≠ 失败</h2>
 * <p>领取失败（消息已被别的线程领走、或信封缺 {@code msgId}）不是本条消息的执行结果，
 * 所以什么都不写：不改消息行、不写任务行、不发 K2，也不计入失败数——结果归领到它的那条线程写。
 * 任务行不存在的重投同理，由 {@link TaskService} 按「跳过」收口，记成已消费（3）。</p>
 *
 * <h2>计数走库不走内存</h2>
 * <p>consumedTotal/failedTotal 不再用内存原子类（重启会归零），改为按 {@code node_id}
 * 统计 {@code b_mq_message} 终态行——领取时写入归属（{@code HeartbeatService.nodeId()}），
 * 快照/心跳时查库；消息处理路径上零新增 SQL。</p>
 *
 * <h2>为什么从消费者里拆出来</h2>
 * <p>原实现同时管报文校验、领取、执行、K2、计数，
 * 消费线程和业务编排粘在一个类里；拆开后消费侧只判断"这条报文能不能读"，
 * 业务侧只判断"领不领得到、跑成什么样"，两边的失败计数也各归各的。</p>
 */
@Slf4j
@Component
public class TaskDispatchServiceImpl implements TaskDispatchService {

    private final NodeRuntime nodeRuntime;
    private final TaskService taskService;
    private final TaskStateService taskState;
    private final TaskReportPublisher reportPublisher;
    private final HeartbeatService heartbeatService;
    private final RuntimeManager runtimeManager;

    public TaskDispatchServiceImpl(NodeRuntime nodeRuntime,
                                   TaskService taskService,
                                   TaskStateService taskState,
                                   TaskReportPublisher reportPublisher,
                                   HeartbeatService heartbeatService,
                                   RuntimeManager runtimeManager) {
        this.nodeRuntime = nodeRuntime;
        this.taskService = taskService;
        this.taskState = taskState;
        this.reportPublisher = reportPublisher;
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
     * 处理一条已解析信封：领取 → 执行 → 回写 → 发 K2。
     *
     * <p>【业务行为】claim 领不到直接返回（什么都不写、不计失败）；领到后执行、
     * 按 status 回写消息行、发 K2，顺序不可颠倒。领取即写入 node_id 归属。</p>
     *
     * <p>【异常语义】业务链异常在本方法 catch 兜底（记消息失败 + 发 K2），
     * 但两处写库点不在兜底范围内、异常会向上抛：claim 在兜底 try 之前（DB 异常直接逃逸）；
     * catch 兜底里的 markMessage 在 DB 已异常时可能二次失败——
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
        // 长连接任务按信封字段分流：交给长连接线程池，不占短任务并发名额，也不阻塞消费线程
        if (Boolean.TRUE.equals(envelope.getIsLongConnection())) {
            handleLongConnection(envelope);
            return;
        }
        nodeRuntime.acquire();
        try {
            executeAndReport(envelope, msgId, taskId);
        } catch (Exception e) {
            log.error("任务处理异常 taskNo={} msgId={}", envelope.getTaskNo(), msgId, e);
            taskState.markMessage(msgId, FrameConstants.MSG_STATUS_FAILED, FrameConstants.FAIL_PROCESS_ERROR);
            reportPublisher.publish(msgId, taskId, envelope.getTaskNo());
        } finally {
            nodeRuntime.release();
        }
    }

    /**
     * 执行一条任务并把结果落到 b_mq_message 与 K2。
     *
     * <p>【业务行为】执行 → 按 status 判成败 → 回写 b_mq_message（3/4）→ 发 K2。
     * 失败码直接取 {@code TaskOutcome.failCode()} 数值，不从 fail_reason 文案反解。
     * 成功/失败计数不再在本方法维护——consumedTotal/failedTotal 已改为按 node_id 查库统计。</p>
     *
     * <p>【前置条件】消息已被领取（claim 通过，node_id 已写入归属），并发配额已占用。</p>
     *
     * <p>【后置条件】b_mq_message 到终态（3/4）、K2 已发。</p>
     *
     * <p>【异常语义】不捕获——异常由 {@link #handle} 统一兜底记消息失败并发 K2。</p>
     *
     * <p>【副作用】写 b_mq_message、发 K2。</p>
     *
     * <p>【能力边界】只负责「执行 + 回写 + 上报」这一段，领取与配额释放由 {@link #handle} 负责。</p>
     *
     * @param envelope 已解析的 K1 信封
     * @param msgId    消息行 id（领取时已校验非空）
     * @param taskId   任务 id（可空，信封未带时用 outcome 里的）
     */
    private void executeAndReport(TaskEnvelope envelope, Long msgId, Long taskId) {
        TaskOutcome outcome = taskService.execute(envelope, null);
        boolean ok = outcome.success() || outcome.skipped();
        log.info("[消费] {} 任务结束 taskNo={} status={} costMs={} frameCount={} failReason={}",
                Thread.currentThread().getName(), outcome.taskNo(), outcome.status(), outcome.costMs(),
                outcome.frameCount(), outcome.failReason() == null ? "-" : outcome.failReason());
        // 失败码直接取 Outcome 里的数值，不从 fail_reason 文案反解（文案一改就会解错）
        taskState.markMessage(msgId, ok ? FrameConstants.MSG_STATUS_CONSUMED : FrameConstants.MSG_STATUS_FAILED,
                outcome.failCode());
        reportPublisher.publish(outcome.msgId() == null ? msgId : outcome.msgId(),
                outcome.taskId() == null ? taskId : outcome.taskId(), outcome.taskNo());
    }

    /**
     * 长连接任务分流：消息领取后把到达处理交给长连接线程池，消费线程立刻回收消息并回 K2。
     *
     * <p>任务状态在到达线程里由 markRunning 置 2；后续由运行期负责，失败时由长连接链路通过
     * HTTP 接口通知控制面，不再走 K2 终态上报。</p>
     */
    private void handleLongConnection(TaskEnvelope envelope) {
        Long msgId = envelope.getMsgId();
        Long taskId = envelope.getTaskId();
        try {
            runtimeManager.submitArrival(envelope);
            taskState.markMessage(msgId, FrameConstants.MSG_STATUS_CONSUMED, null);
            reportPublisher.publish(msgId, taskId, envelope.getTaskNo());
        } catch (Exception e) {
            log.error("长连接任务分流异常 taskNo={} msgId={}", envelope.getTaskNo(), msgId, e);
            taskState.markMessage(msgId, FrameConstants.MSG_STATUS_FAILED, FrameConstants.FAIL_PROCESS_ERROR);
            reportPublisher.publish(msgId, taskId, envelope.getTaskNo());
        }
    }
}
