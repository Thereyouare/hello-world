package plus.fire.frame.modules.capture.service.impl;

import plus.fire.frame.modules.capture.service.TaskStateService;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.device.mapper.FrameTaskMapper;
import plus.fire.frame.modules.device.mapper.FrameTaskWriteMapper;
import plus.fire.frame.modules.device.mapper.MqMessageMapper;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * 任务与消息的状态写入层——<b>执行端唯一能改 b_frame_task / b_mq_message 的地方</b>。
 *
 * <h2>为什么单独抽一层</h2>
 * <p>任务状态是控制面和执行端之间唯一的"共识物"：控制面发消息、执行端改状态、控制面据此决定
 * 要不要重投、要不要告警。把这个写入口收敛到一个类，才能保证每条记录写的时候都走同一套规则
 * （重试、字段截断、终态口径），而不是散落在消费线程、HTTP 控制器、定时任务里各写各的。</p>
 *
 * <h2>任务状态机（执行端视角）</h2>
 * <pre>
 *   控制面写入 0 已生成 → 1 已投递
 *        ↓ K1 到达、{@link #claim} 抢到消息行、{@link #markRunning}
 *   2 执行中
 *        ↓ 收口
 *   3 已完成（成功）  4 已失败   ← {@link #markFinished}（同一个 SQL，只差 status 与 fail_reason）
 * </pre>
 *
 * <h2>消息状态机（b_mq_message，跟任务状态是两套码）</h2>
 * <pre>
 *   0 待消费 / 2 待重试 → 1 消费中（被本节点抢到） → 3 已消费 / 4 最终失败
 * </pre>
 * <p>消息表记的是"这条 Kafka 消息怎么样了"，任务表记的是"这次抽帧任务怎么样了"。
 * 一个任务被重投三次就是三条消息记录，但任务行只有一条——两者的主键和口径都不同，
 * 所以失败码也分两套：任务用 {@code FrameConstants.FAIL_*} 语义，消息用 {@code MSG_STATUS_*}。</p>
 *
 * <h2>准入只看消息行</h2>
 * <p>Kafka 是 at-least-once，控制面也可能主动重投。执行端唯一的准入判定是 {@link #claim}：
 * 一条带 {@code where msg_status in ('0','2')} 的条件更新，抢到才干活。任务行上的状态判断
 * 已经整体退出执行端——任务是否已被处理由控制面在生成与下发时负责，
 * 否则同一个任务被重投时执行端会做出与控制面相反的判断。</p>
 */
@Slf4j
@Component
public class TaskStateServiceImpl implements TaskStateService {

    private final FrameTaskMapper taskMapper;
    private final FrameTaskWriteMapper taskWriteMapper;
    private final MqMessageMapper mqMessageMapper;

    public TaskStateServiceImpl(FrameTaskMapper taskMapper,
                            FrameTaskWriteMapper taskWriteMapper,
                            MqMessageMapper mqMessageMapper) {
        this.taskMapper = taskMapper;
        this.taskWriteMapper = taskWriteMapper;
        this.mqMessageMapper = mqMessageMapper;
    }

    /**
     * 按 task_no 取任务快照（控制面写入的那一行，算法清单/超时全在里面）。
     *
     * @param taskNo 任务号，必填
     * @return 任务快照；行不存在或已逻辑删除返回 null（调用方按「跳过」收口）
     */
    public FrameTask loadByTaskNo(String taskNo) {
        return taskMapper.selectOne(new QueryWrapper<FrameTask>()
                .eq("task_no", taskNo)
                .eq("is_deleted", "0"));
    }

    /**
     * 原子领取这条消息：{@code msg_status} 从「待消费 0 / 待重试 2」置为「消费中 1」。
     *
     * <p>这是执行端唯一的准入判定，必须在任何副作用之前完成。返回 {@code false} 有两种含义，
     * 处理方式相同——安静退出、什么都不写：</p>
     * <ul>
     *   <li>消息行已被别的线程/节点领走，或已是终态（3/4）：本条不该我干；</li>
     *   <li>信封里没有 {@code msgId}：定位不到消息行，就无法保证跨节点唯一（不再按 taskId 兜底，
     *       兜底会让两个节点各自领取同一条任务）。</li>
     * </ul>
     *
     * <p>为什么写「消费中」而不是「已消费」：3 在执行端语义里是"处理结束"，先写 3 就等于
     * 宣布完成，失败与崩溃都无法回头；1 已经足以表达"这条消息归我了"，与控制面
     * {@code markConsuming} 的语义一致，崩溃后停在 1 也能被人按 {@code consume_start_time} 查出来。</p>
     *
     * @param msgId  b_mq_message.id，可空（为空直接返回 false，不写任何行）
     * @param nodeId 本节点主键（b_frame_node.id，领取即写入归属；consumedTotal/failedTotal 按它统计）
     * @return true 表示抢到、可以开始执行；false 表示本条不该我干
     */
    public boolean claim(Long msgId, Long nodeId) {
        if (msgId == null) {
            log.warn("消息缺 msgId，无法原子领取，已跳过");
            return false;
        }
        int rows = mqMessageMapper.markConsuming(msgId, FrameConstants.MSG_STATUS_CONSUMING,
                FrameConstants.claimableCodes(), LocalDateTime.now(), nodeId);
        if (rows <= 0) {
            log.debug("消息已不可领取，跳过 msgId={}（已被别的线程领走或已是终态）", msgId);
            return false;
        }
        return true;
    }

    /** {@inheritDoc}：委托 mapper 按节点统计已消费（3）消息数 */
    public long countConsumed(Long nodeId) {
        return mqMessageMapper.countByNodeAndStatus(nodeId, FrameConstants.MSG_STATUS_CONSUMED);
    }

    /** {@inheritDoc}：委托 mapper 按节点统计最终失败（4）消息数 */
    public long countFailed(Long nodeId) {
        return mqMessageMapper.countByNodeAndStatus(nodeId, FrameConstants.MSG_STATUS_FAILED);
    }

    /**
     * 抢占执行权并进入「执行中」：写 status=2 + begin_time + node_name。
     *
     * <p>这一步是幂等判断之后的自然延续，也是"在途任务计入并发配额"的起点——
     * 返回 true 才说明这条消息真的归本节点执行；返回 false 说明任务行不见了，
     * 调用方应当按跳过处理而不是继续抽帧。</p>
     *
     * <p>SQL 里刻意不带 {@code status not in (3,4)} 这类终态守卫：控制面重投时的"已完成 → 执行中"
     * 是真实存在的情况，守卫会让 markRunning 悄悄失败、任务却继续往下跑，最后收口又写回成功，
     * 造成"任务其实没跑却显示完成"。重投的准入已经在 {@link #claim} 上按消息行卡住了，
     * 任务行这里只负责如实记录"谁在什么时候开始跑"。</p>
     *
     * @param taskNo   任务号，必填
     * @param nodeName 本节点名，写进 node_name 列用于排障归属
     * @return true 表示抢占成功；false 表示任务行不存在（调用方按跳过处理）
     */
    public boolean markRunning(String taskNo, String nodeName) {
        return taskWriteMapper.markRunning(taskNo, nodeName, LocalDateTime.now()) > 0;
    }

    /**
     * 收口任务行：无论成功失败都必须落到终态（end_time / cost_ms / fail_reason 一起写），
     * 因为写库是最后一步，这里最多重试 3 次，避免任务永远停在"执行中"让人以为没跑完。
     *
     * <p>成功(3)和失败(4)共用这个方法：两者要写的列完全一样，差别只在 status 与 fail_reason
     * 有没有值，拆成两个方法只会让漏写某列成为可能。</p>
     *
     * <p>为什么必须重试：这里是"先写库、后发 K2"的写库端，一次 DB 抖动就会让任务停在执行中，
     * 而控制面看到执行中会当成节点卡死。退避 200ms、400ms，总耗时控制在 1 秒内，
     * 不阻塞消费线程太久；三次都失败就记 error 日志，靠日志兜底排查。</p>
     *
     * <p>{@code costMs} 由 begin_time 现算而不是外部传入，避免"执行第 3 步崩溃时没人更新耗时"。</p>
     *
     * @param taskNo      任务号
     * @param status      终态（成功 3 / 失败 4）
     * @param nodeName    本节点名
     * @param failReason  失败文案，可为 null（成功时传 null），超 500 截断
     * @param frameNo     首帧号，可为 null
     * @param grabTime    抓帧时间，可为 null
     * @param apiBeginTime 算法开始时间，可为 null
     * @param apiEndTime  算法结束时间，可为 null
     * @param beginTime   本方法起始时间，用于现算 cost_ms，可为 null
     */
    public void markFinished(String taskNo, int status, String nodeName, String failReason,
                             Integer frameNo, LocalDateTime grabTime,
                             LocalDateTime apiBeginTime, LocalDateTime apiEndTime,
                             LocalDateTime beginTime) {
        String detail = truncate(failReason, 500);
        for (int attempt = 1; attempt <= 3; attempt++) {
            LocalDateTime end = LocalDateTime.now();
            Long cost = beginTime == null ? null : Duration.between(beginTime, end).toMillis();
            int rows = taskWriteMapper.markFinished(taskNo, status, end, apiBeginTime, apiEndTime, cost,
                    detail, nodeName, grabTime, frameNo);
            if (rows > 0) {
                return;
            }
            log.warn("任务状态回写未命中行 taskNo={} status={}（第 {} 次）", taskNo, status, attempt);
            if (attempt < 3) {
                try {
                    Thread.sleep(200L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
        log.error("任务状态回写最终失败 taskNo={} status={}，任务行可能仍停在执行中", taskNo, status);
    }

    /**
     * 回写消息消费状态（{@code msg_status} + {@code consume_time} + {@code fail_reason}）。
     *
     * <p>只按 {@code msgId} 定位：领取阶段已经要求信封带 {@code msgId}（{@link #claim}），
     * 走到这里说明消息行存在且被本节点占着，按业务键兜底反而可能改到别的消息行。</p>
     *
     * @param msgId     消息行 id，可空（为空直接返回，不写）
     * @param msgStatus 目标状态（3 已消费 / 4 最终失败）
     * @param failCode  失败码，可为 null（成功时传 null）；落库前取首字符，只接单个失败码字符
     */
    public void markMessage(Long msgId, String msgStatus, Integer failCode) {
        if (msgId == null) {
            return;
        }
        String code = failCode == null ? null : String.valueOf(failCode).substring(0, 1);
        mqMessageMapper.markFinished(msgId, msgStatus, code, LocalDateTime.now());
    }

    /** {@inheritDoc}：只查 status，不读参数列；行不存在按终态处理 */
    public boolean isTaskTerminal(String taskNo) {
        if (taskNo == null || taskNo.isBlank()) {
            return true;
        }
        FrameTask task = taskMapper.selectOne(new QueryWrapper<FrameTask>()
                .select("status")
                .eq("task_no", taskNo)
                .eq("is_deleted", "0"));
        if (task == null || task.getStatus() == null) {
            return true;
        }
        int status = task.getStatus();
        return status == FrameConstants.TASK_STATUS_DONE
                || status == FrameConstants.TASK_STATUS_FAILED
                || status == FrameConstants.TASK_STATUS_SKIPPED;
    }

    /** 失败文案截断到列宽上限，避免撑爆 fail_reason 列 */
    private String truncate(String text, int max) {
        if (text == null) {
            return null;
        }
        return text.length() > max ? text.substring(0, max) : text;
    }
}
