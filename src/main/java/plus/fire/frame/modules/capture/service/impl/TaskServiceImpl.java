package plus.fire.frame.modules.capture.service.impl;

import plus.fire.frame.modules.capture.entity.GrabbedFrame;
import plus.fire.frame.modules.capture.entity.Request;
import plus.fire.frame.modules.capture.service.TaskService;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.capture.service.TaskOutcome;

import lombok.extern.slf4j.Slf4j;
import org.bytedeco.javacv.FFmpegLogCallback;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.capture.domain.entity.FrameGrabRecord;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.ai.model.AiFrameContext;
import plus.fire.frame.modules.ai.model.AiTaskContext;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.ai.service.AiInvokeService;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.SelfProtection;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;
import plus.fire.frame.modules.capture.service.impl.FrameGrabber;
import plus.fire.frame.modules.image.storage.LocalImageStore;
import plus.fire.frame.modules.stream.service.StreamAddressService;

import java.awt.image.BufferedImage;

import java.io.ByteArrayInputStream;
import java.io.IOException;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.imageio.ImageIO;

/**
 * 单任务执行者——数据采集面的<b>干活的那一段</b>。
 *
 * <h2>业务流程（{@link #execute}）</h2>
 * <pre>
 *  ① 取任务行      b_frame_task（由控制面写入，抽帧策略/算法清单/超时全部是快照）
 *  ② 抢占执行权    markRunning：status=2、begin_time=now、node_id=本节点主键
 *  ③ 取图          按 task_type 二选一：拉流抽帧（grab）/ 复用历史图（reuse）
 *  ④ 落盘          {root}/yyyy/MM/dd/{deviceCode}/{taskNo}_{frameNo}.jpg，每帧一行 b_frame_grab_record
 *  ⑤ 调算法        委托 AiInvokeService：每帧 × 每个算法各落一行 b_ai_call_log；b_frame_grab_record 只回填主算法
 *  ⑥ 收口          markFinished：成功写 3、失败写 4，end_time/cost_ms/fail_reason 一起落
 *  ⑦ 交给上层      返回 TaskOutcome，由 TaskConsumerRunner 写 b_mq_message；识别结果回调在 ⑤ 内已发
 * </pre>
 *
 * <p>任务级幂等判断不在这里：重复投递的准入由消息行上的原子领取负责
 * （{@code TaskStateService#claim}），执行端不读 {@code b_frame_task.status} 做准入。</p>
 *
 * <h2>三条不可动摇的口径</h2>
 * <ol>
 *   <li><b>先写库、后通知</b>：本类返回前 b_frame_task 必须是终态；算法识别成功后的回调信封
 *       在识别链路内发出（同样晚于识别结论落库）。控制面收到"完成"时去查库，看到的一定是终态。</li>
 *   <li><b>执行端只写 2/4/5</b>：执行中(2)、已失败(4)、已跳过(5)。状态 3（已完成）按控制面口径回写，
 *       但节点无权自行判定"这个任务整体算不算完成"——控制面才是任务的生命周期主人。</li>
 *   <li><b>算法失败不算任务失败</b>：算法是"附加识别"，失败了记进 b_ai_call_log，
 *       任务仍然算抽帧成功；只有抽帧/落盘/写库这类<b>产出</b>失败才让任务判 4。</li>
 * </ol>
 *
 * <h2>失败怎么留痕</h2>
 * <p>任何一个环节炸掉都抛 {@link FrameException}（带失败码），由上层 catch 后把任务行写成
 * 「已完成但失败」，失败码进 fail_reason；同时每个环节都会往 b_frame_call_log 写一条调用记录，
 * 所以"任务失败了但不知道为什么"这种情况不会出现。</p>
 */
@Slf4j
@Component
public class TaskServiceImpl implements TaskService {

    private static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("yyyy/MM/dd");
    private static final DateTimeFormatter DAY_COMPACT = DateTimeFormatter.ofPattern("yyyyMMdd");

    private final TaskStateService taskState;
    private final LocalImageStore imageStore;
    private final FrameGrabRecordMapper grabRecordMapper;
    private final CallLogService callLog;
    /** 算法识别编排（清单解析、逐帧调用、结果落库与主算法回填）全部委托给算法模块 */
    private final AiInvokeService aiInvoke;
    /** 连续失败熔断靠它记账，执行端以前没人调 */
    private final SelfProtection selfProtection;
    private final NodeRuntime nodeRuntime;
    private final NodeIdentityHolder identity;
    /** 节点主键真源（b_frame_node.id）：任务行 node_id 回填与消息行归属都按它写 */
    private final HeartbeatService heartbeatService;
    private final FrameProperties properties;
    /** 自管流地址的入口（缓存 + 取址）；开关关闭时完全不参与，走任务快照的回滚路径 */
    private final StreamAddressService streamAddressService;

    public TaskServiceImpl(TaskStateService taskState,
                           LocalImageStore imageStore,
                           FrameGrabRecordMapper grabRecordMapper,
                           CallLogService callLog,
                           AiInvokeService aiInvoke,
                           SelfProtection selfProtection,
                           NodeRuntime nodeRuntime,
                           NodeIdentityHolder identity,
                           HeartbeatService heartbeatService,
                           FrameProperties properties,
                           StreamAddressService streamAddressService) {
        this.taskState = taskState;
        this.imageStore = imageStore;
        this.grabRecordMapper = grabRecordMapper;
        this.callLog = callLog;
        this.aiInvoke = aiInvoke;
        this.selfProtection = selfProtection;
        this.nodeRuntime = nodeRuntime;
        this.identity = identity;
        this.heartbeatService = heartbeatService;
        this.properties = properties;
        this.streamAddressService = streamAddressService;
    }

    /**
     * 【方法职责】执行一条抽帧任务并返回可回传给控制面的结果（TaskOutcome）。
     *
     * <p>【业务行为】流程：读任务行 → markRunning 抢占 → 按 task_type 拉流（grab）或复用（reuse）
     * → 逐帧落盘登记 → 逐帧调算法 → markFinished 收口 → 记 task-result 日志 → 熔断记账。
     * 两个提前返回对应"这条不该由我干"：任务行不存在、markRunning 未命中（他人已抢先收口），
     * 都收口成跳过（跳过 ≠ 失败），由消费者记成"已消费"。reason 只用于日志留痕（谁触发的、
     * 为什么重跑），不参与是否读库的判定。</p>
     *
     * <p>【前置条件】
     * 1. 消息已被领取：claim 由调用方 handle 完成，本方法不重复领取；
     * 2. 本方法自校验：任务行存在（缺失自收口跳过）、markRunning 抢占成功（未命中自收口跳过）；
     * 3. 无权限、事务等额外前置。</p>
     *
     * <p>【后置条件】
     * 1. 正常返回：b_frame_task 已写成终态（成功 3 / 失败 4，markFinished 一次写完——两态同一 SQL、
     *    列集合相同，差别只在 status 与 fail_reason）；识别结论的回调信封在识别链路内已发，
     *    控制面收到回调时库里的 ai_* 列已落定；
     * 2. 提前返回（跳过）：任务行不存在时不写任何行；被抢占时不回写（终态由对方写）；
     * 3. 写库异常逃逸路径（见异常语义第 2 条）：任务行可能停留在执行中(2)。</p>
     *
     * <p>【异常语义】
     * 1. 抽帧/复用链：FrameException 按失败码透传转成失败结果，未预期异常兜底为码 6，均不外抛；
     * 2. 登记与收口写库失败（b_frame_grab_record / b_ai_call_log / markFinished）会向上抛出，
     *    由调用方 handle 捕获后记消息失败——"不抛给消费线程"由上层兜底实现，非本方法能力；
     * 3. 调用日志（b_frame_call_log）写失败只记日志不影响流程（旁证表）。</p>
     *
     * <p>【副作用】
     * 1. 数据持久化：b_frame_grab_record（每帧一行，含失败留痕）、b_ai_call_log（每帧 × 每算法）、
     *    b_frame_task 状态列（markRunning / markFinished）；b_frame_call_log 经 writeCall 写入；
     * 2. 状态变化：SelfProtection 连续失败计数（达到任务快照阈值触发本地熔断）；
     * 3. 文件：图片落盘（经 persist）；
     * 4. 消息与任务：b_mq_message 更新由调用方完成，不在本方法；任务闭环不发 Kafka 消息。</p>
     *
     * <p>【能力边界】不做消息领取与位点提交（消费者层）；抽帧失败不重投（失败码交控制面决策）；
     * 算法失败不判任务失败（只记 b_ai_call_log）；不判"任务整体算不算完成"（控制面是生命周期主人）。</p>
     *
     * @param envelope K1 报文：msgId 必有（消息行回写依赖）；taskNo 用于定位任务行；taskId 可空；
     *                 secrets 提供算法密钥，无算法参数时不使用，可为空
     * @param reason   重新执行的原因，可为 null，仅进日志不参与任何判定
     *                 （历史实现曾把"reason 非空"当成"不用读库"，导致重跑路径必定走"任务行不存在"）
     * @return TaskOutcome：状态三态（成功 3 / 失败 4 / 跳过 5）；failCode 成功为 null，
     *         跳过时任务行不存在带 6（脏消息要在 b_mq_message 看得见）、被抢占为 null，
     *         失败时为任务级失败码（1 拉流超时 / 2 地址失效 / 6 处理异常）——由 FrameException
     *         直接带出，不从 fail_reason 文案反解（文案一改就会解错）
     */
    @Override
    public TaskOutcome execute(TaskEnvelope envelope, String reason) {
        LocalDateTime begin = LocalDateTime.now();
        String taskNo = envelope.getTaskNo();
        Long taskId = envelope.getTaskId();
        if (reason != null) {
            log.info("任务重新执行 taskNo={} 原因={}", taskNo, reason);
        }
        // 拉流/落盘/记录/AI 任一环节失败都要留痕，并在任务行上收口成"已完成但失败"
        List<String> stageFailures = new ArrayList<>();
        FrameTask task = null;
        int frameCount = 0;
        Integer pauseAfterFail = null;
        Integer fuseMinutes = null;
        LocalDateTime grabTime = null;
        Integer firstFrameNo = null;
        LocalDateTime apiBegin = null;
        LocalDateTime apiEnd = null;
        String failReason = null;
        // 任务级失败码只在出错的那一处赋值，成功与跳过路径留 null
        Integer failCode = null;
        // 起手**不预设成功**：是否为失败由下面的"抽帧结果 + stageFailures"统一判定。
        // 这里曾经起手写 TASK_STATUS_DONE，而失败分支只拼 failReason 不改 status，
        // 结果任何抽帧失败的任务都被记成"已完成"，控制面看到的永远没有失败。
        boolean failed = false;

        task = taskState.loadByTaskNo(taskNo);
        if (task == null) {
            log.warn("任务不存在或已删除，忽略：taskNo={}", taskNo);
            // 没读到任务行就没有执行痕迹可写（也拿不到 device/参数），这是"这条消息本身有问题"：
            // 置 5 已跳过（不冒充 4 已失败），但把失败码 6 一起带出去，让 b_mq_message 能看出是脏消息。
            // 失败码与 status 是两个维度：status 说"任务行怎么收口"，failCode 说"消息为什么没干成"。
            return new TaskOutcome(taskNo, taskId, envelope.getMsgId(), FrameConstants.TASK_STATUS_SKIPPED,
                    FrameConstants.failReason(FrameConstants.FAIL_PROCESS_ERROR, "任务行不存在"),
                    FrameConstants.FAIL_PROCESS_ERROR, null, null, 0, 0);
        }
        if (!taskState.markRunning(taskNo, heartbeatService.nodeId())) {
            log.info("任务已在其他节点结束，忽略：taskNo={}", taskNo);
            // 别的节点已经跑完了，本节点没有产出：按"没干"收口，不回写任务行（status 仍是对方写的终态）
            return new TaskOutcome(taskNo, task.getId(), envelope.getMsgId(), FrameConstants.TASK_STATUS_SKIPPED,
                    "任务已被其他节点处理", null, null, null, 0, 0);
        }

        List<AlgorithmSpec> algorithms = aiInvoke.parseAlgorithms(task.getAlgoJson());
        pauseAfterFail = task.getPauseAfterFail();
        fuseMinutes = task.getBackoffSeconds();
        // 单帧的 api_begin_time / api_end_time 以及各帧重试次数：attempt_no 记在调用日志里，
        // 所以同一帧的调用尝试次数必须按帧累计，不能每次从 1 开始
        List<GrabbedFrame> frames = List.of();
        try {
            if (task.getTaskType() != null && task.getTaskType() == FrameConstants.TASK_TYPE_REUSE) {
                frames = reuseOrGrab(task);
            } else {
                frames = grab(task);
            }
        } catch (FrameException e) {
            // 抽帧/复用这条链上的失败都带失败码（1 拉流超时 / 2 地址失效 / 6 处理异常），原样带出去
            failed = true;
            failCode = e.getFailCode();
            stageFailures.add(e.getMessage());
        } catch (Exception e) {
            // 兜底：任何未预期异常都转成任务失败，绝不抛给消费线程
            log.error("任务执行异常 taskNo={}", taskNo, e);
            failed = true;
            failCode = FrameConstants.FAIL_PROCESS_ERROR;
            stageFailures.add("执行异常：" + e.getMessage());
        }
        frameCount = frames.size();
        if (frames.isEmpty()) {
            // 拉流"成功"但一帧都没解出来：也算环节失败，不能把任务记成完成。
            // 已经落过失败码的（上面 catch 过）保留原码，别被兜底成 6——否则「1 拉流超时」会被改写成「处理异常」
            failed = true;
            if (failCode == null) {
                failCode = FrameConstants.FAIL_PROCESS_ERROR;
            }
            stageFailures.add("抽帧结果为空：没有产出任何图片");
        }
        // 一帧都没产出的失败：留一行 success=0 的抽帧记录。
        // 这里就地写而不是等收口统一写——收口时已经不知道是哪一步断的，只剩一句拼好的 fail_reason。
        // 失败码取"导致这次失败的那个"（可能是上面的 FrameException，也可能只是产出为空）。
        if (failed && frames.isEmpty()) {
            int recordCode = failCode == null ? FrameConstants.FAIL_PROCESS_ERROR : failCode;
            // 整批失败时可能还没取到地址（取址失败即整批失败），地址列留空——不再有任务快照地址可兜底
            writeFailureRecord(task, null, FrameConstants.FRAME_NO_FAILED,
                    FrameConstants.failReason(recordCode, String.join("；", stageFailures)));
        }
        if (!frames.isEmpty()) {
            firstFrameNo = frames.get(0).frameNo;
            grabTime = frames.get(0).grabTime;
        }

        Map<String, String> appKeys = envelope.getSecrets() == null || envelope.getSecrets().getAppKeys() == null
                ? Map.of() : envelope.getSecrets().getAppKeys();
        AiTaskContext aiContext = new AiTaskContext(task.getTaskNo(), task.getId(), task.getDeviceId(),
                task.getDeviceName(), task.getDeviceCode(), identity.nodeName(), properties.getTenantId(),
                task.getAlgoConfigIds(), task.getAiConnectTimeoutSeconds(), appKeys);
        for (GrabbedFrame frame : frames) {
            if (frame.failures != null && !frame.failures.isEmpty()) {
                // 这一帧在落盘阶段就断了：记 <码> + 原因，不再登记成功记录、也不再调算法
                stageFailures.addAll(frame.failures);
                // 地址列填本次实际拉流地址；落盘阶段断掉的帧一定已经过了取址，不会是 null
                writeFailureRecord(task, frame.streamUrl,
                        frame.frameNo, FrameConstants.failReason(FrameConstants.FAIL_PROCESS_ERROR,
                                String.join("；", frame.failures)));
                continue;
            }
            Long recordId = saveRecord(task, frame);
            // 无算法清单 = 只抽帧不识别（控制面未配算法或快照缺 algo_json）；无字节 = 复用帧读不到图：
            // 两种情况都只登记不识别，不构成任务失败
            if (algorithms.isEmpty() || frame.imageBytes == null) {
                continue;
            }
            // api 窗口按「首帧起、末帧止」记：apiBegin 只取第一帧进识别的时刻，apiEnd 随最后一帧刷新
            if (apiBegin == null) {
                apiBegin = LocalDateTime.now();
            }
            aiInvoke.invokeFrame(aiContext, new AiFrameContext(frame.frameNo, frame.imageBytes,
                    frame.relativePath, frame.grabTime), recordId, algorithms);
            apiEnd = LocalDateTime.now();
        }
        // 算法失败不进 stageFailures（任务仍判成功），这里只汇总抽帧/落盘/写库类失败
        if (!stageFailures.isEmpty()) {
            failed = true;
        }
        int status = failed ? FrameConstants.TASK_STATUS_FAILED : FrameConstants.TASK_STATUS_DONE;
        if (failed) {
            // 统一用 FrameConstants.failReason 拼「码 中文：详情」，保证 b_frame_task.fail_reason 可解析
            int code = failCode == null ? FrameConstants.FAIL_PROCESS_ERROR : failCode;
            failReason = FrameConstants.failReason(code, String.join("；", stageFailures));
        }
        // 收口：成功写 3、失败写 4，end_time/cost_ms/fail_reason 一起落。
        // 这里是「先写库、后通知」的写库端：markFinished 返回后 execute() 才返回，
        // 控制面收到回调信封时库里的 ai_* 列已经落定（回调在识别链路内发出）。
        taskState.markFinished(taskNo, status, heartbeatService.nodeId(), failReason, grabTime,
                apiBegin, apiEnd, begin);
        long cost = Duration.between(begin, LocalDateTime.now()).toMillis();
        logJson(taskNo, taskId, status, failReason, cost, frameCount);
        TaskOutcome outcome = new TaskOutcome(taskNo, taskId, envelope.getMsgId(), status, failReason, failCode, grabTime,
                firstFrameNo, cost, frameCount);
        // 连续失败到任务快照里的 pause_after_fail 次就本地熔断，
        // 熔断分钟数取任务快照 backoff_seconds（控制面生成任务时已把单位换算成分钟），执行端不再读配置
        selfProtection.onTaskFinished(outcome.status(), pauseAfterFail, fuseMinutes);
        return outcome;
    }

    /**
     * 拉流抽帧 + 落盘，返回已经存好文件的帧清单。
     *
     * <p>流地址由执行端自管取址获得（{@link StreamAddressService}：本地缓存 → Redis → 抢锁取址，
     * 地址过期就在下一次任务上换掉），任务快照不再承载流地址。
     * 连接/读取超时与重试参数<b>全部来自任务快照</b>
     * （控制面按抽帧策略写进 b_frame_task），执行端一个兜底默认值都不给：
     * 缺了就说明快照不完整，直接判失败，好过用猜的值跑出难以解释的结果。</p>
     *
     * <p>每次尝试都写一条 {@code b_frame_call_log}（call_type=STREAM，attempt_no 记尝试序号），
     * 所以"为什么拉流失败"能精确到第几次尝试、HTTP 状态、FFmpeg 原话。
     * 取址本身再单独写一条 {@code call_type=VIDEO_CLOUD}，成功失败都写——
     * 地址取不到和地址取到了但拉不通是两类问题，混在一条记录里就分不清责任方。</p>
     *
     * @param task 任务快照（超时/重试参数都从这里取；流地址不来自快照）
     * @return 已落盘帧清单；失败抛异常不返回
     * @throws FrameException 取址失败/快照缺超时/拉流失败，失败码 FAIL_STREAM_INVALID / FAIL_GRAB_TIMEOUT
     */
    private List<GrabbedFrame> grab(FrameTask task) {
        String streamUrl;
        LocalDateTime resolveBegin = LocalDateTime.now();
        try {
            streamUrl = streamAddressService.resolve(task).url();
            writeCall(task, FrameConstants.CALL_TYPE_VIDEO_CLOUD, "streamUrl",
                    FrameConstants.FRAME_NO_NONE, 1, resolveBegin, LocalDateTime.now(),
                    true, null, null);
        } catch (FrameException e) {
            writeCall(task, FrameConstants.CALL_TYPE_VIDEO_CLOUD, "streamUrl",
                    FrameConstants.FRAME_NO_NONE, 1, resolveBegin, LocalDateTime.now(),
                    false, null, e.getMessage());
            // 取址失败不再进入重试循环：重试的是"拉流"，不是"取址"，
            // 取址失败通常是设备未绑定或视频云不可用，立刻重试只会放大对方压力
            throw e;
        }
        AtomicInteger attemptCounter = new AtomicInteger();
        try {
            return grabWithUrl(task, streamUrl, attemptCounter);
        } catch (FrameException e) {
            return grabWithRefresh(task, e, attemptCounter);
        }
    }

    /**
     * 拉流重试循环：连接/读取超时与重试退避全部来自任务快照（b_frame_task，控制面按抽帧策略写入），
     * 执行端不再有"任务没给时的兜底值"：缺了就是快照不完整，直接判失败，不猜。
     *
     * @param task           任务快照（超时/重试/退避都从这里取）
     * @param streamUrl      本次要拉的流地址，已取好
     * @param attemptCounter 本次执行内 STREAM 尝试的全局计数：换址重拉接着上次继续编号，
     *                       调用记录的 (task_no, call_type, api_name, frame_no, attempt_no) 才不会撞唯一键
     * @return 落盘后的帧清单
     * @throws FrameException 快照缺超时（FAIL_STREAM_INVALID）或重试耗尽仍失败（FAIL_GRAB_TIMEOUT）
     */
    private List<GrabbedFrame> grabWithUrl(FrameTask task, String streamUrl,
                                           AtomicInteger attemptCounter) {
        int retry = task.getRetryCount() == null ? 0 : Math.max(0, task.getRetryCount());
        Integer connectTimeout = task.getConnectTimeoutSeconds();
        Integer readTimeout = task.getReadTimeoutSeconds();
        if (connectTimeout == null || readTimeout == null) {
            writeCall(task, "STREAM", "grab", FrameConstants.FRAME_NO_NONE, 1,
                    LocalDateTime.now(), LocalDateTime.now(), false, null, "任务快照缺少拉流超时参数");
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID,
                    "任务快照缺少 connect_timeout_seconds/read_timeout_seconds，取自抽帧策略");
        }
        int backoff = task.getRetryBackoffSeconds() == null ? 0 : Math.max(0, task.getRetryBackoffSeconds());
        FrameException last = null;
        // 第 1 次是正常拉流，后面 retry 次才是重试，所以总尝试次数是 retry + 1。
        // 这段循环体原本第一行就 `return persist(...)`，重试次数、退避、每次尝试的
        // 失败调用记录全都成了摆设——b_frame_task.retry_count=2 的任务实际只拉一次流。
        for (int attempt = 1; attempt <= retry + 1; attempt++) {
            LocalDateTime callBegin = LocalDateTime.now();
            int attemptSeq = attemptCounter.incrementAndGet();
            // 每次尝试都重设 FFmpeg 日志回调：回调是静态字段，被别的线程改过就再也收不到解码细节
            FFmpegLogCallback.set();
            Request request = Request.builder()
                    .url(streamUrl)
                    .streamType(task.getStreamType())
                    .grabCount(task.getGrabCount() == null ? 1 : task.getGrabCount())
                    .imageWidth(task.getImageWidth() == null ? 0 : task.getImageWidth())
                    .imageHeight(task.getImageHeight() == null ? 0 : task.getImageHeight())
                    .imageQuality(task.getImageQuality() == null ? FrameConstants.FALLBACK_IMAGE_QUALITY : task.getImageQuality())
                    .connectTimeoutSeconds(connectTimeout)
                    .readTimeoutSeconds(readTimeout)
                    .intervalSeconds(0)
                    .build();
            List<FrameGrabber.GrabbedFrame> raw;
            try {
                raw = FrameGrabber.grab(request);
            } catch (FrameException e) {
                // 拉流自身失败（1 拉流超时）：记一行失败调用记录，留到下次重试或最后抛出去
                last = e;
                writeCall(task, "STREAM", "grab", FrameConstants.FRAME_NO_NONE, attemptSeq,
                        callBegin, LocalDateTime.now(), false, null, "拉流失败：" + e.getMessage());
                if (attempt > retry) {
                    break;
                }
                log.warn("拉流失败，准备重试 taskNo={} 第{}次/共{}次 退避{}秒 原因={}",
                        task.getTaskNo(), attempt, retry + 1, backoff, e.getMessage());
                sleep(backoff * 1000L);
                continue;
            }
            writeCall(task, "STREAM", "grab", FrameConstants.FRAME_NO_NONE, attemptSeq,
                    callBegin, LocalDateTime.now(), true, null, null);
            // 落盘失败不重试：图已经解出来了，再拉一次流的代价远大于让控制面重发任务
            return persist(task, raw, streamUrl);
        }
        // 失败帧记录（success=0）统一由 execute() 的失败收口写一行，这里只把最后一次的失败抛出去
        throw last == null ? new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT, "拉流失败") : last;
    }

    /**
     * 一次性换址编排：首次拉流判定为地址失效才花换址预算——作废设备级缓存、重新取址、重拉一次；
     * 换址后仍失败按原失败码收口，文案注明已换址。超时与设备离线不换址：超时重拉只会翻倍耗时，
     * 设备离线换址无意义；换址取址本身失败也直接收口，不在取址上叠重试。
     *
     * @param task           任务快照
     * @param first          首次拉流抛出的异常，据此判定是否「地址失效」
     * @param attemptCounter STREAM 尝试计数，换址重拉接着上次编号
     * @return 换址重拉后的帧清单
     * @throws FrameException 不满足换址条件时原样抛 {@code first}；换址取址失败或重拉仍失败也抛出
     */
    private List<GrabbedFrame> grabWithRefresh(FrameTask task, FrameException first,
                                               AtomicInteger attemptCounter) {
        if (!streamAddressService.isAddressFailure(first)
                || FrameConstants.STREAM_ADDRESS_REFRESH_MAX <= 0) {
            throw first;
        }
        LocalDateTime refreshBegin = LocalDateTime.now();
        streamAddressService.invalidate(task.getDeviceCode());
        String refreshed;
        try {
            refreshed = streamAddressService.resolve(task).url();
            writeCall(task, FrameConstants.CALL_TYPE_VIDEO_CLOUD, "streamUrl",
                    FrameConstants.FRAME_NO_NONE, 2, refreshBegin, LocalDateTime.now(),
                    true, null, null);
            log.warn("判定地址失效，已换址重取 deviceCode={} taskNo={}", task.getDeviceCode(), task.getTaskNo());
        } catch (FrameException e) {
            writeCall(task, FrameConstants.CALL_TYPE_VIDEO_CLOUD, "streamUrl",
                    FrameConstants.FRAME_NO_NONE, 2, refreshBegin, LocalDateTime.now(),
                    false, null, "换址取址失败：" + e.getMessage());
            throw e;
        }
        try {
            return grabWithUrl(task, refreshed, attemptCounter);
        } catch (FrameException e) {
            throw new FrameException(e.getFailCode(),
                    FrameConstants.STREAM_REFRESH_FAIL_PREFIX + e.getMessage(), e);
        }
    }

    /**
     * 写一条 {@code b_frame_call_log}（每个接口每次尝试一行）。
     *
     * <p>抽出来是因为抽帧这一段要写 4 个位置（无地址、缺超时、每次尝试成功、每次尝试失败），
     * 内联的话每处都要重复 4 个参数，一处抄错就撞唯一键。这里把"叫第几次尝试"收敛到一个地方。</p>
     *
     * @param task         任务快照（取 taskNo/taskId/deviceCode）
     * @param callType     调用类型（STREAM/FILE/VIDEO_CLOUD/AI）
     * @param apiName      接口名
     * @param frameNo      帧号；非帧级调用传 FRAME_NO_NONE
     * @param attemptSeq   本次执行内的第几次尝试（从 1 开始，跨重试累加）
     * @param begin        调用开始时间
     * @param end          调用结束时间
     * @param success      是否成功
     * @param httpStatus   HTTP 状态码（可空）
     * @param errorMessage 错误文案（可空）
     */
    private void writeCall(FrameTask task, String callType, String apiName, Integer frameNo, int attemptSeq,
                           LocalDateTime begin, LocalDateTime end, boolean success,
                           Integer httpStatus, String errorMessage) {
        callLog.write(task.getTaskNo(), task.getId(), task.getDeviceCode(), frameNo,
                callType, apiName, attemptSeq,
                begin, end, success, httpStatus, errorMessage);
    }

    /**
     * 【方法职责】
     * 复用任务的取图入口：查可复用图片，命中则复用该图片单帧，未命中则降级拉流抽帧；
     * 两条路径互斥，不存在"命中后异常又继续拉流"的中间态。
     *
     * <p>【业务行为】
     * 1. 调 findReuseSource 查询复用源：命中（返回非 null）直接组装单帧复用清单；
     * 2. 未命中（返回 null，涵盖无候选与查询异常）写一条失败复用调用记录，再降级调 grab 走完整抽帧链路；
     * 3. 命中后读图/解码失败不降级、不回查其他候选，异常向上抛给 execute 收口成任务失败（码 6）并留全栈日志。
     * 复用是抽帧的优化分支，不是任务的必需前置；无命中不判失败，复用环节只在 b_frame_call_log 留痕。
     *
     * <p>【前置条件】
     * 1. 调用方（execute）保证任务类型为复用（task_type=2）且 task 非 null。
     * 2. 本方法不做额外校验；复用源筛选校验由 findReuseSource 及其 SQL 承担。
     *
     * <p>【后置条件】
     * 1. 命中：返回单帧复用清单（frameNo=1、reuse=true，图片字节与宽高来自已验证复用源）；
     * 2. 未命中：写入一条失败复用调用记录（写库失败不影响流程），并返回 grab 产出的抽帧清单；
     * 3. 命中后读图/解码失败：抛出异常，不返回复用清单、不写成功复用调用记录。
     *
     * <p>【异常语义】
     * 1. findReuseSource 抛出的 IOException 与 IllegalStateException 原样向上传播（命中后图片不可用）；
     * 2. grab 抛出的 FrameException（取址/拉流失败，失败码 1/2/6）原样向上传播。
     * 以上均由 execute 兜底收口成任务失败，本方法不捕获也不转换。
     *
     * <p>【副作用】
     * 1. 数据持久化：未命中时写一条 b_frame_call_log（复用未命中留痕，经调用日志服务写入，写失败只记 ERROR 不抛）；
     *    b_frame_grab_record 等由后续链路（grab/persist/saveRecord）写入，不在本方法。
     * 2. 状态变化：无（连续失败熔断记账等由 execute 在任务收口后处理）。
     * 3. 外部交互：未命中路径调用 grab（取址、拉流），命中路径不产生外部调用。
     * 4. 消息与任务：无；任务状态回写与上报由 execute 及上层负责。
     * 5. 文件及资源：命中路径只读本地图片（经 findReuseSource），未命中路径可能落盘由 grab/persist 完成。
     *
     * <p>【能力边界】
     * 本方法负责"查源—命中复用 / 未命中降级"的流程选择与留痕；不负责 SQL 筛选与读图解码验证（findReuseSource）、
     * 不负责拉流取帧细节（grab）、不负责任务终态回写与异常收口（execute）。
     *
     * @param task 复用任务快照，必填非 null；字段要求同 findReuseSource（deviceCode/algoConfigIds/taskNo/taskId 等）
     * @return 复用单帧清单 或 抽帧帧清单，不为 null
     * @throws IOException           命中复用源后图片读盘失败时原样抛出
     * @throws IllegalStateException 命中复用源后图片不存在、为空或解码失败时抛出
     * @throws FrameException        未命中降级抽帧时取址/拉流失败（失败码 1/2/6）
     */
    private List<GrabbedFrame> reuseOrGrab(FrameTask task) throws IOException {
        VerifiedReuseSource found = findReuseSource(task);
        if (found == null) {
            // 未命中（SQL 无记录或查询异常）：写失败留痕后降级拉流抽帧；不把未命中判成任务失败
            writeCall(task, FrameConstants.CALL_TYPE_FILE, "reuse", FrameConstants.FRAME_NO_NONE, 1,
                    LocalDateTime.now(), LocalDateTime.now(), false, null, "未匹配到可复用源");
            return grab(task);
        }
        return buildReuseFrame(task, found);
    }

    /**
     * 【方法职责】
     * 为当前复用任务查询一条可复用的历史帧级记录，并验证图片真实可读、可解码；
     * 命中返回已验证的复用源，无命中或查询异常返回 null，由调用方降级拉流抽帧。
     *
     * <p>【业务行为】
     * 1. 解析本任务算法清单（去空、去重）；清单为空表示与任何候选都无算法交集，不附加重叠条件。
     * 2. 单条 SQL 直查候选：设备编码一致、执行成功、所属任务行存在且未删除、图片仍在所属任务有效期内
     *    （抓帧时间 + 所属任务复用窗口 >= 当前时间，窗口缺失或 ≤0 视为该图不可复用）、所属任务算法与本任务无交集，
     *    按抓帧时间倒序取最近一条；不限制复用标记，复用产出的帧也可作复用源。
     * 3. SQL 命中后读图并解码验证：图片存在、非空且解得开才返回复用源。
     *
     * <p>【前置条件】
     * 1. 调用方（reuseOrGrab）仅在任务类型为复用（task_type=2）时调用本方法，并保证 task 非 null。
     * 2. task.deviceCode 为本次执行设备编码（必填）；task.algoConfigIds 可空/空白，表示本任务不调用算法。
     * 3. 本方法自行校验：task.algoConfigIds 为 null/空白时按空清单处理；候选记录的有效期与算法重叠由 SQL 判定。
     *
     * <p>【后置条件】
     * 1. 命中：返回的复用源包含原始记录与已验证的图片字节、宽高；已写一条成功复用调用记录（写失败不影响返回值）。
     * 2. 无命中（SQL 无记录）或查询异常：返回 null，不抛异常；查询异常时已写一条失败复用调用记录（写失败不影响流程）。
     * 3. 不修改任务快照与帧级记录等业务主数据；除调用日志外不写库。
     * 4. 命中后读图/解码失败：抛出异常，不写成功调用记录，不返回未完成的对象。
     *
     * <p>【异常语义】
     * 1. 数据库查询的 RuntimeException 在方法内捕获，转为返回 null（降级），同时写查询异常调用记录与 WARN 日志。
     * 2. imageStore.read 读盘失败时原样抛出 IOException，由 execute 兜底收口成任务失败（码 6）。
     * 3. 图片不存在/为空（read 返回 null 或空字节）或解码失败时抛出 IllegalStateException，
     *    同样由 execute 兜底收口成任务失败（码 6）；两种情况异常文案不同，便于排查缺图与坏图。
     *
     * <p>【副作用】
     * 1. 数据持久化：写入 b_frame_call_log（复用调用留痕：命中成功一条、查询异常一条；写库失败由调用日志服务吞掉，不影响流程）；不写其他表。
     * 2. 状态变化：无。
     * 3. 外部交互：无（不调用算法、不拉流、不取址）。
     * 4. 消息与任务：无。
     * 5. 文件及资源：只读本地图片文件（经 imageStore.read），不写文件。
     *
     * <p>【能力边界】
     * 本方法只负责"选源 + 读图 + 解码验证"；不负责降级拉流抽帧（reuseOrGrab 负责）、
     * 不负责复用帧清单组装（buildReuseFrame 负责）、不负责任务终态回写与异常收口（execute 负责）、
     * 不负责消息领取与位点提交（消费者负责）。
     *
     * @param task 当前复用任务快照，必填非 null；读取 deviceCode/algoConfigIds 作查询入参，
     *             taskNo/taskId/deviceCode 用于调用日志落库与异常文案；不使用 task.reuseWindowMinutes（有效期只看候选所属任务）
     * @return 命中时返回含原始记录、图片字节与宽高的 VerifiedReuseSource；SQL 无命中或查询异常时返回 null
     * @throws IOException           本地图片读盘失败（Files.readAllBytes 抛出）时原样抛出
     * @throws IllegalStateException 图片不存在、为空或解码失败时抛出
     */
    private VerifiedReuseSource findReuseSource(FrameTask task) throws IOException {
        // 本任务算法清单（b_ai_config 目录 ID 串）：null/空白视为空清单（不加重叠条件）；非空则去空、去重后交给 SQL 逐 id 过滤
        String algoCsv = task.getAlgoConfigIds();
        List<String> algoIds = algoCsv == null || algoCsv.isBlank()
                ? List.of()
                : new ArrayList<>(idSet(algoCsv));
        FrameGrabRecord source;
        try {
            // 有效期只看候选所属任务窗口：只传当前时间基准，本任务自身窗口不参与筛源
            source = grabRecordMapper.selectReuseSource(task.getDeviceCode(), LocalDateTime.now(), algoIds);
        } catch (RuntimeException e) {
            // 查询异常按未命中处理：留痕后降级抽帧，不把数据库抖动放大成任务失败
            log.warn("复用源查询异常，视为未命中 taskNo={} 原因={}", task.getTaskNo(), e.getMessage());
            writeCall(task, FrameConstants.CALL_TYPE_FILE, "reuse", FrameConstants.FRAME_NO_NONE, 1,
                    LocalDateTime.now(), LocalDateTime.now(), false, null, "复用源查询异常：" + e.getMessage());
            return null;
        }
        if (source == null) {
            // SQL 无命中：返回 null，由调用方写未命中留痕并降级拉流抽帧
            return null;
        }
        // SQL 全条件命中后做读图与解码验证：读盘失败（IOException）原样上抛；图片不存在/为空或解码失败抛 IllegalStateException。
        // 两种失败都不降级、不回查其他候选，由 execute 兜底收口成任务失败（码 6）并留全栈日志供排查。
        byte[] bytes = imageStore.read(source.getImageUrl());
        if (bytes == null || bytes.length == 0) {
            throw new IllegalStateException("复用图不存在或为空 taskNo=" + task.getTaskNo()
                    + " image=" + source.getImageUrl());
        }
        int[] size = decodeSize(bytes);
        if (size == null) {
            throw new IllegalStateException("复用图解码失败 taskNo=" + task.getTaskNo()
                    + " image=" + source.getImageUrl());
        }
        // 验证通过才写成功留痕再返回；调用日志写失败由调用日志服务吞掉，不影响复用结果
        writeCall(task, FrameConstants.CALL_TYPE_FILE, "reuse", FrameConstants.FRAME_NO_NONE, 1,
                LocalDateTime.now(), LocalDateTime.now(), true, null, null);
        return new VerifiedReuseSource(source, bytes, size);
    }

    /**
     * 用已验证的复用源构造单帧复用清单（frameNo=1，标记 reuse）。
     *
     * <p>图片字节与宽高在查找阶段已验证，这里纯内存组装不抛异常；复用命中的帧用源记录的
     * 图片时间作为 grab_time，反映图片本身的时效（复用窗口与展示都用它）。</p>
     *
     * @param task  当前复用任务
     * @param found 查到的复用源（已验证可解码）
     * @return 单帧清单（复用图只一帧）
     */
    private List<GrabbedFrame> buildReuseFrame(FrameTask task, VerifiedReuseSource found) {
        FrameGrabRecord source = found.record();
        GrabbedFrame frame = new GrabbedFrame();
        frame.frameNo = 1;
        frame.imageBytes = found.bytes();
        frame.width = found.size()[0];
        frame.height = found.size()[1];
        frame.relativePath = source.getImageUrl();
        frame.grabTime = source.getGrabTime() == null ? LocalDateTime.now() : source.getGrabTime();
        frame.reuse = true;
        frame.reuseOfRecordId = source.getId();
        frame.stageGrabMs = 0;
        List<GrabbedFrame> list = new ArrayList<>();
        list.add(frame);
        return list;
    }

    /**
     * 复用查询的命中结果：源记录 + 在查找阶段已验证可解码的图片字节与宽高。
     *
     * <p>把"查到"与"可用"绑定在一个载体上，调用方拿到它即无需再处理读图异常；
     * 不变量：record 非 null；bytes 为已读出的非空图片字节；size 为 {@code [宽, 高]} 两元素数组且均大于 0。</p>
     */
    private record VerifiedReuseSource(FrameGrabRecord record, byte[] bytes, int[] size) {
    }

    /**
     * 【方法职责】
     * 把逗号分隔的算法资产 ID 字符串解析为去空白、去重、跳过空片段的 ID 集合。
     *
     * <p>【业务行为】
     * 按英文逗号切分，逐项 trim：空白片段丢弃，非空片段放入集合；重复值只保留一个；非数字等异常片段原样保留。
     *
     * <p>【前置条件】
     * 调用方保证 csv 非 null（对 null/空白清单，调用方先按"无算法清单"处理，不调用本方法）；
     * 本方法不校验 null。
     *
     * <p>【后置条件】
     * 返回新的集合，不修改入参；输入只有逗号或空片段时返回空集合，不为 null。
     *
     * <p>【异常语义】
     * csv 为 null 时抛出 NullPointerException（调用方保证非 null）；其余输入不抛异常。
     *
     * <p>【副作用】
     * 无（纯内存解析，无日志、无 I/O、无状态变化）。
     *
     * <p>【能力边界】
     * 只做字符串解析，不做算法编号合法性校验，不负责查询；结果由调用方决定如何用于 SQL 过滤。
     *
     * @param csv 逗号分隔的算法资产 ID 字符串，必填且非 null，允许项前后空白与空片段
     * @return 去空白、去重后的 ID 集合，可能为空集合，不为 null
     */
    private Set<String> idSet(String csv) {
        Set<String> set = new HashSet<>();
        for (String part : csv.split(",")) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                set.add(trimmed);
            }
        }
        return set;
    }

    /**
     * 图片落盘并包装成 {@link GrabbedFrame}（只记相对路径，内存里不挂 Base64）。
     *
     * <p>目录结构 {@code yyyy/MM/dd/deviceCode/taskNo_frameNo.jpg} 是给运维查图和
     * 按天清理用的（{@code ImageCleanupService} 按创建时间 + 每行 image_keep_days 判断过期）。</p>
     *
     * <p>单帧落盘失败<b>不再直接抛</b>：已经解出来的其它帧不该跟着一起丢。
     * 失败的那一帧返回 {@code failures} 非空的载体，由 execute() 记账后再决定任务成败。</p>
     *
     * @param task      任务快照（deviceCode/taskNo 拼落盘路径）
     * @param raw       拉流解出的原始帧
     * @param streamUrl 本批帧的来源地址（落库用）
     * @return 已落盘帧清单；落盘失败的帧 failures 非空，由调用方记账
     */
    private List<GrabbedFrame> persist(FrameTask task, List<FrameGrabber.GrabbedFrame> raw, String streamUrl) {
        List<GrabbedFrame> frames = new ArrayList<>();
        LocalDateTime now = LocalDateTime.now();
        String day = now.format(DAY);
        for (FrameGrabber.GrabbedFrame source : raw) {
            String relative = day + "/" + safeSegment(task.getDeviceCode()) + "/" + task.getTaskNo() + "_" + source.getFrameNo() + ".jpg";
            LocalDateTime callBegin = LocalDateTime.now();
            try {
                imageStore.save(relative, source.getBytes());
            } catch (IOException e) {
                writeCall(task, "FILE", "save", source.getFrameNo(), 1,
                        callBegin, LocalDateTime.now(), false, null, "图片落盘失败：" + e.getMessage());
                GrabbedFrame failed = new GrabbedFrame();
                failed.frameNo = source.getFrameNo();
                failed.streamUrl = streamUrl;
                failed.grabTime = now;
                failed.stageGrabMs = source.getGrabCostMs();
                failed.stageDecodeMs = source.getDecodeCostMs();
                failed.stageEncodeMs = source.getEncodeCostMs();
                failed.failures = List.of("图片落盘失败：" + e.getMessage());
                frames.add(failed);
                continue;
            }
            writeCall(task, "FILE", "save", source.getFrameNo(), 1,
                    callBegin, LocalDateTime.now(), true, null, null);
            GrabbedFrame frame = new GrabbedFrame();
            frame.frameNo = source.getFrameNo();
            frame.imageBytes = source.getBytes();
            frame.width = source.getWidth();
            frame.height = source.getHeight();
            frame.relativePath = relative;
            frame.grabTime = now;
            frame.stageGrabMs = source.getGrabCostMs();
            frame.stageDecodeMs = source.getDecodeCostMs();
            frame.stageEncodeMs = source.getEncodeCostMs();
            frame.stagePushMs = 0;
            frame.streamUrl = streamUrl;
            frames.add(frame);
        }
        return frames;
    }

    /**
     * 每帧一行 {@code b_frame_grab_record}，返回主键（算法结果按这个主键回填）。
     *
     * <p>这里是"图片已经有了"的登记点：image_url 存相对路径、宽高、各阶段耗时、
     * 复用标记与保留天数都落库，控制面的图片列表和清理任务都从这张表出发。</p>
     *
     * @param task  任务快照（deviceId/deviceCode/streamType/keepDays 等登记列）
     * @param frame 已落盘的一帧
     * @return 抽帧记录主键（雪花 id，insert 后回填），算法结果按它回填
     */
    private Long saveRecord(FrameTask task, GrabbedFrame frame) {
        FrameGrabRecord record = new FrameGrabRecord();
        record.setTenantId(properties.getTenantId());
        record.setDeviceId(task.getDeviceId());
        record.setDeviceCode(task.getDeviceCode());
        record.setStreamUrl(truncate(frame.streamUrl, 500));
        record.setStreamType(task.getStreamType());
        record.setTaskNo(task.getTaskNo());
        record.setFrameNo(frame.frameNo);
        record.setImageUrl(truncate(frame.relativePath, 500));
        record.setImageWidth(frame.width);
        record.setImageHeight(frame.height);
        record.setGrabTime(frame.grabTime == null ? LocalDateTime.now() : frame.grabTime);
        record.setSuccess(1);
        record.setReuseHit(frame.reuse ? 1 : 0);
        record.setReuseOfRecordId(frame.reuseOfRecordId);
        record.setStageGrabMs(frame.stageGrabMs);
        record.setStageDecodeMs(frame.stageDecodeMs);
        record.setStageEncodeMs(frame.stageEncodeMs);
        record.setStagePushMs(frame.stagePushMs);
        // 保留天数随任务落进抽帧记录，清理按「本行 image_keep_days + create_time」判断过期
        record.setImageKeepDays(task.getImageKeepDays());
        record.setCreateTime(LocalDateTime.now());
        grabRecordMapper.insert(record);
        // 主键回填后才拿到 id（雪花由 MyBatis-Plus 生成）
        return record.getId();
    }


    /**
     * 留一行失败抽帧记录 {@code b_frame_grab_record(success=0)}。
     *
     * <p>为什么失败也要有行：控制面的图片列表与"抽帧成功率"都是按这张表统计的，
     * 只回写任务行的 fail_reason 会让控制面看到"任务失败但一条记录都没有"，
     * 既查不到是哪台设备、也统计不出失败量（本方法此前全仓无调用方）。</p>
     *
     * <p>调用点只有两个：一帧都没产出的整体失败、以及某帧落盘失败（逐帧调）。</p>
     *
     * @param task      任务快照（deviceId/deviceCode/taskNo 等登记列）
     * @param streamUrl 失败时用到的流地址（可能为 null：本次还没取到地址就失败了）
     * @param frameNo   失败帧号；整体失败写 {@link FrameConstants#FRAME_NO_FAILED}
     * @param reason    已经拼好的「码 中文：详情」，直接落 error_message
     */
    private void writeFailureRecord(FrameTask task, String streamUrl, int frameNo, String reason) {
        FrameGrabRecord record = new FrameGrabRecord();
        record.setTenantId(properties.getTenantId());
        record.setDeviceId(task.getDeviceId());
        record.setDeviceCode(task.getDeviceCode());
        record.setStreamType(task.getStreamType());
        record.setImageKeepDays(task.getImageKeepDays());
        record.setTaskNo(task.getTaskNo());
        record.setStreamUrl(truncate(streamUrl, 500));
        record.setFrameNo(frameNo);
        record.setGrabTime(LocalDateTime.now());
        record.setSuccess(0);
        record.setReuseHit(0);
        record.setErrorMessage(truncate(reason, 500));
        record.setCreateTime(LocalDateTime.now());
        try {
            grabRecordMapper.insert(record);
        } catch (RuntimeException e) {
            // 失败记录写不进去不能让整个任务再崩一次：已经失败的任务，行上还有 fail_reason 兜底
            log.error("写失败抽帧记录异常 taskNo={} frameNo={}", task.getTaskNo(), frameNo, e);
        }
    }


    /**
     * 任务结果结构化日志（一行 JSON，便于 grep 与日志平台切字段）。
     *
     * <p>和库里的记录是两条独立证据链：库里有列口径限制（比如 fail_reason 截断 500），
     * 日志这行是现场原样，排查时两边对得上就能确认"究竟是没执行还是执行了没写进去"。</p>
     *
     * @param taskNo     任务号
     * @param taskId     任务 id（可空）
     * @param status     终态（成功 3 / 失败 4）
     * @param failReason 失败文案（可空，成功不打印该字段）
     * @param costMs     总耗时
     * @param frameCount 产出帧数
     */
    private void logJson(String taskNo, Long taskId, int status, String failReason, long costMs, int frameCount) {
        StringBuilder sb = new StringBuilder(160);
        sb.append("{\"taskNo\":\"").append(taskNo).append('"')
                .append(",\"taskId\":").append(taskId)
                .append(",\"nodeCode\":\"").append(identity.nodeCode()).append('"')
                .append(",\"nodeName\":\"").append(identity.nodeName()).append('"')
                .append(",\"status\":").append(status)
                .append(",\"costMs\":").append(costMs)
                .append(",\"frames\":").append(frameCount);
        if (failReason != null) {
            sb.append(",\"failReason\":\"").append(failReason.replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
        }
        sb.append('}');
        log.info("task-result {}", sb);
    }

    /**
     * 【方法职责】
     * 从已读入内存的图片字节解码出图片宽高；无法解码时返回 null，由调用方决定失败处置。
     *
     * <p>【业务行为】
     * 用 ImageIO 读取标准格式字节流，成功返回 {@code [宽, 高]}；格式无法识别或解码过程读流出错均返回 null。
     *
     * <p>【前置条件】
     * 调用方保证 bytes 非空且长度大于 0（空字节由调用方先行判定为"图片不存在或为空"）。
     *
     * <p>【后置条件】
     * 不修改入参；无业务状态变化；返回 null 时不写库、不抛异常。
     *
     * <p>【异常语义】
     * 解码时的 IOException 在方法内捕获并记 WARN 日志，转换为返回 null，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。仅可能输出一条 WARN 日志。
     *
     * <p>【能力边界】
     * 只做尺寸解码，不读文件、不校验文件类型、不负责失败收口；解码失败后抛异常还是降级由调用方决定。
     *
     * @param bytes 图片原始字节，必填非 null 且长度大于 0
     * @return 可解码时返回 {@code [宽度, 高度]} 两元素数组；无法解码时返回 null
     */
    private int[] decodeSize(byte[] bytes) {
        try {
            BufferedImage image = ImageIO.read(new ByteArrayInputStream(bytes));
            return image == null ? null : new int[]{image.getWidth(), image.getHeight()};
        } catch (IOException e) {
            log.warn("解码复用图失败：{}", e.getMessage());
            return null;
        }
    }

    /** 路径段过滤：非 [A-Za-z0-9._-] 字符替换为下划线，防止设备编码被拼成目录穿越路径 */
    private String safeSegment(String value) {
        if (value == null || value.isBlank()) {
            return "unknown";
        }
        return value.replaceAll("[^A-Za-z0-9._-]", "_");
    }

    /** 文本截断到列宽上限，超长只留前缀，避免撑爆列 */
    private String truncate(String text, int max) {
        if (text == null) {
            return null;
        }
        return text.length() > max ? text.substring(0, max) : text;
    }

    /** 睡退避毫秒数；被中断只恢复中断标记不转异常，重试流程的中断由上层收尾 */
    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}