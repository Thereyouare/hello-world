package plus.fire.frame.modules.longconn.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.ai.model.AiFrameContext;
import plus.fire.frame.modules.ai.model.AiTaskContext;
import plus.fire.frame.modules.ai.service.AiInvokeService;
import plus.fire.frame.modules.capture.domain.entity.FrameGrabRecord;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;
import plus.fire.frame.modules.image.storage.IImageStore;
import plus.fire.frame.modules.longconn.domain.exception.BufferUnavailableException;
import plus.fire.frame.modules.longconn.domain.exception.StreamReadException;
import plus.fire.frame.modules.longconn.domain.frame.BufferedFrame;
import plus.fire.frame.modules.longconn.domain.frame.FrameResult;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.sampling.DeviceFrameBatch;
import plus.fire.frame.modules.longconn.domain.sampling.ExecutionStatus;
import plus.fire.frame.modules.longconn.domain.sampling.FrameExecution;
import plus.fire.frame.modules.longconn.domain.sampling.FrameProfile;
import plus.fire.frame.modules.longconn.domain.sampling.StrategyExecutionRequest;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;

import javax.imageio.IIOImage;
import javax.imageio.ImageIO;
import javax.imageio.ImageWriteParam;
import javax.imageio.ImageWriter;
import javax.imageio.stream.ImageOutputStream;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;

/**
 * 按需抽帧帧处理器：负责批次级的「取帧 → 编码 → 落盘」与帧级的「写帧记录 → 调算法」。
 *
 * <p>批次模型下一次取图服务同一节拍下的全部策略请求：{@link #capture(DeviceFrameBatch)}
 * 只为批次产出一份图片（文件名与批次号同源），{@link #dispatch(FrameExecution, FrameResult)}
 * 按封口后的策略快照逐条写 {@code b_frame_grab_record} 并触发算法调用；批次内某条策略失败
 * 不影响其他策略，也不改变本次取图与落盘成功的事实。</p>
 *
 * <p>边界：本类不写 {@code b_frame_task}（任务行收口由 RuntimeManager 负责），不管理会话
 * 生命周期与规则状态（失效后由 RuntimeManager 重连），帧号在请求创建时已预留、本类不回写。</p>
 */
@Slf4j
@Component
public class FrameProcessor {

    /** 落盘目录按天分桶，与短连接抽帧保持同一规则（{root}/{yyyy}/{MM}/{dd}/...） */
    private static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("yyyy/MM/dd");

    private final FrameProperties properties;
    private final RuntimeRegistry registry;
    private final VideoSessionManager sessionManager;
    private final IImageStore imageStore;
    private final FrameGrabRecordMapper grabRecordMapper;
    private final CallLogService callLogService;
    private final AiInvokeService aiInvokeService;
    private final NodeIdentityHolder identity;

    /**
     * 【方法职责】
     * 注入帧处理器所需的配置、运行实例索引、会话管理、图片存储、记录写入、调用流水、算法调用与节点身份依赖。
     *
     * <p>【业务行为】
     * 仅保存依赖引用，构造阶段不执行抽帧或外部调用。
     *
     * <p>【前置条件】
     * 调用方必须提供非空依赖实例；本方法不校验。
     *
     * <p>【后置条件】
     * 对象可被并发复用于多次批次取图与分发处理。
     *
     * <p>【异常语义】
     * 不抛出业务异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只做依赖装配，不负责调度节拍、会话重建与任务结果回写。
     *
     * @param properties       节点配置（租户编号等），必填
     * @param registry         设备运行实例索引，必填
     * @param sessionManager   视频会话管理器，必填
     * @param imageStore       图片存储，必填
     * @param grabRecordMapper 帧记录 Mapper，必填
     * @param callLogService   接口调用流水服务，必填
     * @param aiInvokeService  算法调用服务，必填
     * @param identity         节点身份持有器，必填
     */
    public FrameProcessor(FrameProperties properties, RuntimeRegistry registry,
                          VideoSessionManager sessionManager, IImageStore imageStore,
                          FrameGrabRecordMapper grabRecordMapper, CallLogService callLogService,
                          AiInvokeService aiInvokeService, NodeIdentityHolder identity) {
        this.properties = properties;
        this.registry = registry;
        this.sessionManager = sessionManager;
        this.imageStore = imageStore;
        this.grabRecordMapper = grabRecordMapper;
        this.callLogService = callLogService;
        this.aiInvokeService = aiInvokeService;
        this.identity = identity;
    }

    /**
     * 【方法职责】
     * 为一个待执行批次取最新一帧、按批次帧规格编码并落盘，产出批次结果。
     *
     * <p>【业务行为】
     * 校验运行实例与会话可用后，按主任务读超时从当前会话按需取帧；取图失败按异常性质决定是否
     * 失效会话（单次转换失败与取图超时不动会话，读流中断才失效），随后统一留失败记录并收口批次；
     * 取图成功则编码落盘、写一条 FILE 调用流水（批次级、非帧级 frameNo=-1）并返回批次结果。
     *
     * <p>【前置条件】
     * 批次已注册至少一条策略请求且主任务参数完整；协调器保证批次处于 WAITING_CAPTURE/CAPTURING 状态。
     *
     * <p>【后置条件】
     * 成功返回批次结果（图片已落盘、FILE 流水已写）；失败返回 null 且批次状态与失败留痕均已写好，
     * 协调器无需再补失败处理。
     *
     * <p>【异常语义】
     * 所有异常都在本方法内收口为失败结果，不向协调器抛出。
     *
     * <p>【副作用】
     * 数据持久化：可能写 b_frame_call_log（FILE 流水）与失败帧记录。状态变化：失败时置批次 FAILED，
     * 读流中断时失效当前会话代次。外部交互：读取视频会话缓冲帧。文件及资源：落盘一张 JPEG。
     *
     * <p>【能力边界】
     * 不封口批次、不派发策略、不写任务行；会话重建由 RuntimeManager 管理。
     *
     * @param batch 待执行批次，必填且非 null
     * @return 批次结果；返回 null 表示批次已在内部收口为失败
     */
    public FrameResult capture(DeviceFrameBatch batch) {
        String deviceCode = batch.getDeviceCode();
        FrameTask primary = batch.primaryTask();
        if (primary == null) {
            // 空批不可能到达这里（协调器只调度有请求的批次），防御性收口
            batch.markFailed("批次缺少任务参数");
            return null;
        }

        // 设备实例不存在或已关闭时，本次取图已没有归属对象，直接收口失败
        DeviceRuntime runtime = registry.get(deviceCode);
        if (runtime == null || runtime.isClosed()) {
            batch.markFailed("设备运行实例已关闭");
            return null;
        }

        // 读取者不存在或已停止说明视频会话不可用；这是会话级失败而非调度跳过，重连由 RuntimeManager 按 rebuild 间隔管理
        StreamIngestion ingestion = sessionManager.ingestion(deviceCode);
        if (ingestion == null || !ingestion.isRunning()) {
            batch.markFailed("视频会话不可用");
            writeFailureRecords(batch.requestsSnapshot(), deviceCode, "视频会话不可用");
            return null;
        }

        // 代次在取图前读取：本次产出归属当时真实提供帧数据的会话，供追溯而非准入判断
        int generation = sessionManager.currentGeneration(deviceCode);

        // 先按主任务读超时取图；读流中断说明当前会话已断，失效当前代次让下一轮重建会话，而不是在本次执行内反复重试
        BufferedFrame frame;
        long grabStartNs = System.nanoTime();
        try {
            long timeoutMs = Math.max(1, primary.getReadTimeoutSeconds()) * 1000L;
            frame = ingestion.captureFrame(timeoutMs);
        } catch (StreamReadException e) {
            // 单次图片转换失败（读取线程仍在供帧）不失效会话；其余读流异常说明会话已断
            if (e.getMessage() == null || !e.getMessage().contains(StreamIngestion.CAPTURE_FAILED_CODE)) {
                sessionManager.invalidate(deviceCode, sessionManager.currentGeneration(deviceCode));
            }
            batch.markFailed("取图失败：" + brief(e));
            writeFailureRecords(batch.requestsSnapshot(), deviceCode, "取图失败：" + brief(e));
            return null;
        } catch (BufferUnavailableException e) {
            // 取图超时但读取线程仍在运行：会话健康，只是本批等不到帧，不失效会话
            batch.markFailed("取图失败：" + brief(e));
            writeFailureRecords(batch.requestsSnapshot(), deviceCode, "取图失败：" + brief(e));
            return null;
        } catch (RuntimeException e) {
            log.warn("长连接取图失败 deviceCode={} reason={}", deviceCode, brief(e));
            sessionManager.invalidate(deviceCode, sessionManager.currentGeneration(deviceCode));
            batch.markFailed("取图失败：" + brief(e));
            writeFailureRecords(batch.requestsSnapshot(), deviceCode, "取图失败：" + brief(e));
            return null;
        }
        long grabMs = (System.nanoTime() - grabStartNs) / 1_000_000L;

        // 编码失败发生在取图之后、落盘之前；此时尚未产生任何新图片，但读取线程仍在供帧，不动会话
        EncodedFrame encoded;
        try {
            encoded = encode(frame.image(), batch.getFrameProfile());
        } catch (RuntimeException e) {
            log.warn("长连接取图编码失败 deviceCode={} reason={}", deviceCode, brief(e));
            batch.markFailed("图片编码失败：" + brief(e));
            writeFailureRecords(batch.requestsSnapshot(), deviceCode, "图片编码失败：" + brief(e));
            return null;
        }

        // 路径取批次号，保证同节拍合并取图共用一张图片；图片先落盘，后续帧记录与算法调用都引用这个相对路径
        LocalDateTime grabTime = LocalDateTime.now();
        String relative = grabTime.format(DAY) + "/" + safeSegment(deviceCode) + "/" + batch.getBatchId() + ".jpg";
        LocalDateTime saveBegin = LocalDateTime.now();
        try {
            imageStore.save(relative, encoded.bytes);
        } catch (IOException | RuntimeException e) {
            log.warn("长连接图片落盘失败 deviceCode={} reason={}", deviceCode, brief(e));
            callLogService.write(primary.getTaskNo(), primary.getId(), deviceCode, -1,
                    FrameConstants.CALL_TYPE_FILE, "save", 1, saveBegin, LocalDateTime.now(),
                    false, null, "图片落盘失败：" + brief(e));
            batch.markFailed("图片落盘失败：" + brief(e));
            writeFailureRecords(batch.requestsSnapshot(), deviceCode, "图片落盘失败：" + brief(e));
            return null;
        }
        LocalDateTime saveEnd = LocalDateTime.now();
        // 保存流水在落盘成功后立即写入；一次落盘服务整批策略，属非帧级调用（frameNo=-1）
        callLogService.write(primary.getTaskNo(), primary.getId(), deviceCode, -1,
                FrameConstants.CALL_TYPE_FILE, "save", 1, saveBegin, saveEnd, true, null, null);

        // 一次取图只产出一个执行结果，供所有同节拍策略复用图片与耗时
        return new FrameResult(batch.getBatchId(), deviceCode, relative, encoded.bytes,
                encoded.width, encoded.height, grabTime, grabMs, encoded.encodeMs, generation);
    }

    /**
     * 【方法职责】
     * 按封口后的策略快照分发一次批次结果：逐条写帧记录并触发算法调用。
     *
     * <p>【业务行为】
     * 先把执行置为处理中，再遍历执行携带的策略快照：每条策略写一行成功帧记录（图片、尺寸、耗时
     * 等取自批次结果），写库成功后触发该策略配置的算法调用；单条写库失败只记错误并继续下一条。
     * 全部处理完后统一标记完成。
     *
     * <p>【前置条件】
     * 执行对象由协调器经 {@code fromSealedBatch} 构造，策略快照非空；结果对象非 null。
     *
     * <p>【后置条件】
     * 执行状态收口为 COMPLETED；每条策略要么留下成功帧记录并已触发算法，要么留下写库失败日志。
     *
     * <p>【异常语义】
     * 单条策略的写库与算法异常都在本方法内消化，不向派发线程抛出。
     *
     * <p>【副作用】
     * 数据持久化：写 b_frame_grab_record（每策略一行）、经算法服务写 b_ai_call_log 并回填 ai_* 列。
     * 状态变化：执行状态 PROCESSING → COMPLETED。
     *
     * <p>【能力边界】
     * 不写任务行、不递增帧号（帧号已在请求创建时预留）、不负责批次状态流转。
     *
     * @param execution 封口批次派生的执行对象，必填且非 null
     * @param result    批次取帧结果，必填且非 null
     */
    public void dispatch(FrameExecution execution, FrameResult result) {
        // 先置处理中，后续所有分支都必须收口为完成，避免派发侧看到悬挂的待分发状态
        execution.markStatus(ExecutionStatus.PROCESSING);
        String deviceCode = execution.getDeviceCode();
        String relative = execution.getImageRelativePath();

        // 遍历封口后的策略快照，为每条策略写入独立帧记录；帧号已在请求创建时预留，单条写库失败只跳过该策略
        for (FrameExecution.StrategySnapshot snapshot : execution.getStrategies()) {
            FrameTask task = snapshot.task();
            FrameGrabRecord record = buildRecord(task, relative, snapshot.frameNo(), result);
            try {
                grabRecordMapper.insert(record);
            } catch (RuntimeException e) {
                log.error("长连接帧记录写入失败 taskNo={} deviceCode={}", task.getTaskNo(), deviceCode, e);
                continue;
            }
            // 帧记录写入成功并拿到主键后才触发算法回填，避免算法写回关联到不存在的记录
            invokeAi(snapshot, task, snapshot.frameNo(), relative, result.imageBytes(),
                    result.grabTime(), record.getId());
        }
        // 所有策略处理完后统一标记完成；单条策略写失败或算法异常不改变本次取图与落盘成功的事实
        execution.markStatus(ExecutionStatus.COMPLETED);
    }

    /**
     * 【方法职责】
     * 为一批策略请求写入失败帧记录，记录取图、编码或落盘失败的证据。
     *
     * <p>【业务行为】
     * 把失败码与说明拼成不超过 500 字符的失败原因，再遍历策略请求列表，只对当前仍生效的规则
     * 按其预留帧号写入一条成功标记为 0、不带图片路径的帧记录；单条写库失败只记告警并继续。
     *
     * <p>【前置条件】
     * 请求列表可为空（直接返回）；设备编码必填。
     *
     * <p>【后置条件】
     * 仍生效规则的每个请求各多一行失败帧记录（或一条写库失败告警日志）。
     *
     * <p>【异常语义】
     * 写库异常在本方法内消化，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：写 b_frame_grab_record（失败行）。状态变化：无。
     *
     * <p>【能力边界】
     * 只留失败证据，不判定失败原因、不触发重试、不写任务行。
     *
     * @param requests  策略请求列表，可空
     * @param deviceCode 设备编码，必填
     * @param detail    失败详情，必填且非 null，会与失败码拼接后截断到 500 字符
     */
    public void writeFailureRecords(List<StrategyExecutionRequest> requests, String deviceCode, String detail) {
        if (requests == null || requests.isEmpty()) {
            return;
        }
        String reason = truncate(FrameConstants.failReason(FrameConstants.FAIL_PROCESS_ERROR, detail), 500);
        String streamUrl = truncate(sessionUrl(deviceCode), 500);
        for (StrategyExecutionRequest request : requests) {
            // 规则在留痕前被移除或停用时不再补记录，与成功路径的封口复核口径一致
            if (registry.activeRule(deviceCode, request.getRuleId()) == null) {
                continue;
            }
            FrameTask task = request.getTask();
            FrameGrabRecord record = new FrameGrabRecord();
            record.setTenantId(properties.getTenantId());
            record.setDeviceId(task.getDeviceId());
            record.setDeviceCode(deviceCode);
            record.setStreamUrl(streamUrl);
            record.setStreamType(task.getStreamType());
            record.setTaskNo(task.getTaskNo());
            // 失败留痕用预留帧号：失败不回收，帧号空洞可接受
            record.setFrameNo(request.getFrameNo());
            record.setGrabTime(LocalDateTime.now());
            record.setSuccess(0);
            record.setErrorMessage(reason);
            record.setReuseHit(0);
            record.setImageKeepDays(task.getImageKeepDays());
            record.setCreateTime(LocalDateTime.now());
            try {
                grabRecordMapper.insert(record);
            } catch (RuntimeException e) {
                log.warn("长连接失败帧记录写入失败 taskNo={}：{}", task.getTaskNo(), e.getMessage());
            }
        }
    }

    /**
     * 【方法职责】
     * 按任务与批次结果构造一条成功帧记录，供写入 {@code b_frame_grab_record}。
     *
     * <p>【业务行为】
     * 填充租户、设备、流地址与流类型、任务号、预留帧号、相对图片路径、图片尺寸、取帧时间、
     * 成功标记、抽帧与编码耗时等字段；流地址与路径截断到 500 字符，耗时以毫秒计并限制在整型范围，
     * 解码与推流耗时固定为 0，复用命中固定为 0。
     *
     * <p>【前置条件】
     * 任务、路径与结果对象非空；帧号为请求创建时预留的正数。
     *
     * <p>【后置条件】
     * 返回已填充完整、尚未写库的帧记录。
     *
     * <p>【异常语义】
     * 不主动抛出异常。
     *
     * <p>【副作用】
     * 无（写库由调用方完成）。
     *
     * <p>【能力边界】
     * 只组装字段，不写库、不调算法。
     *
     * @param task    策略对应的任务快照，必填且非 null
     * @param relative 批次图片相对路径，必填且非 null
     * @param frameNo  预留帧号，正数
     * @param result   批次取帧结果，必填且非 null
     * @return 已填充的帧记录
     */
    private FrameGrabRecord buildRecord(FrameTask task, String relative, int frameNo, FrameResult result) {
        FrameGrabRecord record = new FrameGrabRecord();
        record.setTenantId(properties.getTenantId());
        record.setDeviceId(task.getDeviceId());
        record.setDeviceCode(task.getDeviceCode());
        record.setStreamUrl(truncate(sessionUrl(task.getDeviceCode()), 500));
        record.setStreamType(task.getStreamType());
        record.setTaskNo(task.getTaskNo());
        record.setFrameNo(frameNo);
        record.setImageUrl(truncate(relative, 500));
        record.setImageWidth(result.width());
        record.setImageHeight(result.height());
        record.setGrabTime(result.grabTime());
        record.setSuccess(1);
        record.setReuseHit(0);
        record.setStageGrabMs((int) Math.min(result.grabMs(), Integer.MAX_VALUE));
        record.setStageDecodeMs(0);
        record.setStageEncodeMs((int) Math.min(result.encodeMs(), Integer.MAX_VALUE));
        record.setStagePushMs(0);
        record.setImageKeepDays(task.getImageKeepDays());
        record.setCreateTime(LocalDateTime.now());
        return record;
    }

    /**
     * 【方法职责】
     * 为一条成功帧记录触发该策略配置的算法调用。
     *
     * <p>【业务行为】
     * 算法清单为空时直接返回；否则从策略快照的信封密钥取 appKeys，组装任务级与帧级算法现场后
     * 委托算法服务按清单逐个调用并回填记录；调用异常只记告警，不影响帧记录已落盘的事实。
     *
     * <p>【前置条件】
     * 帧记录已写库成功并拿到主键。
     *
     * <p>【后置条件】
     * 算法清单非空时 b_ai_call_log 多行、记录的 ai_* 列被回填（或留下算法调用告警日志）。
     *
     * <p>【异常语义】
     * 所有运行时异常都在本方法内消化，不向上抛出。
     *
     * <p>【副作用】
     * 数据持久化：经算法服务写 b_ai_call_log 并回填 ai_* 列。外部交互：调用控制面算法网关。
     *
     * <p>【能力边界】
     * 只组装现场并委托调用，不解析算法结果、不直连第三方算法平台。
     *
     * @param snapshot  策略快照（含算法清单与信封密钥），必填且非 null
     * @param task      策略对应的任务快照，必填且非 null
     * @param frameNo   预留帧号
     * @param relative  批次图片相对路径
     * @param imageBytes 批次图片字节
     * @param grabTime  取帧时间
     * @param recordId  帧记录主键
     */
    private void invokeAi(FrameExecution.StrategySnapshot snapshot, FrameTask task, int frameNo,
                          String relative, byte[] imageBytes, LocalDateTime grabTime, Long recordId) {
        if (snapshot.algorithms().isEmpty()) {
            return;
        }
        Map<String, String> appKeys = snapshot.envelope() == null || snapshot.envelope().getSecrets() == null
                || snapshot.envelope().getSecrets().getAppKeys() == null
                ? Map.of() : snapshot.envelope().getSecrets().getAppKeys();
        AiTaskContext aiTask = new AiTaskContext(task.getTaskNo(), task.getId(), task.getDeviceId(),
                task.getDeviceName(), task.getDeviceCode(), identity.nodeName(), properties.getTenantId(),
                task.getAlgoConfigIds(), task.getAiConnectTimeoutSeconds(), appKeys);
        try {
            aiInvokeService.invokeFrame(aiTask, new AiFrameContext(frameNo, imageBytes, relative, grabTime),
                    recordId, snapshot.algorithms());
        } catch (RuntimeException e) {
            log.warn("长连接算法调用异常 taskNo={} frameNo={}：{}", task.getTaskNo(), frameNo, e.getMessage());
        }
    }

    /**
     * 【方法职责】
     * 读取设备当前会话的流地址，用于写入帧记录的流地址列。
     *
     * <p>【业务行为】
     * 设备无会话时返回 null；否则返回会话流信息中的地址。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不主动抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读会话流地址；日志与记录侧需自行截断，不在流地址中暴露完整凭据。
     *
     * @param deviceCode 设备编码
     * @return 当前会话流地址；无会话时返回 null
     */
    private String sessionUrl(String deviceCode) {
        return sessionManager.session(deviceCode) == null ? null : sessionManager.session(deviceCode).getStreamInfo().url();
    }

    /**
     * 【类职责】
     * 一次编码结果的值对象：携带 JPEG 字节、输出图片宽高与编码耗时。
     *
     * <p>能力边界：只承载本次编码结果，不持有原始图片。</p>
     *
     * @param bytes    JPEG 编码后的字节
     * @param width    编码后图片宽度（像素）
     * @param height   编码后图片高度（像素）
     * @param encodeMs 编码与缩放总耗时（毫秒）
     */
    private record EncodedFrame(byte[] bytes, int width, int height, long encodeMs) {
    }

    /**
     * 【方法职责】
     * 按帧规格把解码图缩放并编码为 JPEG 字节。
     *
     * <p>【业务行为】
     * 先按规格宽高缩放（宽或高非正数时保持原图），把质量参数收敛到 1 至 100，再用 JPEG 编码器以显式压缩质量写出字节数组，
     * 最后记录从开始到编码完成的毫秒耗时。
     *
     * <p>【前置条件】
     * 调用方需传入非空图片与非空帧规格；图片尺寸应大于 0。
     *
     * <p>【后置条件】
     * 返回的字节为非空 JPEG 内容，宽高与缩放后的图片一致，编码器资源已释放。
     *
     * <p>【异常语义】
     * JPEG 写出过程中出现 IO 异常时转换为 {@link IllegalStateException} 向上抛出；
     * 图片或规格为空引发的运行时异常不被捕获。
     *
     * <p>【副作用】
     * 文件及资源：分配缩放图片与字节缓冲区，释放 JPEG 写出器与输出流。
     *
     * <p>【能力边界】
     * 只负责缩放与 JPEG 编码，不负责落盘与算法调用。
     *
     * @param image   待编码图片，必填且非 null
     * @param profile 帧规格，必填且非 null；宽或高非正数时不缩放，质量超出 1~100 时会被收敛到边界
     * @return 编码结果，非 null，含 JPEG 字节与输出尺寸
     * @throws IllegalStateException JPEG 写出发生 IO 异常时抛出
     */
    private static EncodedFrame encode(BufferedImage image, FrameProfile profile) {
        long start = System.nanoTime();
        BufferedImage out = scale(image, profile.width(), profile.height());
        int quality = Math.max(1, Math.min(100, profile.imageQuality()));
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ImageWriter writer = ImageIO.getImageWritersByFormatName("jpg").next();
        try (ImageOutputStream ios = ImageIO.createImageOutputStream(baos)) {
            ImageWriteParam param = writer.getDefaultWriteParam();
            param.setCompressionMode(ImageWriteParam.MODE_EXPLICIT);
            param.setCompressionQuality(quality / 100f);
            writer.setOutput(ios);
            writer.write(null, new IIOImage(out, null, null), param);
        } catch (IOException e) {
            throw new IllegalStateException("JPEG 编码失败：" + e.getMessage(), e);
        } finally {
            writer.dispose();
        }
        long encodeMs = (System.nanoTime() - start) / 1_000_000L;
        return new EncodedFrame(baos.toByteArray(), out.getWidth(), out.getHeight(), encodeMs);
    }

    /**
     * 【方法职责】
     * 按目标宽高缩放图片，规格未指定或尺寸已匹配时跳过缩放。
     *
     * <p>【业务行为】
     * 任一目标值非正数时直接返回原图引用；原图尺寸已与目标一致时同样返回原图；
     * 否则以 TYPE_INT_RGB 新建目标图并用双线性插值绘制。
     *
     * <p>【前置条件】
     * 调用方需传入非空源图；目标宽高可为 0（不缩放）。
     *
     * <p>【后置条件】
     * 需要缩放时返回新图片且绘图上下文已释放；不需要缩放时返回同一源图引用，源图不被修改。
     *
     * <p>【异常语义】
     * 不主动抛出异常；源图为 null 时抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 文件及资源：需要缩放时分配新图片缓冲并释放绘图上下文。
     *
     * <p>【能力边界】
     * 只做尺寸缩放，不做裁剪、旋转与格式编码。
     *
     * @param src          源图片，必填且非 null
     * @param targetWidth  目标宽度（像素），非正数时不缩放
     * @param targetHeight 目标高度（像素），非正数时不缩放
     * @return 缩放后的图片；不缩放时返回原图引用
     */
    private static BufferedImage scale(BufferedImage src, int targetWidth, int targetHeight) {
        if (targetWidth <= 0 || targetHeight <= 0) {
            return src;
        }
        if (src.getWidth() == targetWidth && src.getHeight() == targetHeight) {
            return src;
        }
        BufferedImage dst = new BufferedImage(targetWidth, targetHeight, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = dst.createGraphics();
        try {
            g.setRenderingHint(RenderingHints.KEY_INTERPOLATION, RenderingHints.VALUE_INTERPOLATION_BILINEAR);
            g.drawImage(src, 0, 0, targetWidth, targetHeight, null);
        } finally {
            g.dispose();
        }
        return dst;
    }

    /**
     * 【方法职责】
     * 把设备编码清洗为可安全拼入相对图片路径的片段。
     *
     * <p>【业务行为】
     * 值为 null 返回固定片段“unknown”；否则把非字母、数字、点、下划线、连字符的字符替换为下划线，
     * 替换后为空同样回退为“unknown”。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改入参，返回非空片段。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只做字符白名单替换，不负责路径越界校验与目录创建。
     *
     * @param value 原始设备编码，可为 null
     * @return 清洗后的非空路径片段
     */
    private static String safeSegment(String value) {
        if (value == null) {
            return "unknown";
        }
        String cleaned = value.replaceAll("[^A-Za-z0-9._-]", "_");
        return cleaned.isEmpty() ? "unknown" : cleaned;
    }

    /**
     * 【方法职责】
     * 把文本截断到指定长度，用于记录字段的长度约束。
     *
     * <p>【业务行为】
     * 值为 null 或长度不超过上限时原样返回，否则截取前 max 个字符。
     *
     * <p>【前置条件】
     * 调用方需传入非负的 max；value 可空。
     *
     * <p>【后置条件】
     * 不修改入参，返回长度不超过 max 的文本或 null。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只做字符截断，不做内容过滤与脱敏。
     *
     * @param value 待截断文本，可为 null
     * @param max   最大允许长度，应为非负数
     * @return 截断后的文本；value 为 null 时返回 null
     */
    private static String truncate(String value, int max) {
        if (value == null || value.length() <= max) {
            return value;
        }
        return value.substring(0, max);
    }

    /**
     * 【方法职责】
     * 把异常压缩为不超过 200 字符的简短原因文本，用于失败原因与日志。
     *
     * <p>【业务行为】
     * 异常消息为 null 时返回异常类简单名；消息超长时截取前 200 个字符。
     *
     * <p>【前置条件】
     * 调用方需传入非空异常对象。
     *
     * <p>【后置条件】
     * 不修改异常对象，返回非空简短文本。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只做文本压缩，不做脱敏（调用方需保证异常消息不含密钥类敏感信息）。
     *
     * @param e 异常对象，必填且非 null
     * @return 非空的简短原因文本
     */
    private static String brief(Throwable e) {
        String msg = e.getMessage();
        if (msg == null) {
            return e.getClass().getSimpleName();
        }
        return msg.length() > 200 ? msg.substring(0, 200) : msg;
    }
}
