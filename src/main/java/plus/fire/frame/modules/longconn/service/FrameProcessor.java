package plus.fire.frame.modules.longconn.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.ai.model.AiFrameContext;
import plus.fire.frame.modules.ai.model.AiTaskContext;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.ai.service.AiInvokeService;
import plus.fire.frame.modules.capture.domain.entity.FrameGrabRecord;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;
import plus.fire.frame.modules.image.storage.IImageStore;
import plus.fire.frame.modules.longconn.domain.frame.BufferedFrame;
import plus.fire.frame.modules.longconn.domain.frame.FrameResult;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.sampling.ExecutionStatus;
import plus.fire.frame.modules.longconn.domain.sampling.FrameExecution;
import plus.fire.frame.modules.longconn.domain.sampling.FrameProfile;
import plus.fire.frame.modules.longconn.domain.sampling.SamplingRule;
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
 * 【类职责】
 * 帧处理器：执行一次已经合并好的取图，完成缩放编码、图片落盘、帧记录写入与算法调用。
 *
 * <p>只处理一个 {@link FrameExecution}，不连接流、不管理调度；图片参数取执行内最密集规则，
 * 算法清单取各规则自己的配置。规则在执行过程中被移除或停用时，该规则不再产出帧记录。</p>
 *
 * <p>能力边界：不负责会话建立与失效后的重连决策（取图失败时只请求失效当前代次），
 * 也不负责调度节拍推进与任务终态收口。</p>
 */
@Slf4j
@Component
public class FrameProcessor {

    private static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("yyyy/MM/dd");
    private static final int DEFAULT_IMAGE_QUALITY = 80;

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
     * 对象可被并发复用于多次帧执行处理。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只完成依赖装配，不拥有线程与调度。
     *
     * @param properties        帧服务配置，必填且非 null；用于租户标识与节点名称等
     * @param registry          运行实例索引，必填且非 null
     * @param sessionManager    视频会话管理器，必填且非 null
     * @param imageStore        本地图片存储，必填且非 null
     * @param grabRecordMapper  抽帧记录 Mapper，必填且非 null
     * @param callLogService    接口调用流水服务，必填且非 null
     * @param aiInvokeService   算法调用服务，必填且非 null
     * @param identity          节点身份持有者，必填且非 null
     */
    public FrameProcessor(FrameProperties properties,
                          RuntimeRegistry registry,
                          VideoSessionManager sessionManager,
                          IImageStore imageStore,
                          FrameGrabRecordMapper grabRecordMapper,
                          CallLogService callLogService,
                          AiInvokeService aiInvokeService,
                          NodeIdentityHolder identity) {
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
     * 执行一次帧执行：从当前会话取最新帧、按主规则参数编码并落盘，再为每条仍生效的规则写帧记录并调用算法。
     *
     * <p>【业务行为】
     * 先把执行状态置为处理中，依次校验设备运行实例存在且未关闭、视频会话读取者可用、执行所依据的连接代次仍是当前代次、
     * 主规则仍生效；任一校验不通过则标记跳过或失败并返回。校验通过后等待取帧，取图失败会失效当前会话代次并标记失败；
     * 随后按主规则帧规格缩放编码，编码或落盘失败会为仍生效的规则写失败帧记录并标记失败。落盘成功后写一条文件保存调用流水，
     * 再逐条仍生效的规则写成功帧记录、递增任务帧号并调用算法；单条记录写库失败只记错误并跳过该规则的算法调用。
     * 全部处理完成后标记执行为已完成。
     *
     * <p>【前置条件】
     * 调用方必须传入由调度器创建的完整执行对象（规则列表非空，且已按最密集规则排序）；同一设备的执行互斥由协调器保证。
     *
     * <p>【后置条件】
     * 成功路径下图片已落盘、调用流水已写入、每条生效规则各有一条成功帧记录（写库失败除外）、已触发算法调用、执行状态为完成；
     * 跳过路径下不落盘、不写记录；失败路径下可能写入失败帧记录并设置失败原因，执行状态为失败。
     *
     * <p>【异常语义】
     * 取图、编码、落盘失败都在本方法内转换成执行失败并返回，不向调用方抛出；
     * 帧记录写库异常在方法内记录日志后继续处理其他规则；算法调用异常在方法内记录日志后继续。
     *
     * <p>【副作用】
     * 数据持久化：写入本地图片文件、写入 {@code b_frame_grab_record} 帧记录、写入 {@code b_frame_call_log} 文件保存流水，
     * 算法调用链路会回写帧记录算法列并写算法调用日志。状态变化：修改执行状态、失败原因，递增规则帧号，取图失败时会话被失效。
     * 外部交互：调用流读取者取帧、调用算法网关。消息与任务：无。
     * 文件及资源：写入图片文件。
     *
     * <p>【能力边界】
     * 本方法负责一次执行的取帧到算法调用，不负责调度节拍、会话重建与任务结果回写（11 列回写由上层收口）。
     *
     * @param execution 待执行的帧执行对象，必填且非 null；其规则快照列表必须非空，且第一条为最密集规则
     */
    public void process(FrameExecution execution) {
        // 先把执行置为处理中，后续所有分支都必须收口为跳过、失败或完成，避免调度侧看到悬挂的待执行状态。
        execution.markStatus(ExecutionStatus.PROCESSING);
        String deviceCode = execution.getDeviceCode();

        // 设备实例不存在或已关闭时，本次执行已没有归属对象，直接跳过且不产生图片、记录或算法副作用。
        DeviceRuntime runtime = registry.get(deviceCode);
        if (runtime == null || runtime.isClosed()) {
            execution.markStatus(ExecutionStatus.SKIPPED);
            return;
        }

        // 读取者不存在或已停止说明视频会话不可用；这是会话级失败而非调度跳过，需要留下失败原因交给上层收口。
        StreamIngestion ingestion = sessionManager.ingestion(deviceCode);
        if (ingestion == null || !ingestion.isRunning()) {
            execution.markFailed("视频会话不可用");
            return;
        }
        int generation = execution.getSessionGeneration();
        // 执行携带的代次与当前代次不一致，说明调度后已发生重连或会话重建，旧代次不能再取图，按过期跳过处理。
        if (generation > 0 && generation != sessionManager.currentGeneration(deviceCode)) {
            execution.markStatus(ExecutionStatus.SKIPPED);
            return;
        }
        List<FrameExecution.RuleSnapshot> snapshots = execution.getRules();
        // 规则必须在执行时刻仍处于生效状态才继续；规则已移除或停用时跳过，避免为已停止的任务产生新帧数据。
        FrameExecution.RuleSnapshot primary = snapshots.get(0);
        SamplingRule primaryRule = registry.activeRule(deviceCode, primary.ruleId());
        if (primaryRule == null) {
            execution.markStatus(ExecutionStatus.SKIPPED);
            return;
        }

        // 先按主规则读取超时取图；取图超时或流异常说明当前会话不可用，失效当前代次让下一轮重建会话，而不是在本次执行内反复重试。
        BufferedFrame frame;
        long grabStartNs = System.nanoTime();
        try {
            long timeoutMs = Math.max(1, primary.task().getReadTimeoutSeconds()) * 1000L;
            frame = ingestion.grabFrame(timeoutMs);
        } catch (RuntimeException e) {
            log.warn("长连接取图失败 deviceCode={} reason={}", deviceCode, brief(e));
            // 取图失败说明当前会话不可用：主动失效当前代次，下一轮由 RuntimeManager 重连
            sessionManager.invalidate(deviceCode, sessionManager.currentGeneration(deviceCode));
            execution.markFailed("取图失败：" + brief(e));
            return;
        }
        long grabMs = (System.nanoTime() - grabStartNs) / 1_000_000L;

        // 编码失败发生在取图之后、落盘之前；此时尚未产生任何新图片，但已进入帧处理阶段，给仍生效规则记失败帧后再收口。
        EncodedFrame encoded;
        try {
            encoded = encode(frame.image(), primary.frameProfile());
        } catch (RuntimeException e) {
            log.warn("长连接取图编码失败 deviceCode={} reason={}", deviceCode, brief(e));
            writeFailureRecords(execution, "图片编码失败：" + brief(e));
            execution.markFailed("图片编码失败：" + brief(e));
            return;
        }

        // 路径取主任务号与主规则下一帧号，保证同节拍合并取图共用一张图片；图片先落盘，后续帧记录与算法调用都引用这个相对路径。
        LocalDateTime grabTime = LocalDateTime.now();
        int primaryFrameNo = primaryRule.getFrameNo() + 1;
        String relative = grabTime.format(DAY) + "/" + safeSegment(deviceCode) + "/"
                + primary.task().getTaskNo() + "_" + primaryFrameNo + ".jpg";
        LocalDateTime saveBegin = LocalDateTime.now();
        try {
            imageStore.save(relative, encoded.bytes);
        } catch (IOException | RuntimeException e) {
            log.warn("长连接图片落盘失败 deviceCode={} reason={}", deviceCode, brief(e));
            writeFailureRecords(execution, "图片落盘失败：" + brief(e));
            execution.markFailed("图片落盘失败：" + brief(e));
            return;
        }
        LocalDateTime saveEnd = LocalDateTime.now();
        // 保存流水在落盘成功后立即写入；它只记录文件保存这一步，不代表帧记录或算法调用已经成功。
        callLogService.write(primary.task().getTaskNo(), primary.task().getId(), deviceCode,
                primaryFrameNo, FrameConstants.CALL_TYPE_FILE, "save", 1,
                saveBegin, saveEnd, true, null, null);

        // 一次取图只产出一个执行结果，供所有同节拍规则复用图片与耗时；每条规则各自生成帧记录并触发算法调用。
        FrameResult result = new FrameResult(execution.getExecutionId(), deviceCode, relative, encoded.bytes,
                encoded.width, encoded.height, grabTime, grabMs, encoded.encodeMs);

        // 遍历执行时的规则快照，为每条仍生效规则写入独立帧记录；帧号按任务各自递增，单条写库失败只跳过该规则。
        for (FrameExecution.RuleSnapshot snapshot : snapshots) {
            SamplingRule rule = registry.activeRule(deviceCode, snapshot.ruleId());
            if (rule == null) {
                continue;
            }
            FrameTask task = rule.getTask();
            int nextFrameNo = rule.getFrameNo() + 1;
            FrameGrabRecord record = buildRecord(task, relative, nextFrameNo, result);
            try {
                grabRecordMapper.insert(record);
            } catch (RuntimeException e) {
                log.error("长连接帧记录写入失败 taskNo={} deviceCode={}", task.getTaskNo(), deviceCode, e);
                continue;
            }
            // 帧记录写入成功并拿到主键后才递增帧号、触发算法回填，避免算法写回关联到不存在的记录。
            rule.incrementFrameNo();
            invokeAi(rule, task, nextFrameNo, relative, result.imageBytes(), grabTime, record.getId());
        }
        // 所有规则处理完后统一标记完成；单条规则写失败或算法异常不改变本次取图与落盘成功的事实。
        execution.markStatus(ExecutionStatus.COMPLETED);
    }

    /**
     * 【方法职责】
     * 按任务与本次执行结果构造一条成功帧记录，供写入 {@code b_frame_grab_record}。
     *
     * <p>【业务行为】
     * 填充租户、设备、流地址与流类型、任务号、本次帧号、相对图片路径、图片尺寸、取帧时间、
     * 成功标记、抽帧与编码耗时等字段；流地址与路径截断到 500 字符，耗时以毫秒计并限制在整型范围，
     * 解码与推流耗时固定为 0，复用命中固定为 0。
     *
     * <p>【前置条件】
     * 调用方必须传入已加载的任务、已生成的相对图片路径与成功的编码结果；本方法不做字段校验。
     *
     * <p>【后置条件】
     * 返回一条尚未持久化的成功帧记录，图片路径与流地址不超长。
     *
     * <p>【异常语义】
     * 不抛出业务异常；result 为 null 会在取值时抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无（只构造对象）。状态变化：无。外部交互：通过会话管理器读取流地址（只读）。
     * 消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只负责成功帧记录的字段装配，不写库、不调用算法，也不递增帧号。
     *
     * @param task     规则对应的任务，必填且非 null；其任务号、设备、租户信息与保留天数被写入记录
     * @param relative 图片相对路径，必填且非 null，超过 500 字符会被截断
     * @param frameNo  本次成功帧的帧号，必须为正数（规则当前帧号 + 1）
     * @param result   本次执行结果，必填且非 null，提供尺寸、时间与耗时
     * @return 构造完成但尚未写入数据库的成功帧记录，非 null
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
     * 为当前执行中仍生效的每条规则写入一条失败帧记录，记录取图后续处理失败的原因。
     *
     * <p>【业务行为】
     * 把失败码与说明拼成不超过 500 字符的失败原因，再遍历执行时的规则快照，
     * 只对当前仍生效的规则按其下一帧号写入一条成功标记为 0、不带图片路径的帧记录；
     * 单条写库失败只记告警并继续处理其他规则。
     *
     * <p>【前置条件】
     * 调用方需传入执行对象与非空失败详情；本方法不校验。
     *
     * <p>【后置条件】
     * 仍生效的规则各尝试插入一条失败帧记录；规则已移除或停用的不写记录。
     *
     * <p>【异常语义】
     * 写库相关的运行时异常在方法内捕获并记录告警，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：向 {@code b_frame_grab_record} 插入失败帧记录。
     * 状态变化：无。外部交互：只读取会话管理器中的流地址。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只写失败帧记录，不递增规则帧号，也不调用算法、不写文件保存流水。
     *
     * @param execution 当前帧执行对象，必填且非 null；其规则快照用于逐个回查当前生效规则
     * @param detail    失败详情，必填且非 null，会与失败码拼接后截断到 500 字符
     */
    private void writeFailureRecords(FrameExecution execution, String detail) {
        String reason = truncate(FrameConstants.failReason(FrameConstants.FAIL_PROCESS_ERROR, detail), 500);
        String streamUrl = sessionUrl(execution.getDeviceCode());
        for (FrameExecution.RuleSnapshot snapshot : execution.getRules()) {
            SamplingRule rule = registry.activeRule(execution.getDeviceCode(), snapshot.ruleId());
            if (rule == null) {
                continue;
            }
            FrameTask task = rule.getTask();
            FrameGrabRecord record = new FrameGrabRecord();
            record.setTenantId(properties.getTenantId());
            record.setDeviceId(task.getDeviceId());
            record.setDeviceCode(task.getDeviceCode());
            record.setStreamUrl(truncate(streamUrl, 500));
            record.setStreamType(task.getStreamType());
            record.setTaskNo(task.getTaskNo());
            record.setFrameNo(rule.getFrameNo() + 1);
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
     * 为一条成功帧记录触发该规则配置的算法调用。
     *
     * <p>【业务行为】
     * 规则未配置算法时直接返回；否则从任务信封中取出应用密钥映射（缺失时为空映射），
     * 组装算法任务上下文与帧上下文，调用算法调用服务的帧调用入口；调用异常只记告警，不中断主流程。
     *
     * <p>【前置条件】
     * 调用方必须已经写入该帧的帧记录并取得其主键；rule 与 task 非空。
     *
     * <p>【后置条件】
     * 有算法配置时触发一次算法调用链路（由其回写帧记录算法列并写算法调用日志）；无算法配置时不产生副作用。
     *
     * <p>【异常语义】
     * 算法调用过程中的运行时异常在本方法内捕获并记录告警，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：算法调用服务会写算法调用日志并回填帧记录算法列。
     * 状态变化：无（规则帧号由调用方递增）。外部交互：通过算法调用服务访问算法网关。
     * 消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只触发调用并吞掉异常，不判断算法网关地址是否可用，也不负责确认调用结果。
     *
     * @param rule       生效规则，必填且非 null；提供算法清单与任务信封
     * @param task       规则对应的任务，必填且非 null；提供任务标识、设备信息与算法标识
     * @param frameNo    本次成功帧号，必须为正数
     * @param relative   图片相对路径，必填且非 null
     * @param imageBytes 编码后的图片字节，必填且非 null
     * @param grabTime   取帧时间，必填且非 null
     * @param recordId   已插入帧记录的主键，可为 null
     */
    private void invokeAi(SamplingRule rule, FrameTask task, int frameNo, String relative,
                          byte[] imageBytes, LocalDateTime grabTime, Long recordId) {
        if (rule.getAlgorithms().isEmpty()) {
            return;
        }
        Map<String, String> appKeys = rule.getEnvelope() == null || rule.getEnvelope().getSecrets() == null
                || rule.getEnvelope().getSecrets().getAppKeys() == null
                ? Map.of() : rule.getEnvelope().getSecrets().getAppKeys();
        AiTaskContext aiTask = new AiTaskContext(task.getTaskNo(), task.getId(), task.getDeviceId(),
                task.getDeviceName(), task.getDeviceCode(), identity.nodeName(), properties.getTenantId(),
                task.getAlgoIds(), task.getAiConnectTimeoutSeconds(), appKeys);
        try {
            aiInvokeService.invokeFrame(aiTask, new AiFrameContext(frameNo, imageBytes, relative, grabTime),
                    recordId, rule.getAlgorithms());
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
     * 不修改会话状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只读取地址，不负责取址与连接建立，也不保证地址仍可用。
     *
     * @param deviceCode 设备编码，可为 null；无对应会话时返回 null
     * @return 当前会话的流地址；设备无会话时为 null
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
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。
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
     * 目标宽或高为 null 时视为 0；任一目标值非正数时直接返回原图引用；
     * 原图尺寸已与目标一致时同样返回原图；否则以 TYPE_INT_RGB 新建目标图并用双线性插值绘制。
     *
     * <p>【前置条件】
     * 调用方需传入非空源图；目标宽高可为 null。
     *
     * <p>【后置条件】
     * 需要缩放时返回新图片且绘图上下文已释放；不需要缩放时返回同一源图引用，源图不被修改。
     *
     * <p>【异常语义】
     * 不主动抛出异常；源图为 null 时抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。
     * 文件及资源：需要缩放时分配新图片缓冲并释放绘图上下文。
     *
     * <p>【能力边界】
     * 只做尺寸缩放，不做裁剪、旋转与格式编码。
     *
     * @param src          源图片，必填且非 null
     * @param targetWidth  目标宽度（像素），可为 null；为 null 或非正数时不缩放
     * @param targetHeight 目标高度（像素），可为 null；为 null 或非正数时不缩放
     * @return 缩放后的图片；不缩放时返回原图引用
     */
    private static BufferedImage scale(BufferedImage src, Integer targetWidth, Integer targetHeight) {
        int width = targetWidth == null ? 0 : targetWidth;
        int height = targetHeight == null ? 0 : targetHeight;
        if (width <= 0 || height <= 0) {
            return src;
        }
        if (src.getWidth() == width && src.getHeight() == height) {
            return src;
        }
        BufferedImage dst = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = dst.createGraphics();
        try {
            g.setRenderingHint(RenderingHints.KEY_INTERPOLATION, RenderingHints.VALUE_INTERPOLATION_BILINEAR);
            g.drawImage(src, 0, 0, width, height, null);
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
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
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
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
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
     * 不修改异常对象，返回非空文本。
     *
     * <p>【异常语义】
     * 不抛出异常；入参为 null 时抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只提取原因，不做异常分类与失败码映射。
     *
     * @param e 待摘要的异常，必填且非 null
     * @return 异常类名或截断后的消息文本，长度不超过 200
     */
    private static String brief(Throwable e) {
        String msg = e.getMessage();
        if (msg == null) {
            return e.getClass().getSimpleName();
        }
        return msg.length() > 200 ? msg.substring(0, 200) : msg;
    }
}
