package plus.fire.frame.modules.ai.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.AlgorithmResultEnvelope;
import plus.fire.frame.modules.ai.domain.entity.AiCallLog;
import plus.fire.frame.modules.ai.entity.AiConfig;
import plus.fire.frame.modules.ai.model.AiFrameContext;
import plus.fire.frame.modules.ai.model.AiResult;
import plus.fire.frame.modules.ai.model.AiTaskContext;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.ai.service.AiCallLogService;
import plus.fire.frame.modules.ai.service.AiClient;
import plus.fire.frame.modules.ai.service.AiInvokeService;
import plus.fire.frame.modules.ai.service.AlgorithmResultPublisher;
import plus.fire.frame.modules.device.mapper.AiCallLogMapper;
import plus.fire.frame.modules.device.mapper.AiConfigMapper;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 算法识别编排——把「任务配置了哪些算法、怎么逐帧调用、结果落到哪几张表」这件事
 * 从任务执行链路里独立出来。
 *
 * <p>算法失败只记明细，不影响任务状态：图已经抽出来了，算法挂掉是算法平台的事，
 * 失败体现在 {@code b_ai_call_log.success=0} 与调用流水里。</p>
 *
 * <p>调用地址/超时/重试以 {@code b_ai_config} 为真源，表不可用时回退任务快照；
 * 主算法结果回填 {@code b_frame_grab_record.ai_*} 只走显式列更新，不碰抽帧记录的其他列。</p>
 *
 * <p>识别成功的结论（含 hasAlarm=0 的正常识别）在本地回写完成后经
 * {@link AlgorithmResultPublisher} 回传控制端；算法失败不回调，失败明细已在 b_ai_call_log。</p>
 */
@Slf4j
@Component
public class AiInvokeServiceImpl implements AiInvokeService {

    private final ObjectMapper objectMapper;
    private final AiClient aiClient;
    private final AiCallLogService aiCallLogService;
    private final AiCallLogMapper aiCallLogMapper;
    /** 算法配置表只读：每个任务批量预读一次，供取址与超时/重试取值 */
    private final AiConfigMapper aiConfigMapper;
    private final FrameGrabRecordMapper grabRecordMapper;
    /** 算法结果回调端口（传输实现在消息模块）：识别成功后回传控制端 */
    private final AlgorithmResultPublisher resultPublisher;

    /** 信封抓取时间格式：构造即格式化为字符串，消费端不依赖 JSR310 解析 */
    private static final DateTimeFormatter GRAB_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

    public AiInvokeServiceImpl(ObjectMapper objectMapper,
                               AiClient aiClient,
                               AiCallLogService aiCallLogService,
                               AiCallLogMapper aiCallLogMapper,
                               AiConfigMapper aiConfigMapper,
                               FrameGrabRecordMapper grabRecordMapper,
                               AlgorithmResultPublisher resultPublisher) {
        this.objectMapper = objectMapper;
        this.aiClient = aiClient;
        this.aiCallLogService = aiCallLogService;
        this.aiCallLogMapper = aiCallLogMapper;
        this.aiConfigMapper = aiConfigMapper;
        this.grabRecordMapper = grabRecordMapper;
        this.resultPublisher = resultPublisher;
    }

    /**
     * {@inheritDoc}
     *
     * <p>实现口径：空/格式错误都返回空清单，不判失败；解析异常记 WARN 日志。</p>
     */
    public List<AlgorithmSpec> parseAlgorithms(String algoJson) {
        if (algoJson == null || algoJson.isBlank()) {
            return new ArrayList<>();
        }
        List<AlgorithmSpec> specs;
        try {
            specs = objectMapper.readValue(algoJson, new TypeReference<List<AlgorithmSpec>>() {
            });
        } catch (JsonProcessingException e) {
            log.warn("algo_json 解析失败，按不识别处理：{}", e.getMessage());
            return new ArrayList<>();
        }
        return specs == null ? new ArrayList<>() : specs;
    }

    /**
     * {@inheritDoc}
     *
     * <p>实现口径：{@code b_frame_task.algo_ids} 与 {@code algo_json} 按位置一一对应，
     * 第 i 个算法 ID 就是算法清单第 i 条的算法配置 ID（{@code b_ai_config.id}）；
     * 调用地址/超时/重试由配置表决定、表不可用时回退任务快照。</p>
     */
    public void invokeFrame(AiTaskContext task, AiFrameContext frame, Long recordId,
                            List<AlgorithmSpec> algorithms) {
        // b_frame_task.algo_ids 与 algo_json 按位置一一对应：第 i 个算法 ID 就是算法清单第 i 条的配置
        List<Long> algoIds = parseAlgoIds(task.algoIds());
        // 配置在同一任务内视为不变：整任务只读一次库，多帧 × 多算法复用，避免查询量被帧数放大
        Map<Long, AiConfig> algoConfigs = loadAlgoConfigs(algoIds);
        Map<String, String> appKeys = task.appKeys();
        for (int i = 0; i < algorithms.size(); i++) {
            AlgorithmSpec spec = algorithms.get(i);
            if (spec == null) {
                continue;
            }
            Long algoId = i < algoIds.size() ? algoIds.get(i) : null;
            AiConfig config = algoId == null ? null : algoConfigs.get(algoId);
            // 信封只带「算法名 → 密钥」映射；模板协议按 appKey 槽位取用，密钥表在这里包成统一形状，
            // 拼装层拿不到算法名映射关系，密钥也就只在这一层内存里流转，不进快照不进日志
            Map<String, String> secrets = appKeys == null || appKeys.isEmpty()
                    ? Map.of() : Map.of("appKey", appKeys.getOrDefault(spec.getName(), ""));
            LocalDateTime callBegin = LocalDateTime.now();
            AiResult result = aiClient.recognize(spec, algoId, config, secrets, frame.imageBytes(),
                    task.aiConnectTimeoutSeconds(), buildFieldContext(task, frame));
            LocalDateTime callEnd = LocalDateTime.now();
            // 唯一键 uk_task_call 是 (task_no, call_type, api_name, frame_no, attempt_no)：
            // 帧号区分同任务多帧，attempt_no 记本次执行内该算法的第几次尝试（跨重试累加），
            // 不能往 api_name 里拼序号——控制面按算法名统计调用量会被拼串打散。
            int attemptSeq = result.getRetryCount() + 1;
            aiCallLogService.writeAiCall(task.taskNo(), task.taskId(), task.deviceCode(), frame.frameNo(),
                    spec.getName(), attemptSeq, callBegin, callEnd,
                    result.isSuccess(), result.getHttpStatus(), result.getErrorMsg());
            // 每帧 × 每算法在这里各落一行（纯 insert，算法之间不覆盖）
            writeAiLog(task, frame, recordId, algoId, spec, result);
            // b_frame_grab_record.ai_* 只保留主算法（algo_json 第一条）的汇总，
            // 其余算法的结果只看 b_ai_call_log，避免后一个算法覆盖前一个
            if (i == 0 && recordId != null) {
                if (result.isSuccess()) {
                    fillRecordAi(task, frame, recordId, spec, result);
                } else {
                    fillRecordAiFailure(recordId, spec, result.getErrorMsg());
                }
            }
            // 识别成功（含 hasAlarm=0 的正常识别）即回传控制端：本地回写已完成，回调失败不影响上面的落库
            if (result.isSuccess()) {
                resultPublisher.publish(buildResultEnvelope(task, frame, algoId, spec, result));
            }
            // 算法失败只记明细，不影响任务状态（status 仍为成功），
            // 哪个算法失败了看 b_ai_call_log 的 success/fail_reason/error_msg
        }
    }

    /**
     * 一次性读取本任务涉及的算法配置（b_ai_config 只读）。
     *
     * <p>为什么不逐算法查：一条任务通常多帧、每帧都要调全部算法，逐次查库会把查询量放大成
     * 「帧数 × 算法数」；配置在同一任务执行期内视为不变，首次读到的结果对整条任务有效。</p>
     *
     * <p>读取失败按「整批不可用」处理：所有算法回退任务快照，任务照常推进——
     * 抽帧成果不能因为一次配置库抖动就白费。</p>
     *
     * @param algoIds 任务快照里的配置 ID（可能为空、可能重复）
     * @return 配置 ID → 配置行；没配或读取失败时返回空表
     */
    private Map<Long, AiConfig> loadAlgoConfigs(List<Long> algoIds) {
        Set<Long> ids = new LinkedHashSet<>();
        for (Long id : algoIds) {
            if (id != null) {
                ids.add(id);
            }
        }
        if (ids.isEmpty()) {
            return Map.of();
        }
        try {
            List<AiConfig> rows = aiConfigMapper.selectConfigsByIds(ids);
            Map<Long, AiConfig> configs = new LinkedHashMap<>();
            if (rows != null) {
                for (AiConfig row : rows) {
                    configs.put(row.getId(), row);
                }
            }
            return configs;
        } catch (RuntimeException e) {
            log.warn("读取算法配置失败，本任务全部算法回退任务快照：{}", e.getMessage());
            return Map.of();
        }
    }

    /**
     * 组装参数取值用的现场信息。
     *
     * <p>算法接口常把设备编码、帧序号放进请求体或签名原文，这些值只能在这里拿到。
     * 取不到的项留空，由配置端决定是否必填——执行端不替调用方编造默认值。</p>
     *
     * @param task  当前任务现场
     * @param frame 当前帧现场
     * @return 取值上下文
     */
    private Map<String, String> buildFieldContext(AiTaskContext task, AiFrameContext frame) {
        Map<String, String> context = new LinkedHashMap<>();
        context.put("deviceCode", task.deviceCode() == null ? "" : task.deviceCode());
        context.put("deviceName", task.deviceName() == null ? "" : task.deviceName());
        context.put("nodeCode", task.taskNo() == null ? "" : "");
        context.put("frameNo", String.valueOf(frame.frameNo()));
        context.put("taskNo", task.taskNo() == null ? "" : task.taskNo());
        context.put("grabTime", frame.grabTime() == null ? "" : frame.grabTime().toString());
        context.put("imageUrl", frame.relativePath() == null ? "" : frame.relativePath());
        return context;
    }

    /** 主算法识别失败时也要回填 ai_success=0 与错误信息，否则图片列表页看起来像"没调过" */
    private void fillRecordAiFailure(Long recordId, AlgorithmSpec spec, String errorMessage) {
        grabRecordMapper.updateAiFailure(recordId,
                truncate(spec.getName(), 128),
                truncate(spec.getVersion(), 64),
                truncate(errorMessage, 500),
                LocalDateTime.now());
    }

    /**
     * 把一次成功的识别结果封装成回传信封。
     *
     * <p>【业务行为】
     * 从任务/帧现场与算法结果中取值组装 {@link AlgorithmResultEnvelope}：标识字段来自任务与帧，
     * 结论字段（hasAlarm/alarmType/confidence/bbox/resultRows）原样取自算法返回值，不做二次判定；
     * 抓取时间在这里格式化为字符串，逐条输出行完整携带。</p>
     *
     * <p>【前置条件】
     * 调用方已确认识别成功；任务与帧现场非空。</p>
     *
     * <p>【后置条件】
     * 返回的信封只含可回传字段：密钥、图片字节、完整流地址不进信封。</p>
     *
     * <p>【异常语义】
     * 不抛出异常；缺省字段按 null/空处理，由消费端按需判空。</p>
     *
     * <p>【副作用】
     * 无；纯构造。</p>
     *
     * <p>【能力边界】
     * 只做结果搬运与格式化，不负责发送（由 {@link AlgorithmResultPublisher} 负责）、
     * 不负责判定告警口径。</p>
     *
     * @param task     当前任务现场
     * @param frame    当前帧现场
     * @param algoId   算法配置 ID（可空：algo_ids 脏片段时该位置无配置 ID）
     * @param spec     算法清单项
     * @param result   本次识别结果（已确认成功）
     * @return 可回传的结果信封
     */
    private AlgorithmResultEnvelope buildResultEnvelope(AiTaskContext task, AiFrameContext frame,
                                                        Long algoId, AlgorithmSpec spec, AiResult result) {
        AlgorithmResultEnvelope envelope = new AlgorithmResultEnvelope();
        envelope.setTaskId(task.taskId());
        envelope.setTaskNo(task.taskNo());
        envelope.setDeviceCode(task.deviceCode());
        envelope.setFrameNo(frame.frameNo());
        envelope.setGrabTime(frame.grabTime() == null ? null : frame.grabTime().format(GRAB_TIME_FORMAT));
        envelope.setAlgorithmId(algoId);
        envelope.setAlgorithmName(spec.getName());
        envelope.setAlgorithmVersion(spec.getVersion());
        envelope.setHasAlarm(result.getHasAlarm());
        envelope.setAlarmType(result.getAlarmType());
        envelope.setConfidence(result.getConfidence());
        envelope.setBbox(result.getBbox());
        envelope.setImagePath(frame.relativePath());
        envelope.setResultRows(result.getResultRows());
        return envelope;
    }

    /** 逗号分隔的算法配置 ID；非法片段跳过，保持位置与 algo_json 对齐 */
    private List<Long> parseAlgoIds(String raw) {
        List<Long> ids = new ArrayList<>();
        if (raw == null || raw.isBlank()) {
            return ids;
        }
        for (String part : raw.split(",")) {
            String value = part.trim();
            if (value.isEmpty()) {
                ids.add(null);
                continue;
            }
            try {
                ids.add(Long.valueOf(value));
            } catch (NumberFormatException e) {
                // 列里放了脏值只丢这一个位置，不能让整条任务的算法调用全部作废
                log.warn("algo_ids 片段不是数字，按缺失处理：value={} raw={}", value, raw);
                ids.add(null);
            }
        }
        return ids;
    }

    /**
     * b_ai_call_log.fail_reason 是 char(1)，只装 1~6 的失败码。
     *
     * <p>AiClient 在通用报文分支里按「1 超时 / 2 地址异常 / 3 报文不可识别 / 4 被中断」
     * 写的是裸字符串，走到这里必须收口成合法码——直接把解析结果写进 char(1)，
     * 一旦哪天文案变了就是插入失败或者脏数据。</p>
     *
     * @param result 算法调用结果（failReason 可能是裸字符串）
     * @return 合法失败码 1~6；解析不到按 6（处理异常）
     */
    private Integer aiFailCode(AiResult result) {
        return FrameConstants.failCodeOrProcessError(result.getFailReason());
    }

    /**
     * 算法结果明细：每帧 × 每算法按「逐条结果」落行（纯 insert，算法与行之间互不覆盖）。
     *
     * <p>逐条输出（aggregate=5 行对齐）产出多条结论时每条各占一行，控制面才能逐条消费；
     * 没配逐条输出时仍是一行。槽位行值优先、缺省回主结果（首行），保证与单行口径兼容。</p>
     *
     * @param task     任务现场（taskNo/deviceId/deviceCode 等登记列）
     * @param frame    当前帧现场
     * @param recordId 抽帧记录主键（登记关联列，可空）
     * @param algoId   算法配置 id（可空，仅用于结果落库与失败定位）
     * @param spec     算法清单项
     * @param result   本次识别结果
     */
    private void writeAiLog(AiTaskContext task, AiFrameContext frame, Long recordId, Long algoId,
                            AlgorithmSpec spec, AiResult result) {
        List<Map<String, String>> rows = result.getResultRows();
        List<Map<String, String>> effective = rows == null || rows.isEmpty() ? List.of(Map.of()) : rows;
        for (Map<String, String> row : effective) {
            AiCallLog aiLog = new AiCallLog();
            String callNo = "AI" + task.nodeName() + System.currentTimeMillis();
            aiLog.setCallNo(callNo);
            aiLog.setTenantId(task.tenantId());
            aiLog.setChannelId(task.deviceId());
            aiLog.setChannelName(truncate(task.deviceName(), 100));
            aiLog.setDeviceCode(task.deviceCode());
            aiLog.setTaskNo(truncate(task.taskNo(), 32));
            aiLog.setGrabRecordId(recordId);
            aiLog.setFrameNo(String.valueOf(frame.frameNo()));
            aiLog.setAlgoName(truncate(spec.getName(), 100));
            aiLog.setAlgoVersion(truncate(spec.getVersion(), 32));
            aiLog.setAlgoId(algoId);
            aiLog.setTaskId(truncate(task.taskNo(), 64));
            aiLog.setRequestData(result.getRequestSummary());
            aiLog.setResponseData(truncate(result.getRawResponse(), FrameConstants.AI_RESPONSE_LOG_LIMIT));
            aiLog.setHttpStatus(result.getHttpStatus());
            aiLog.setHasAlarm(rowHasAlarm(row, result));
            aiLog.setAlarmType(truncate(row.getOrDefault("alarmType", result.getAlarmType()), 20));
            aiLog.setConfidence(rowConfidence(row, result));
            aiLog.setBbox(row.getOrDefault("box", result.getBbox()));
            aiLog.setSuccess(result.isSuccess() ? "1" : "0");
            aiLog.setCostTime(result.getCostMs());
            aiLog.setRetryCount(result.getRetryCount());
            aiLog.setAiPlatform(truncate(spec.getPlatform(), 64));
            aiLog.setFailReason(String.valueOf(aiFailCode(result)));
            aiLog.setErrorMsg(truncate(result.getErrorMsg(), 500));
            aiLog.setCreateTime(LocalDateTime.now());
            aiLog.setIsDeleted("0");
            aiCallLogMapper.insert(aiLog);
        }
    }

    /** 行里带了是否告警的取 true/false，否则沿用主结果口径（失败时固定 0） */
    private String rowHasAlarm(Map<String, String> row, AiResult result) {
        String value = row.get("hasAlarm");
        if (value != null) {
            return "true".equalsIgnoreCase(value) ? "1" : "0";
        }
        return result.isSuccess() ? result.getHasAlarm() : "0";
    }

    /** 行里的置信度文本转 Double，转不动或没带时回主结果 */
    private Double rowConfidence(Map<String, String> row, AiResult result) {
        String value = row.get("confidence");
        if (value == null || value.isBlank()) {
            return result.getConfidence();
        }
        try {
            return Double.valueOf(value);
        } catch (NumberFormatException e) {
            return result.getConfidence();
        }
    }

    /** 主算法识别成功时回填 ai_* 汇总列（图片列表页直接读这几列） */
    private void fillRecordAi(AiTaskContext task, AiFrameContext frame, Long recordId,
                              AlgorithmSpec spec, AiResult result) {
        grabRecordMapper.updateAiSuccess(recordId,
                truncate(spec.getName(), 128),
                truncate(spec.getVersion(), 64),
                "1".equals(result.getHasAlarm()) ? 1 : 0,
                truncate(result.getAlarmType(), 32),
                result.getConfidence(),
                LocalDateTime.now());
    }

    /** 文本截断到列宽上限，超长只留前缀，避免撑爆列 */
    private String truncate(String text, int max) {
        if (text == null) {
            return null;
        }
        return text.length() > max ? text.substring(0, max) : text;
    }
}
