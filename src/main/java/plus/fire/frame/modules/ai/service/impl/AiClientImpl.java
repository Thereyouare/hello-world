package plus.fire.frame.modules.ai.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.modules.ai.client.TemplateProtocol;
import plus.fire.frame.modules.ai.entity.AiConfig;
import plus.fire.frame.modules.ai.entity.Request;
import plus.fire.frame.modules.ai.model.AiResult;
import plus.fire.frame.modules.ai.model.AlgoCallPlan;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.ai.parser.ResultDecoder;
import plus.fire.frame.modules.ai.service.AiClient;
import plus.fire.frame.modules.ai.service.AlgoCallPlanner;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 算法识别调用——把一张图交给算法平台，拿回「有没有火、置信度多少、框在哪」。
 *
 * <p>执行端不认识任何具体平台的报文。怎么拼请求由控制面「输入参数 + 鉴权与传输」决定，
 * 怎么读结果由「输出参数」决定，这里只负责编排：校验参数、模板拼装、传输、槽位解析、重试。
 * 新增一家算法平台只需在控制面配一遍，不必改这里的代码。</p>
 *
 * <p>调用地址以 {@code b_ai_config} 为真源，表不可用时回退任务快照（判定在 {@link AlgoCallPlanner}）；
 * 执行端不再读 {@code b_algorithm_asset}，那是算法目录迁移后的遗留表。</p>
 *
 * <p>算法调用失败不会让任务判失败：图已经抽出来了，算法挂掉是算法平台的事，
 * 失败只体现在 {@code b_ai_call_log.success=0} 与调用日志里。</p>
 */
@Slf4j
@Component
public class AiClientImpl implements AiClient {

    private final ObjectMapper objectMapper;
    private final AlgoCallPlanner planner;
    private final HttpTransport transport;

    public AiClientImpl(ObjectMapper objectMapper, AlgoCallPlanner planner) {
        this.objectMapper = objectMapper;
        this.planner = planner;
        this.transport = new HttpTransport();
    }

    /**
     * 识别一张图。前置校验不过即返回 {@code success=false}，不抛异常。
     *
     * <p>校验口径：建连超时、单次超时、三段模板配置、算法地址必须由配置表与任务快照给出——
     * 缺任何一项都判失败。执行端不替抽帧策略兜默认值，否则请求会打到一个没人维护的地址上。
     * 重试次数是「可选加强」，缺省按 0（只调一次）。</p>
     *
     * @param spec                  算法清单里这一条（名称/平台/三段配置 + 快照地址、超时、重试兜底）
     * @param algoId                算法配置 ID，可为空（仅用于日志与失败原因定位）
     * @param config                本条对应的 {@code b_ai_config} 行，可为空；为空时全部取快照
     * @param secrets               信封解密后的密钥表（appKey 槽位），只在内存存在一次调用
     * @param imageBytes            原始图片字节；需要 base64 的算法参数由模板拼装时按需现编
     * @param connectTimeoutSeconds 建连超时（秒），来自任务快照
     * @param deviceCtx             设备与任务现场，供参数取值使用
     */
    public AiResult recognize(AlgorithmSpec spec, Long algoId, AiConfig config, Map<String, String> secrets,
                              byte[] imageBytes, Integer connectTimeoutSeconds, Map<String, String> deviceCtx) {
        AiResult probe = new AiResult();
        probe.setAlgoName(spec.getName());
        probe.setAlgoVersion(spec.getVersion());
        probe.setAiPlatform(spec.getPlatform());
        probe.setRequestSummary(summary(spec, imageBytes));
        probe.setInterfaceName("算法接口");
        long start = System.currentTimeMillis();

        if (connectTimeoutSeconds == null || connectTimeoutSeconds <= 0) {
            return fail(probe, AiResult.FAIL_HTTP,
                    "任务快照未给出 ai_connect_timeout_seconds，无法调用（该值应来自抽帧策略）");
        }
        AlgoCallPlan plan = planner.plan(spec, config);
        if (!plan.usable()) {
            return fail(probe, AiResult.FAIL_HTTP, plan.failReason() + "（algoId=" + algoId + "）");
        }
        if (!spec.isTemplated()) {
            return fail(probe, AiResult.FAIL_HTTP,
                    "算法「" + spec.getName() + "」未配置输入参数或输出规则，无法发起调用");
        }
        log.debug("算法「{}」按{}发起调用：超时 {} 秒，重试 {} 次", spec.getName(),
                plan.source() == AlgoCallPlan.Source.ALGO_CONFIG ? "b_ai_config" : "任务快照",
                plan.timeoutSeconds(), plan.retryTimes());
        int retry = plan.retryTimes();

        Request request;
        try {
            request = TemplateProtocol.assemble(spec, imageBytes, secrets, deviceCtx);
        } catch (RuntimeException e) {
            return fail(probe, AiResult.FAIL_PARSE,
                    "按配置拼装请求失败：" + e.getClass().getSimpleName() + " " + e.getMessage());
        }

        AiResult last = null;
        for (int attempt = 0; attempt <= retry; attempt++) {
            AiResult result = new AiResult();
            result.setTimeoutSeconds(plan.timeoutSeconds());
            result.setInterfaceName("算法接口");
            result.setRetryCount(attempt);
            if (transport.exchange(connectTimeoutSeconds, request, result) == HttpTransport.Outcome.ABORTED) {
                last = result;
                break;
            }
            result.setCostMs((int) (System.currentTimeMillis() - start));
            if (result.getHttpStatus() == null || result.getHttpStatus() != 200) {
                last = result;
                continue;
            }
            AiResult verdict = parse(result, spec);
            if (verdict != null) {
                verdict.setRetryCount(attempt);
                verdict.setCostMs((int) (System.currentTimeMillis() - start));
                return verdict;
            }
            last = result;
        }
        if (last == null) {
            last = fail(probe, AiResult.FAIL_HTTP, "算法调用未产生结果");
        }
        last.setAlgoName(probe.getAlgoName());
        last.setAlgoVersion(probe.getAlgoVersion());
        last.setAiPlatform(probe.getAiPlatform());
        last.setRequestSummary(probe.getRequestSummary());
        last.setCostMs((int) (System.currentTimeMillis() - start));
        return last;
    }

    /**
     * 按输出规则读一份响应，落到槽位结论与逐条行。
     *
     * <p>「报文读不出结论」与「读出了但槽位全空」要分开：前者是调用失败（值得重试），
     * 后者是平台明确回了「没有目标」，按无结果处理、不算失败。</p>
     *
     * @param raw  已带原始报文的调用结果
     * @param spec 算法快照
     * @return 成功的结果；报文不可解析时返回 null 并写回失败原因
     */
    private AiResult parse(AiResult raw, AlgorithmSpec spec) {
        ResultDecoder.Result decoded = ResultDecoder.parse(raw.getRawResponse(), spec.getOutputs());
        if (decoded.message != null) {
            raw.setSuccess(false);
            raw.setFailReason(AiResult.FAIL_PARSE);
            raw.setErrorMsg(decoded.message);
            return null;
        }
        AiResult verdict = new AiResult();
        verdict.setAlgoName(spec.getName());
        verdict.setAlgoVersion(spec.getVersion());
        verdict.setAiPlatform(spec.getPlatform());
        verdict.setTimeoutSeconds(raw.getTimeoutSeconds());
        verdict.setHttpStatus(raw.getHttpStatus());
        verdict.setRawResponse(raw.getRawResponse());
        verdict.setSuccess(true);
        // 告警类型取不到用算法名兜底，不报错；是否告警由解码推导（没配槽位时按告警类型是否取到）
        verdict.setAlarmType(decoded.alarmType == null || decoded.alarmType.isBlank()
                ? spec.getName() : decoded.alarmType);
        verdict.setHasAlarm(Boolean.TRUE.equals(decoded.hasAlarm) ? "1" : "0");
        verdict.setConfidence(decoded.confidence == null ? null : decoded.confidence.doubleValue());
        verdict.setBbox(decoded.box);
        verdict.setResultRows(decoded.rows.isEmpty() ? null : decoded.rows);
        if (decoded.alarmType == null && decoded.hasAlarm == null) {
            // 槽位都不强制：读不到就当作「本次无结果」，不算调用失败
            log.debug("算法「{}」本次未读到告警类型与命中标记，按无结果处理", spec.getName());
        }
        return verdict;
    }

    private AiResult fail(AiResult result, String failReason, String message) {
        result.setSuccess(false);
        result.setFailReason(failReason);
        result.setErrorMsg(message);
        result.setCostMs(0);
        return result;
    }

    /** 落库的请求摘要：只记算法与图片大小，绝不落图片与密钥 */
    private String summary(AlgorithmSpec spec, byte[] imageBytes) {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("algorithm", spec.getName() == null ? "" : spec.getName());
        summary.put("version", spec.getVersion() == null ? "" : spec.getVersion());
        summary.put("platform", spec.getPlatform() == null ? "" : spec.getPlatform());
        summary.put("imageBytes", imageBytes == null ? 0 : imageBytes.length);
        summary.put("params", spec.getParams() == null ? 0 : spec.getParams().size());
        summary.put("outputs", spec.getOutputs() == null ? 0 : spec.getOutputs().size());
        try {
            return objectMapper.writeValueAsString(summary);
        } catch (Exception e) {
            return "{\"algorithm\":\"" + (spec.getName() == null ? "" : spec.getName()) + "\"}";
        }
    }
}
