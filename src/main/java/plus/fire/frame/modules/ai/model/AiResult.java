package plus.fire.frame.modules.ai.model;

import plus.fire.frame.common.constant.FrameConstants;

import java.util.List;
import java.util.Map;

/**
 * 一次算法调用的结果：结论 + 现场。
 *
 * <p><b>职责</b>：承载一次算法调用的完整产出——结论（是否告警/告警类型/置信度/检测框）
 * 与现场（HTTP 状态、原始响应、请求摘要、耗时、重试次数），供 {@code b_ai_call_log}
 * 与 {@code b_frame_call_log} 直接落库。</p>
 *
 * <p><b>能力边界</b>：只是结果载体，不负责判定任务成败（算法失败不判任务失败，由调用方决定）；
 * 不负责失败码收口（写库前须过 {@code FrameConstants.failCodeOrProcessError}）。</p>
 *
 * <p>{@code costMs}/{@code requestSummary} 无论成败都会带上；{@code rawResponse} 截断后保存，
 * 够还原平台回了什么。</p>
 */
public class AiResult {

    /** 失败码：1 超时 */
    public static final String FAIL_TIMEOUT = String.valueOf(FrameConstants.FAIL_GRAB_TIMEOUT);

    /** 失败码：2 地址缺失或响应异常 */
    public static final String FAIL_HTTP = String.valueOf(FrameConstants.FAIL_STREAM_INVALID);

    /** 失败码：6 报文解析不出结论 */
    public static final String FAIL_PARSE = String.valueOf(FrameConstants.FAIL_PROCESS_ERROR);

    /** 调用是否成功：HTTP 200 且解出结论才算成功 */
    private boolean success;
    /** HTTP 状态码；连接/超时异常时可能为 null */
    private Integer httpStatus;
    /** 响应原文（截断 8000 字符），够还原平台回了什么 */
    private String rawResponse;
    /** 请求摘要：只记算法名与图片字节数，不记图片内容与密钥 */
    private String requestSummary;
    /** 是否告警：1 是 / 0 否（逐条输出时按行值，缺省回主结果） */
    private String hasAlarm;
    /** 告警类型 */
    private String alarmType;
    /** 置信度（0~1） */
    private Double confidence;
    /** 检测框坐标 */
    private String bbox;
    /** 失败码（字符串形式 1/2/6）：写库前须收口成 1~6 的合法码 */
    private String failReason;
    /** 错误文案 */
    private String errorMsg;
    /** 调用耗时（毫秒） */
    private Integer costMs;
    /** 第几次尝试（0 起，重试次数） */
    private Integer retryCount;
    /** 算法平台 */
    private String aiPlatform;
    /** 算法名 */
    private String algoName;
    /** 算法版本 */
    private String algoVersion;

    /** 单次请求超时（秒）：传输层使用，不落库 */
    private transient Integer timeoutSeconds;
    /** 请求体文本：传输层发送使用，不落库 */
    private transient String payload;
    /** 接口名（错误文案前缀用）：传输层使用，不落库 */
    private transient String interfaceName;

    /**
     * 逐条输出的行（aggregate=5 行对齐）：每行一条识别结果，行键=槽位固定名或附加字段列名。
     * 落库时每条一行写 {@code b_ai_call_log}；{@code b_frame_grab_record.ai_*} 回填列只承载单值，仍取第一条结论。
     */
    private transient List<Map<String, String>> resultRows;

    public boolean isSuccess() {
        return success;
    }

    public void setSuccess(boolean success) {
        this.success = success;
    }

    public Integer getHttpStatus() {
        return httpStatus;
    }

    public void setHttpStatus(Integer httpStatus) {
        this.httpStatus = httpStatus;
    }

    public String getRawResponse() {
        return rawResponse;
    }

    public void setRawResponse(String rawResponse) {
        this.rawResponse = rawResponse;
    }

    public String getRequestSummary() {
        return requestSummary;
    }

    public void setRequestSummary(String requestSummary) {
        this.requestSummary = requestSummary;
    }

    public String getHasAlarm() {
        return hasAlarm;
    }

    public void setHasAlarm(String hasAlarm) {
        this.hasAlarm = hasAlarm;
    }

    public String getAlarmType() {
        return alarmType;
    }

    public void setAlarmType(String alarmType) {
        this.alarmType = alarmType;
    }

    public Double getConfidence() {
        return confidence;
    }

    public void setConfidence(Double confidence) {
        this.confidence = confidence;
    }

    public String getBbox() {
        return bbox;
    }

    public void setBbox(String bbox) {
        this.bbox = bbox;
    }

    public String getFailReason() {
        return failReason;
    }

    public void setFailReason(String failReason) {
        this.failReason = failReason;
    }

    public String getErrorMsg() {
        return errorMsg;
    }

    public void setErrorMsg(String errorMsg) {
        this.errorMsg = errorMsg;
    }

    public Integer getCostMs() {
        return costMs;
    }

    public void setCostMs(Integer costMs) {
        this.costMs = costMs;
    }

    public Integer getRetryCount() {
        return retryCount;
    }

    public void setRetryCount(Integer retryCount) {
        this.retryCount = retryCount;
    }

    public String getAiPlatform() {
        return aiPlatform;
    }

    public void setAiPlatform(String aiPlatform) {
        this.aiPlatform = aiPlatform;
    }

    public String getAlgoName() {
        return algoName;
    }

    public void setAlgoName(String algoName) {
        this.algoName = algoName;
    }

    public String getAlgoVersion() {
        return algoVersion;
    }

    public void setAlgoVersion(String algoVersion) {
        this.algoVersion = algoVersion;
    }

    public Integer getTimeoutSeconds() {
        return timeoutSeconds;
    }

    public void setTimeoutSeconds(Integer timeoutSeconds) {
        this.timeoutSeconds = timeoutSeconds;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public String getInterfaceName() {
        return interfaceName;
    }

    public void setInterfaceName(String interfaceName) {
        this.interfaceName = interfaceName;
    }

    public List<Map<String, String>> getResultRows() {
        return resultRows;
    }

    public void setResultRows(List<Map<String, String>> resultRows) {
        this.resultRows = resultRows;
    }
}
