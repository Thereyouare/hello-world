package plus.fire.frame.modules.longconn.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 长连接任务失败通知：执行端 → 控制面 HTTP（接口见 docs/长连接任务失败通知接口.md）。
 *
 * <p>这是执行端唯一主动向控制面发起的 HTTP 调用，只在长连接任务取图阶段不可恢复失败、
 * 任务行已置 status=4 之后发送。发送异步化到独立线程，重试耗尽只记日志，
 * 不阻塞调度线程，也不回滚已经写入的终态。</p>
 *
 * <p>能力边界：只负责把终态任务的一次性失败通知送到控制面，不负责判定失败、写任务终态或重试调度。</p>
 */
@Slf4j
@Component
public class LongConnectionFailureNotifier {

    private static final DateTimeFormatter FAIL_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

    private final FrameProperties properties;
    private final NodeIdentityHolder identity;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "longconn-failure-notify");
        t.setDaemon(true);
        return t;
    });

    /**
     * 【方法职责】构造失败通知器，创建带 2 秒建连超时的 HTTP 客户端与单线程异步执行器。
     *
     * <p>【业务行为】保存配置、节点身份与 JSON 序列化器；执行器使用守护线程，避免拖住应用退出。
     *
     * <p>【前置条件】依赖 Bean 已由 Spring 注入；线程退出由 {@link #shutdown()} 负责。
     * <p>【后置条件】实例持有可用的 HTTP 客户端与单线程执行器。
     * <p>【异常语义】无受检异常；HTTP 客户端创建失败时抛出运行时异常。
     * <p>【副作用】数据持久化：无；状态变化：创建执行器；外部交互：无；
     * 消息与任务：无；文件及资源：占用一个守护线程与 HTTP 客户端连接池。
     * <p>【能力边界】只初始化通知所需资源，不发送任何请求。
     *
     * @param properties   配置对象，提供失败通知地址与控制密钥，必填
     * @param identity     节点身份，提供 nodeCode，必填
     * @param objectMapper JSON 序列化器，必填
     */
    public LongConnectionFailureNotifier(FrameProperties properties, NodeIdentityHolder identity,
                                         ObjectMapper objectMapper) {
        this.properties = properties;
        this.identity = identity;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    }

    /**
     * 【方法职责】异步发送一条长连接任务失败通知。
     *
     * <p>【业务行为】未配置通知地址时只记日志并返回；已配置时把发送任务投递到单线程执行器，
     * 由执行器按最多 {@link FrameConstants#FAIL_NOTIFY_MAX_ATTEMPTS} 次尝试发送，间隔 1s、2s。
     * 失败原因按失败码与详情拼接，调用方不得传入密钥或流地址。
     *
     * <p>【前置条件】任务行终态已写入数据库；通知地址与控制密钥配置已就绪。
     * <p>【后置条件】未配置地址或执行器拒绝时立即返回；否则发送在后台执行且不阻塞调用线程。
     * <p>【异常语义】不向调用方抛出异常：序列化错误、HTTP 错误与中断均在后台记录日志；
     * 执行器拒绝投递时只记警告。
     * <p>【副作用】数据持久化：无；状态变化：执行器队列新增任务；外部交互：后台向控制面
     * 发送 HTTP 请求（带控制密钥）；消息与任务：无；文件及资源：无。
     * <p>【能力边界】只负责投递通知，不判定任务失败，也不修改数据库任务状态。
     *
     * @param taskId     任务主键，必填
     * @param taskNo     任务号，必填
     * @param deviceCode 设备编码，必填
     * @param failCode   失败码，取自 {@link FrameConstants}
     * @param detail     失败详情，不含密钥与流地址
     */
    public void notifyFailure(Long taskId, String taskNo, String deviceCode, int failCode, String detail) {
        String url = properties.getFailNotify() == null ? null : properties.getFailNotify().getUrl();
        String failReason = FrameConstants.failReason(failCode, detail);
        if (url == null || url.isBlank()) {
            log.info("失败通知未配置地址，仅记录：taskNo={} failCode={} failReason={}", taskNo, failCode, failReason);
            return;
        }
        try {
            executor.execute(() -> sendWithRetry(url, taskId, taskNo, deviceCode, failCode, failReason));
        } catch (RuntimeException e) {
            log.warn("失败通知投递队列拒绝，仅记录：taskNo={} failCode={} reason={}", taskNo, failCode, e.getMessage());
        }
    }

    /**
     * 【方法职责】在后台执行器中序列化通知体并最多重试发送到控制面。
     *
     * <p>【业务行为】按固定字段组装请求体，使用控制密钥请求头发送 POST；HTTP 200 且响应体
     * 业务码为成功时结束；未成功时按固定退避间隔重试，重试耗尽记错误日志后放弃。
     *
     * <p>【前置条件】仅在后台线程执行；失败原因已拼接完成。
     * <p>【后置条件】成功时返回；耗尽重试或中断时返回且不再发送。
     * <p>【异常语义】序列化失败、网络异常、非成功响应均只记录日志，不向调用线程抛出。
     * <p>【副作用】数据持久化：无；状态变化：无；外部交互：向控制面发送 HTTP 请求；
     * 消息与任务：无；文件及资源：无。
     * <p>【能力边界】只完成一次通知的发送与重试，不写库、不回滚任务终态。
     *
     * @param url        控制面失败通知地址，必填
     * @param taskId     任务主键
     * @param taskNo     任务号
     * @param deviceCode 设备编码
     * @param failCode   失败码
     * @param failReason 已拼接的失败原因文本
     */
    private void sendWithRetry(String url, Long taskId, String taskNo, String deviceCode,
                               int failCode, String failReason) {
        AtomicInteger attempt = new AtomicInteger(0);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("taskId", taskId);
        body.put("taskNo", taskNo);
        body.put("deviceCode", deviceCode);
        body.put("nodeCode", identity.nodeCode() == null ? "" : identity.nodeCode());
        body.put("failCode", failCode);
        body.put("failReason", failReason);
        body.put("failTime", LocalDateTime.now().format(FAIL_TIME_FORMAT));

        String json;
        try {
            json = objectMapper.writeValueAsString(body);
        } catch (Exception e) {
            log.error("失败通知序列化失败：taskNo={} reason={}", taskNo, e.getMessage());
            return;
        }

        for (int i = 0; i < FrameConstants.FAIL_NOTIFY_MAX_ATTEMPTS; i++) {
            attempt.incrementAndGet();
            try {
                HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                        .timeout(Duration.ofSeconds(5))
                        .header("Content-Type", "application/json; charset=UTF-8")
                        .header(FrameConstants.HEADER_CONTROL_SECRET, properties.getControl().getSecret())
                        .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                        .build();
                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (response.statusCode() == 200 && isSuccessCode(response.body())) {
                    log.info("失败通知发送成功：taskNo={} failCode={} attempt={}", taskNo, failCode, attempt.get());
                    return;
                }
                log.warn("失败通知发送失败：taskNo={} failCode={} httpStatus={} attempt={}",
                        taskNo, failCode, response.statusCode(), attempt.get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("失败通知发送被中断：taskNo={}", taskNo);
                return;
            } catch (Exception e) {
                log.warn("失败通知发送失败：taskNo={} failCode={} attempt={} reason={}",
                        taskNo, failCode, attempt.get(), e.getMessage());
            }
            if (i < FrameConstants.FAIL_NOTIFY_MAX_ATTEMPTS - 1) {
                try {
                    Thread.sleep(FrameConstants.FAIL_NOTIFY_RETRY_BACKOFF_MS[Math.min(i, FrameConstants.FAIL_NOTIFY_RETRY_BACKOFF_MS.length - 1)]);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
        log.error("失败通知重试耗尽：taskNo={} failCode={}", taskNo, failCode);
    }

    /**
     * 【方法职责】判断控制面响应体是否表示通知已受理。
     *
     * <p>【业务行为】空响应体视为成功；响应为 JSON 且含 code 字段时仅 code=200 视为成功；
     * 响应不是 JSON 时按 HTTP 200 已送达视为成功。
     *
     * <p>【前置条件】调用方已确认 HTTP 状态码为 200。
     * <p>【后置条件】返回是否视为成功，不修改任何状态。
     * <p>【异常语义】JSON 解析异常不向外抛出，按成功处理。
     * <p>【副作用】无。
     * <p>【能力边界】只做响应体成功判定，不负责重试与日志记录。
     *
     * @param body 控制面响应体，可为 null 或空白
     * @return true 表示控制面已受理；false 表示响应明确返回非 200 业务码
     */
    private boolean isSuccessCode(String body) {
        if (body == null || body.isBlank()) {
            return true;
        }
        try {
            JsonNode node = objectMapper.readTree(body);
            JsonNode code = node.get("code");
            return code == null || code.asInt() == 200;
        } catch (Exception e) {
            // 响应不是 JSON：HTTP 200 已足够表达控制面收到
            return true;
        }
    }

    /**
     * 【方法职责】应用关闭时立即终止异步通知执行器。
     *
     * <p>【业务行为】调用 shutdownNow 取消尚未执行的发送任务，并中断正在执行的发送线程。
     *
     * <p>【前置条件】由 Spring 容器在销毁阶段调用，可重复调用。
     * <p>【后置条件】执行器进入终止态，未发送的通知不再投递。
     * <p>【异常语义】无显式异常；重复调用由执行器自身保证安全。
     * <p>【副作用】数据持久化：无；状态变化：执行器终止；外部交互：无；消息与任务：无；
     * 文件及资源：释放执行器线程。
     * <p>【能力边界】只关闭通知执行器，不涉及其他长连接资源。
     */
    @PreDestroy
    public void shutdown() {
        executor.shutdownNow();
    }
}
