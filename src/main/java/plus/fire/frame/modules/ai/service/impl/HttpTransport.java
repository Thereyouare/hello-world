package plus.fire.frame.modules.ai.service.impl;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.ai.entity.Request;
import plus.fire.frame.modules.ai.model.AiResult;

/**
 * 算法调用的 HTTP 传输层：按建连超时缓存客户端、发一次请求、把异常归成失败码。
 *
 * <p>只做传输，不认报文。方法、地址、头、体全部由模板协议拼好放进 {@link Request}，
 * 这里照单发送——写死任何一种方法或体形态都会让某一类平台接口彻底用不了。</p>
 *
 * <p>按建连超时缓存 {@link HttpClient}：它的建连超时在构造时就固定，而超时来自任务快照、
 * 每个任务可能不同。每个客户端自带连接池与 selector 线程，不能按次新建。</p>
 */
final class HttpTransport {

    private final Map<Integer, HttpClient> clients = new ConcurrentHashMap<>();

    /**
     * 发一次请求。
     *
     * <p>成功与失败都写回 {@code result}：状态码、原始响应、失败码、错误文案。
     * 调用方只看 {@link Outcome#OK} 决定要不要判结论。</p>
     *
     * @param connectTimeoutSeconds 建连超时（秒），来自任务快照
     * @param request               模板协议拼好的请求（方法/地址/头/体）
     * @param result                调用结果载体
     */
    Outcome exchange(int connectTimeoutSeconds, Request request, AiResult result) {
        HttpRequest.Builder head = HttpRequest.newBuilder(URI_CREATE(request.url));
        boolean hasContentType = false;
        for (Map.Entry<String, String> e : request.headers.entrySet()) {
            if (e.getKey() == null || e.getKey().isEmpty()) {
                continue;
            }
            head.header(e.getKey(), e.getValue() == null ? "" : e.getValue());
            if ("Content-Type".equalsIgnoreCase(e.getKey())) {
                hasContentType = true;
            }
        }
        // 传输类型以清单里显式配置的 Content-Type 为准；清单没配才用模板算出来的（multipart 已带 boundary）
        if (!hasContentType && request.contentType != null && !request.contentType.isEmpty()) {
            head.setHeader("Content-Type", request.contentType);
        }
        HttpRequest requestMessage = head
                .timeout(Duration.ofSeconds(result.getTimeoutSeconds()))
                .method(request.method, publisher(request))
                .build();
        String interfaceName = result.getInterfaceName();
        try {
            HttpResponse<String> response = client(connectTimeoutSeconds)
                    .send(requestMessage, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            result.setHttpStatus(response.statusCode());
            result.setRawResponse(truncate(response.body(), FrameConstants.AI_RESPONSE_LOG_LIMIT));
            if (response.statusCode() != 200) {
                result.setSuccess(false);
                result.setFailReason(AiResult.FAIL_HTTP);
                result.setErrorMsg(interfaceName + "返回 HTTP " + response.statusCode());
                return Outcome.RETRYABLE;
            }
            return Outcome.OK;
        } catch (HttpTimeoutException e) {
            result.setSuccess(false);
            result.setFailReason(AiResult.FAIL_TIMEOUT);
            result.setErrorMsg(interfaceName + "调用超时 " + result.getTimeoutSeconds() + "s");
            return Outcome.RETRYABLE;
        } catch (InterruptedException e) {
            // 停机时线程被中断：保留中断标记交给上层收尾，这里不再重试
            Thread.currentThread().interrupt();
            result.setSuccess(false);
            result.setFailReason(AiResult.FAIL_HTTP);
            result.setErrorMsg("算法调用被中断");
            return Outcome.ABORTED;
        } catch (Exception e) {
            result.setSuccess(false);
            result.setFailReason(AiResult.FAIL_HTTP);
            result.setErrorMsg(interfaceName + "调用异常：" + e.getClass().getSimpleName() + " " + e.getMessage());
            return Outcome.RETRYABLE;
        }
    }

    /**
     * 请求体：multipart 用原始字节（请求体摘要就是按这份字节算的，不能二次编码）；
     * 空体走 noBody，避免给 GET 也挂一个 Content-Length: 0 的实体。
     */
    private HttpRequest.BodyPublisher publisher(Request request) {
        if (request.bodyBytes != null) {
            return HttpRequest.BodyPublishers.ofByteArray(request.bodyBytes);
        }
        if (request.bodyText == null || request.bodyText.isEmpty()) {
            return HttpRequest.BodyPublishers.noBody();
        }
        return HttpRequest.BodyPublishers.ofString(request.bodyText, StandardCharsets.UTF_8);
    }

    private HttpClient client(int connectTimeoutSeconds) {
        return clients.computeIfAbsent(connectTimeoutSeconds, seconds -> HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(seconds))
                .build());
    }

    /** 响应截断：超长只留前缀，排障够用且不撑爆日志表 */
    private static String truncate(String text, int max) {
        if (text == null || text.length() <= max) {
            return text;
        }
        return text.substring(0, max);
    }

    /** 单次尝试的结局：拿到 200、可重试、被中断（中断后不再重试） */
    enum Outcome {
        OK,
        RETRYABLE,
        ABORTED
    }

    /** URI 解析失败的报错要带原始地址片段（不含 query 与密钥），否则排障只有一句笼统的 IllegalArgumentException */
    private static java.net.URI URI_CREATE(String url) {
        try {
            return java.net.URI.create(url);
        } catch (RuntimeException e) {
            throw new IllegalStateException("算法地址不合法：" + e.getMessage());
        }
    }
}
