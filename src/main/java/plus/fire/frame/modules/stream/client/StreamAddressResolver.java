package plus.fire.frame.modules.stream.client;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.stream.domain.DeviceInfo;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 视频云取址接口的防腐层——<b>外部协议的翻译只在这里发生</b>。
 *
 * <p>视频云的三件事必须一起改、一起测，所以收在同一个类里：</p>
 * <ol>
 *   <li>请求体结构：{@code parmdata{memberkey, deviceid, protocolType}}，字段顺序即签名顺序</li>
 *   <li>签名：把 parmdata 按插入序序列化后前后拼约定盐，取 32 位大写 MD5（与控制面 {@code Md5Utils} 同算法）</li>
 *   <li>业务码：{@code 1} 成功 / {@code 0} 失败 / {@code -1} 设备离线——与本项目 R 的 code 语义无关，必须在这里翻成失败码</li>
 * </ol>
 *
 * <p>本类<b>只负责取回一个 URL 字符串</b>，"这个地址还能用多久""要不要缓存"属于
 * {@code StreamAddressService} 的策略，不在这里算：协议层不该知道缓存的档位。</p>
 */
@Slf4j
@Component
public class StreamAddressResolver {

    private final FrameProperties properties;

    /**
     * 用 JDK 自带的 HttpClient：取址是一次同步 POST，没必要为它引一个 HTTP 客户端依赖
     * （AGENTS.md §10「能用 JDK 原生就不引三方包」）。建连超时取 {@code VIDEO_CLOUD_TIMEOUT_SECONDS}，
     * 整体请求超时在每次请求上再设一次，避免连接被视频云半开连接无限吊住。
     */
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(FrameConstants.VIDEO_CLOUD_TIMEOUT_SECONDS))
            .build();

    public StreamAddressResolver(FrameProperties properties) {
        this.properties = properties;
    }

    /**
     * 调一次视频云，取回 flv 地址。
     *
     * <p>失败不重试：重试不会让地址变好，只会让同一台设备在一轮调度里反复打视频云接口。
     * 失败原因统一转成 {@link FrameException}，由调用方按失败码 2 / 3 收口。</p>
     */
    public String fetchFlvUrl(DeviceInfo device) {
        FrameProperties.VideoCloud cloud = properties.getVideoCloud();
        if (cloud == null || StrUtil.isBlank(cloud.getUrl()) || StrUtil.isBlank(cloud.getAppKey())) {
            // 配置项缺失在启动自检里已经拦过一次；这里再判是因为回滚开关可能中途改动
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID, "未配置视频云地址或 appKey");
        }
        String body = buildRequestBody(device);
        // appKey 按视频云约定拼在 query 上，不打日志：它是凭证的一部分
        String apiUrl = cloud.getUrl() + FrameConstants.VIDEO_CLOUD_MEDIA_PLAY_PATH + cloud.getAppKey();
        String response;
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(apiUrl))
                    .timeout(Duration.ofSeconds(FrameConstants.VIDEO_CLOUD_TIMEOUT_SECONDS))
                    .header("Content-Type", "application/json;charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> httpResponse = CLIENT.send(request,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (httpResponse.statusCode() != 200) {
                throw new FrameException(FrameConstants.FAIL_STREAM_INVALID,
                        "取址接口 HTTP " + httpResponse.statusCode());
            }
            response = httpResponse.body();
        } catch (IOException e) {
            e.printStackTrace();
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID, "取址请求异常：" + e.getClass().getSimpleName());
        } catch (InterruptedException e) {
            // 恢复中断标记，否则上游的停机流程收不到信号
            Thread.currentThread().interrupt();
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID, "取址请求被中断");
        }
        return parseFlvUrl(response, device.deviceCode());
    }

    /** 组装请求体；可见性放到包级是为了让单测直接比对请求串与签名，不必起 HTTP */
    static String buildRequestBody(DeviceInfo device) {
        Map<String, Object> parmdata = buildParmdata(device);
        JSONObject body = JSONUtil.createObj();
        body.set(FrameConstants.VIDEO_CLOUD_FIELD_PARMDATA, parmdata);
        body.set(FrameConstants.VIDEO_CLOUD_FIELD_SIGN, sign(parmdata));
        return body.toString();
    }

    /**
     * 组装签名用的 parmdata——<b>字段顺序就是签名顺序</b>。
     *
     * <p>单独抽出来是因为签名与请求体必须用同一份数据：如果测试自己造一份、
     * 生产再造一份，两份顺序一旦不一致，测试永远绿而线上永远验签失败（ALI-04）。</p>
     */
    static Map<String, Object> buildParmdata(DeviceInfo device) {
        Map<String, Object> parmdata = new LinkedHashMap<>();
        parmdata.put("memberkey", device.memberKey());
        parmdata.put("deviceid", device.deviceId());
        parmdata.put(FrameConstants.VIDEO_CLOUD_PROTOCOL_FIELD, FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV);
        return parmdata;
    }

    /**
     * 视频云签名：{@code MD5(约定盐 + parmdata 的 JSON)}，32 位大写。
     *
     * <p>序列化方式必须与请求体完全一致（同一份 {@code JSONUtil}、同一个 Map 插入序），
     * 少一个空格或换个字段顺序都会验签失败，所以签名与建请求体放在一起。</p>
     */
    static String sign(Map<String, Object> parmdata) {
        String payload = JSONUtil.toJsonStr(parmdata);
        byte[] digest;
        try {
            MessageDigest md5 = MessageDigest.getInstance("MD5");
            digest = md5.digest((FrameConstants.VIDEO_CLOUD_SIGN_SALT + payload).getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            // MD5 是 JDK 必备算法，取不到说明运行环境被裁剪过，属于系统级故障，不该静默降级
            throw new IllegalStateException("MD5 摘要不可用，无法计算视频云签名", e);
        }
        StringBuilder hex = new StringBuilder(digest.length * 2);
        for (byte b : digest) {
            hex.append(Character.toUpperCase(Character.forDigit((b >> 4) & 0xF, 16)));
            hex.append(Character.toUpperCase(Character.forDigit(b & 0xF, 16)));
        }
        return hex.toString();
    }

    /**
     * 把视频云响应体翻译成地址或失败码。
     *
     * <p>业务码优先于 HTTP 状态：视频云用 200 回 {@code code=0} 表示取址失败，
     * 只看 HTTP 会把失败当成功。</p>
     */
    static String parseFlvUrl(String response, String deviceCode) {
        if (StrUtil.isBlank(response)) {
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID, "取址无响应");
        }
        JSONObject json;
        try {
            json = JSONUtil.parseObj(response);
        } catch (RuntimeException e) {
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID, "取址响应不是合法 JSON");
        }
        String code = json.getStr(FrameConstants.VIDEO_CLOUD_FIELD_CODE);
        if (FrameConstants.VIDEO_CLOUD_CODE_OFFLINE.equals(code)) {
            throw new FrameException(FrameConstants.FAIL_DEVICE_OFFLINE, "设备离线（视频云业务码 -1）");
        }
        if (!FrameConstants.VIDEO_CLOUD_CODE_SUCCESS.equals(code)) {
            String msg = json.getStr(FrameConstants.VIDEO_CLOUD_FIELD_MSG);
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID,
                    "取址失败（业务码 " + code + "）" + (StrUtil.isBlank(msg) ? "" : "：" + msg));
        }
        JSONObject result = json.getJSONObject(FrameConstants.VIDEO_CLOUD_FIELD_RESULT);
        String flvUrl = result == null ? null : result.getStr(FrameConstants.VIDEO_CLOUD_FIELD_FLV_URI);
        if (StrUtil.isBlank(flvUrl)) {
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID, "取址成功但未返回 flvuri");
        }
        log.debug("视频云取址成功 deviceCode={}", deviceCode);
        return flvUrl;
    }
}
