package plus.fire.frame.modules.ai.client;

import cn.hutool.core.util.HexUtil;
import cn.hutool.core.util.IdUtil;
import cn.hutool.crypto.digest.DigestUtil;
import cn.hutool.crypto.digest.HMac;
import cn.hutool.crypto.digest.HmacAlgorithm;
import cn.hutool.json.JSONConfig;
import cn.hutool.json.JSONArray;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.ai.entity.Request;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * 模板协议：按快照把一次识别请求拼出来（不发请求，发送交给 {@link HttpTransport}）。
 *
 * <p>执行端不认识任何具体平台的报文：参数放哪、值从哪来、头怎么签，全部由快照的
 * 「输入参数 + 鉴权与传输」两段决定，这里只做机械拼装。求值顺序：
 * 参数 → body/query/path/form/multipart/cookie → 签名 → 请求头清单。
 * ts / nonce 整次请求只生成一次，请求体参数与签名原串必须同值——
 * 两处各拼一份时间戳是平台验签失败的头号原因。</p>
 *
 * <p>鉴权头一律走请求头清单（auth.headers）：清单为空即不带鉴权头，没有旧四件套兜底路径。</p>
 */
public final class TemplateProtocol {

    private TemplateProtocol() {
    }

    /** multipart 的一个分段：文件段用原始字节，文本段可再包一层外壳 */
    private record MultipartPart(String name, String value, String wrap, byte[] file) {
    }

    /**
     * 按快照拼一次请求。
     *
     * @param spec      快照算法项（algo_json 里的一条，三段配置齐全）
     * @param image     抓帧图片字节，算法无图片参数时可为 null
     * @param secrets   信封解密后的密钥表（appKey 槽位），不进快照不进日志
     * @param deviceCtx 设备运行时上下文：deviceCode/deviceName/nodeCode/frameNo/taskNo/grabTime
     * @return 请求（未发送）
     */
    public static Request assemble(AlgorithmSpec spec, byte[] image,
                                   Map<String, String> secrets, Map<String, String> deviceCtx) {
        AlgorithmSpec.AuthSpec auth = spec.getAuth() == null ? new AlgorithmSpec.AuthSpec() : spec.getAuth();

        Request req = new Request();
        req.method = methodName(auth.getHttpMethod());
        req.contentType = orDefault(specContentType(auth), "application/json");

        // ts / nonce 只生成一次：请求体参数与签名原串共用同一个值
        Map<String, String> variables = new LinkedHashMap<>();
        long now = System.currentTimeMillis();
        variables.put("ts", FrameConstants.ALGO_TS_UNIT_SECONDS.equals(auth.getTsUnit())
                ? String.valueOf(now / 1000) : String.valueOf(now));
        variables.put("nonce", IdUtil.fastSimpleUUID());

        // ---- 参数求值 + 六处写入 ----
        JSONObject body = new JSONObject();
        Map<String, String> query = new LinkedHashMap<>();
        Map<String, String> cookies = new LinkedHashMap<>();
        Map<String, String> formFields = new LinkedHashMap<>();
        StringBuilder pathAppend = new StringBuilder();
        List<MultipartPart> multipartParts = new ArrayList<>();

        // 容器先建：没有子节点的容器也要出现在请求体里，平台才认得出结构
        for (AlgorithmSpec.ParamSpec p : spec.getParams()) {
            if (isBody(p) && isContainer(p) && notBlank(p.getParamKey())) {
                writeContainer(body, p.getParamKey(), FrameConstants.ALGO_NODE_ARRAY.equals(p.getNodeType()));
            }
        }
        for (AlgorithmSpec.ParamSpec p : spec.getParams()) {
            if (isContainer(p)) {
                continue;
            }
            String value = resolveParam(p, spec, image, secrets, deviceCtx, variables);
            // 变量表：paramKey 与 varName 都登记，请求头引用项按任一键名取
            if (notBlank(p.getParamKey())) {
                variables.put(p.getParamKey(), value);
            }
            if (notBlank(p.getVarName())) {
                variables.put(p.getVarName(), value);
            }
            String requiredMark = orDefault(p.getNeedInput(), p.getRequired());
            if (value.isEmpty() && FrameConstants.ALGO_FLAG_YES.equals(requiredMark)) {
                req.emptyParams.add(notBlank(p.getParamKey()) ? p.getParamKey() : orDefault(p.getKeySegment(), ""));
            }
            writePosition(p, value, image, body, query, cookies, formFields, pathAppend, multipartParts);
        }
        if (!cookies.isEmpty()) {
            // cookie 按 k=v; k2=v2 原样拼接，不做 URL 编码
            StringBuilder cookie = new StringBuilder();
            cookies.forEach((k, v) -> {
                if (!cookie.isEmpty()) {
                    cookie.append("; ");
                }
                cookie.append(k).append('=').append(v);
            });
            req.headers.put("Cookie", cookie.toString());
        }

        String requestPath = pathOf(spec.getApiUrl(), pathAppend.toString());
        String bodyText = body.isEmpty() ? "" : body.toString();
        String payload;
        byte[] payloadBytes = null;
        if ("multipart/form-data".equals(req.contentType)) {
            String boundary = "algo-" + IdUtil.fastSimpleUUID();
            req.contentType = "multipart/form-data; boundary=" + boundary;
            payloadBytes = renderMultipart(multipartParts, boundary);
            payload = null;
        } else if ("application/x-www-form-urlencoded".equals(req.contentType)) {
            payload = toQuery(formFields);
        } else {
            payload = bodyText;
        }

        // ---- 签名（请求头清单求值之前算好，供签名结果段使用） ----
        String[] sign = sign(auth, spec, secrets, query, bodyText, variables, requestPath);
        req.signSource = sign[0];
        req.signResult = sign[1];

        // ---- 请求头清单求值：鉴权头全部走清单，清单为空即不带鉴权头 ----
        if (auth.getHeaders() != null && !auth.getHeaders().isEmpty()) {
            evaluateHeaderRows(auth.getHeaders(), spec, secrets, req.headers, variables, new RuntimeCtx(
                    req.method, requestPath, canonicalQuery(query), payloadBytes, bodyText,
                    sign[1], req.contentType));
        }

        // URL：apiUrl + path + query
        StringBuilder url = new StringBuilder(orDefault(spec.getApiUrl(), ""));
        if (!pathAppend.isEmpty()) {
            String base = url.toString();
            url = new StringBuilder(base.endsWith("/") ? base.substring(0, base.length() - 1) : base).append(pathAppend);
        }
        if (!query.isEmpty()) {
            url.append(url.toString().contains("?") ? "&" : "?").append(toQuery(query));
        }
        req.url = url.toString();
        req.bodyText = payload;
        req.bodyBytes = payloadBytes;
        return req;
    }

    /** 单段求值上下文：method/path/query 与签名要素同源，bodyBytes 是 multipart 原始字节 */
    private record RuntimeCtx(String method, String path, String canonicalQuery,
                              byte[] bodyBytes, String bodyText, String signature, String contentType) {
    }

    // ==================== 参数求值 ====================

    /** 按取值来源求叶子值；valueWrap 外壳在此统一应用 */
    private static String resolveParam(AlgorithmSpec.ParamSpec p, AlgorithmSpec spec, byte[] image,
                                       Map<String, String> secrets, Map<String, String> deviceCtx,
                                       Map<String, String> variables) {
        String source = orDefault(p.getValueSource(), "");
        String value;
        switch (source) {
            case FrameConstants.ALGO_SRC_IMAGE -> {
                // 图片：URL 形态用配置地址；multipart 形态值进分段（这里不给文本）；其余编 base64
                String mode = orDefault(p.getImageMode(), FrameConstants.ALGO_IMAGE_RAW_BASE64);
                if (FrameConstants.ALGO_IMAGE_URL.equals(mode)) {
                    value = orDefault(p.getFixedValue(), "");
                } else if (FrameConstants.ALGO_IMAGE_MULTIPART.equals(mode)) {
                    value = "";
                } else {
                    String b64 = image == null ? "" : Base64.getEncoder().encodeToString(image);
                    value = FrameConstants.ALGO_IMAGE_DATA_URI.equals(mode)
                            ? "data:image/jpeg;base64," + b64 : b64;
                }
            }
            case FrameConstants.ALGO_SRC_FIXED, FrameConstants.ALGO_SRC_FIXED_ENCRYPTED ->
                    value = orDefault(p.getFixedValue(), "");
            case FrameConstants.ALGO_SRC_SECRET ->
                    value = secrets.getOrDefault(orDefault(p.getSecretRef(), "appKey"), "");
            case FrameConstants.ALGO_SRC_ALGO_NAME -> value = orDefault(spec.getName(), "");
            case FrameConstants.ALGO_SRC_ALGO_VERSION -> value = orDefault(spec.getVersion(), "");
            case FrameConstants.ALGO_SRC_DEVICE_CODE -> value = deviceCtx.getOrDefault("deviceCode", "");
            case FrameConstants.ALGO_SRC_DEVICE_NAME -> value = deviceCtx.getOrDefault("deviceName", "");
            case FrameConstants.ALGO_SRC_NODE_CODE -> value = deviceCtx.getOrDefault("nodeCode", "");
            case FrameConstants.ALGO_SRC_FRAME_NO -> value = deviceCtx.getOrDefault("frameNo", "");
            case FrameConstants.ALGO_SRC_TASK_NO -> value = deviceCtx.getOrDefault("taskNo", "");
            case FrameConstants.ALGO_SRC_GRAB_TIME -> value = deviceCtx.getOrDefault("grabTime", "");
            case FrameConstants.ALGO_SRC_TS -> value = orDefault(variables.get("ts"), "");
            case FrameConstants.ALGO_SRC_NONCE -> value = orDefault(variables.get("nonce"), "");
            case FrameConstants.ALGO_SRC_EXPR -> value = orDefault(p.getValueExpr(), "");
            default -> value = "";
        }
        String wrap = orDefault(p.getValueWrap(), "");
        return wrap.isEmpty() ? value : wrap.replace("${v}", value);
    }

    /** 六处写入：body 3 query 4 path 5 form 6 multipart 7 cookie（请求头全部走清单） */
    private static void writePosition(AlgorithmSpec.ParamSpec p, String value, byte[] image, JSONObject body,
                                      Map<String, String> query, Map<String, String> cookies,
                                      Map<String, String> formFields, StringBuilder pathAppend,
                                      List<MultipartPart> multipartParts) {
        String type = orDefault(p.getParamType(), FrameConstants.ALGO_PARAM_BODY);
        String key = orDefault(p.getKeySegment(), "");
        switch (type) {
            case FrameConstants.ALGO_PARAM_QUERY -> query.put(key, value);
            case FrameConstants.ALGO_PARAM_PATH -> pathAppend.append('/').append(value);
            case FrameConstants.ALGO_PARAM_FORM -> formFields.put(key, value);
            case FrameConstants.ALGO_PARAM_MULTIPART -> {
                // 图片文件段用原始字节，不能把 base64 文本塞进文件段
                multipartParts.add(new MultipartPart(key, value, orDefault(p.getValueWrap(), ""),
                        isImage(p) ? image : null));
            }
            case FrameConstants.ALGO_PARAM_COOKIE -> cookies.put(key, value);
            default -> {
                // body：按全路径写值，nodeType 决定 JSON 值类型
                write(body, orDefault(p.getParamKey(), ""), wrapValue(value, p.getNodeType()));
            }
        }
    }

    private static boolean isContainer(AlgorithmSpec.ParamSpec p) {
        return FrameConstants.ALGO_NODE_OBJECT.equals(p.getNodeType())
                || FrameConstants.ALGO_NODE_ARRAY.equals(p.getNodeType());
    }

    private static boolean isImage(AlgorithmSpec.ParamSpec p) {
        return "2".equals(p.getParamCategory()) || FrameConstants.ALGO_SRC_IMAGE.equals(p.getValueSource());
    }

    private static boolean isBody(AlgorithmSpec.ParamSpec p) {
        return FrameConstants.ALGO_PARAM_BODY.equals(p.getParamType());
    }

    // ==================== JSON 路径写入（读侧在 ResultDecoder，规则同一套） ====================

    /** 把值写入目标 JSON 树：数组下标跨越时中间补 null，避免稀疏结构把平台搞糊涂 */
    private static void write(Object root, String path, Object value) {
        if (root == null || !notBlank(path)) {
            return;
        }
        List<Object> segments = parseSegments(path);
        if (segments.isEmpty()) {
            return;
        }
        Object current = root;
        for (int i = 0; i < segments.size(); i++) {
            Object seg = segments.get(i);
            boolean last = i == segments.size() - 1;
            if (seg instanceof Integer index) {
                JSONArray arr = (JSONArray) current;
                // 数组补 null 有上界：下标异常（解析错位/超大值）直接失败收口，避免补 null 补到天荒地老
                if (index < 0 || index > MAX_ARRAY_INDEX) {
                    throw new IllegalArgumentException("数组下标越界 path=" + path + " index=" + index);
                }
                while (arr.size() <= index) {
                    // 数组已按 ignoreNullValue=false 构造（见 newBodyArray），双参 add 能把真正的 null 补进列表；
                    // 单参 add(null) 会被 JSONUtil.wrap 归一成"不添加"，size 永不增长导致死循环
                    arr.add(arr.size(), null);
                }
                if (last) {
                    arr.set(index, value);
                    return;
                }
                current = descend(arr.get(index), segments.get(i + 1), arr, index);
            } else {
                JSONObject obj = (JSONObject) current;
                String key = (String) seg;
                if (last) {
                    obj.set(key, value);
                    return;
                }
                current = descend(obj.get(key), segments.get(i + 1), obj, key);
            }
        }
    }

    /** 请求体数组专用构造：默认 JSONArray 忽略 null 值（ignoreNullValue=true），稀疏补位会被静默吞掉，必须显式关掉 */
    private static JSONArray newBodyArray() {
        return new JSONArray(JSONConfig.create().setIgnoreNullValue(false));
    }

    /** 写入中途下钻：下一层不存在时按「下一段是下标还是键名」决定建数组还是对象 */
    private static Object descend(Object next, Object nextSeg, Object parent, Object key) {
        if (next instanceof JSONObject || next instanceof JSONArray) {
            return next;
        }
        Object created = nextSeg instanceof Integer ? newBodyArray() : new JSONObject();
        if (parent instanceof JSONArray arr) {
            arr.set((Integer) key, created);
        } else {
            ((JSONObject) parent).set((String) key, created);
        }
        return created;
    }

    /** 容器先建：没有子节点的容器也要出现在请求体里 */
    private static void writeContainer(JSONObject root, String path, boolean isArray) {
        write(root, path, isArray ? newBodyArray() : new JSONObject());
    }

    /** 按节点类型包装：数字去尾零、布尔 "1" 也算 true、对象/数组按 JSON 解析（失败按字符串写） */
    private static Object wrapValue(String value, String nodeType) {
        if (value == null) {
            return null;
        }
        String text = value.toString();
        if (!notBlank(nodeType) || FrameConstants.ALGO_NODE_CHAR.equals(nodeType)) {
            return text;
        }
        return switch (nodeType) {
            case FrameConstants.ALGO_NODE_NUMBER -> {
                try {
                    // 必须返回数值对象：hutool 收到 String 一律按字符串渲染（带引号），数字型会退化为 "123"
                    yield new BigDecimal(new BigDecimal(text.trim()).stripTrailingZeros().toPlainString());
                } catch (NumberFormatException e) {
                    yield text;
                }
            }
            case FrameConstants.ALGO_NODE_BOOL ->
                    Boolean.parseBoolean(text.trim()) || "1".equals(text.trim());
            case FrameConstants.ALGO_NODE_OBJECT, FrameConstants.ALGO_NODE_ARRAY -> {
                try {
                    yield JSONUtil.parse(text);
                } catch (Exception e) {
                    yield text;
                }
            }
            default -> text;
        };
    }

    /** 路径拆段：字符串键 或 整数下标 */
    private static List<Object> parseSegments(String path) {
        List<Object> segments = new ArrayList<>();
        if (!notBlank(path)) {
            return segments;
        }
        java.util.regex.Matcher m = SEGMENT_PATTERN.matcher(path);
        while (m.find()) {
            if (m.group(1) != null) {
                segments.add(m.group(1));
            } else {
                segments.add(Integer.valueOf(m.group(2)));
            }
        }
        return segments;
    }

    /** 键名里的路径段：name 或 [N] */
    private static final java.util.regex.Pattern SEGMENT_PATTERN =
            java.util.regex.Pattern.compile("([^.\\[\\]]+)|\\[(\\d+)]");

    /** 数组下标上界：业务路径不会超过它；超出视为算法参数配置错误，快速失败而不是无限补 null */
    private static final int MAX_ARRAY_INDEX = 10_000;

    // ==================== 请求头清单求值 ====================

    /** 逐行求值：停用行跳过；行值 = 各段按 sep 拼接；变量行只进行值表，不写 HTTP 请求头 */
    private static void evaluateHeaderRows(List<AlgorithmSpec.HeaderRow> rows, AlgorithmSpec spec,
                                           Map<String, String> secrets, Map<String, String> headers,
                                           Map<String, String> variables, RuntimeCtx ctx) {
        Map<String, String> rowValues = new LinkedHashMap<>();
        for (AlgorithmSpec.HeaderRow row : rows) {
            if (row.getEnabled() != null && !row.getEnabled()) {
                continue;
            }
            String name = orDefault(row.getName(), "");
            String sep = orDefault(row.getSep(), "&");
            StringBuilder real = new StringBuilder();
            List<AlgorithmSpec.Segment> segments = row.getSegments() == null ? List.of() : row.getSegments();
            for (int i = 0; i < segments.size(); i++) {
                if (i > 0) {
                    real.append(sep);
                }
                real.append(evalSegment(segments.get(i), spec, secrets, variables, rowValues, headers, ctx));
            }
            rowValues.put(name, real.toString());
            boolean send = row.getSend() == null || row.getSend();
            if (send && !name.isEmpty()) {
                headers.put(name, real.toString());
            }
        }
    }

    /** 段求值：按段类型取真实值，再按配置叠加段级加密 */
    private static String evalSegment(AlgorithmSpec.Segment seg, AlgorithmSpec spec,
                                      Map<String, String> secrets, Map<String, String> variables,
                                      Map<String, String> rowValues, Map<String, String> headers, RuntimeCtx ctx) {
        String type = orDefault(seg.getType(), "");
        String real;
        switch (type) {
            case FrameConstants.ALGO_SEG_TEXT -> real = orDefault(seg.getText(), "");
            case FrameConstants.ALGO_SEG_REF -> {
                String refSep = orDefault(seg.getRefSep(), "&");
                List<AlgorithmSpec.RefItem> refs = seg.getRefs() == null ? List.of() : seg.getRefs();
                StringBuilder r = new StringBuilder();
                for (int i = 0; i < refs.size(); i++) {
                    if (i > 0) {
                        r.append(refSep);
                    }
                    r.append(evalRef(refs.get(i), spec, secrets, variables, rowValues, headers, ctx));
                }
                real = r.toString();
            }
            case FrameConstants.ALGO_SEG_TS ->
                    real = timestamp(seg.getUnit(), seg.getOffset(), seg.getFormat());
            case FrameConstants.ALGO_SEG_NONCE -> real = nonce(seg.getMode(), seg.getLength());
            case FrameConstants.ALGO_SEG_KEY -> real = keyField(spec, secrets, seg.getKeyRef());
            case FrameConstants.ALGO_SEG_SIGN -> real = orEmpty(ctx.signature());
            case FrameConstants.ALGO_SEG_METHOD -> real = ctx.method();
            case FrameConstants.ALGO_SEG_PATH -> real = ctx.path();
            case FrameConstants.ALGO_SEG_CANONICAL_QUERY -> real = ctx.canonicalQuery();
            case FrameConstants.ALGO_SEG_BODY_DIGEST -> real = bodyDigest(ctx, seg.getDigestAlg());
            case FrameConstants.ALGO_SEG_RUNTIME_HEADER ->
                    real = runtimeHeader(headers, ctx.contentType(), seg.getRuntimeHeader());
            default -> real = "";
        }
        AlgorithmSpec.Encrypt enc = seg.getEncrypt();
        return enc == null ? real : encryptValue(real, enc, spec, secrets, rowValues);
    }

    /** 引用项求值（段类型 2 内部的 12 种引用类别） */
    private static String evalRef(AlgorithmSpec.RefItem ref, AlgorithmSpec spec,
                                  Map<String, String> secrets, Map<String, String> variables,
                                  Map<String, String> rowValues, Map<String, String> headers, RuntimeCtx ctx) {
        String kind = orDefault(ref.getKind(), "");
        return switch (kind) {
            case FrameConstants.ALGO_REF_TEXT -> orDefault(ref.getValue(), "");
            case FrameConstants.ALGO_REF_PARAM -> variables.getOrDefault(orDefault(ref.getValue(), ""), "");
            case FrameConstants.ALGO_REF_ROW -> rowValues.getOrDefault(orDefault(ref.getValue(), ""), "");
            case FrameConstants.ALGO_REF_TS -> timestamp(FrameConstants.ALGO_TS_UNIT_SECONDS, null,
                    FrameConstants.ALGO_TS_UNIT_SECONDS);
            case FrameConstants.ALGO_REF_NONCE -> nonce("2", null);
            case FrameConstants.ALGO_REF_KEY -> keyField(spec, secrets, ref.getValue());
            case FrameConstants.ALGO_REF_SIGN -> orEmpty(ctx.signature());
            case FrameConstants.ALGO_REF_METHOD -> ctx.method();
            case FrameConstants.ALGO_REF_PATH -> ctx.path();
            case FrameConstants.ALGO_REF_QUERY -> ctx.canonicalQuery();
            case FrameConstants.ALGO_REF_DIGEST -> bodyDigest(ctx, ref.getDigestAlg());
            case FrameConstants.ALGO_REF_RUNTIME_HEADER ->
                    runtimeHeader(headers, ctx.contentType(), ref.getValue());
            default -> "";
        };
    }

    /** 段级加密：MD5 / SHA256 / HMAC 系；HMAC 密钥二选一（密钥字段或引用前面行的值，支持两轮 HMAC） */
    private static String encryptValue(String content, AlgorithmSpec.Encrypt enc, AlgorithmSpec spec,
                                       Map<String, String> secrets, Map<String, String> rowValues) {
        byte[] plain = orEmpty(content).getBytes(StandardCharsets.UTF_8);
        String alg = orDefault(enc.getAlg(), FrameConstants.ALGO_DIGEST_MD5);
        byte[] hmacKey = hmacKeyOf(enc.getKeySource(), enc.getKeyRowRef(), enc.getSecretRef(),
                spec, secrets, rowValues);
        byte[] digest = digest(alg, plain, hmacKey);
        return encodeDigest(digest, enc.getOutput());
    }

    /** HMAC 密钥：引用行值（两轮 HMAC）或密钥字段 */
    private static byte[] hmacKeyOf(String keySource, String keyRowRef, String secretRef, AlgorithmSpec spec,
                                    Map<String, String> secrets, Map<String, String> rowValues) {
        String key = FrameConstants.ALGO_KEY_SRC_ROW.equals(keySource)
                ? rowValues.getOrDefault(orDefault(keyRowRef, ""), "")
                : keyField(spec, secrets, secretRef);
        return key.getBytes(StandardCharsets.UTF_8);
    }

    /** 摘要：HMAC 系用密钥，散列系忽略密钥（同一处实现，段级加密与签名共用） */
    private static byte[] digest(String alg, byte[] plain, byte[] hmacKey) {
        return switch (orDefault(alg, FrameConstants.ALGO_DIGEST_MD5)) {
            case FrameConstants.ALGO_DIGEST_HMAC_SHA256 ->
                    new HMac(HmacAlgorithm.HmacSHA256, hmacKey).digest(plain);
            case FrameConstants.ALGO_DIGEST_HMAC_SHA1 -> new HMac(HmacAlgorithm.HmacSHA1, hmacKey).digest(plain);
            case FrameConstants.ALGO_DIGEST_HMAC_MD5 -> new HMac(HmacAlgorithm.HmacMD5, hmacKey).digest(plain);
            case FrameConstants.ALGO_DIGEST_SHA256 -> DigestUtil.sha256(plain);
            default -> DigestUtil.md5(plain);
        };
    }

    /** 摘要输出编码：1 小写 hex 2 大写 hex 3 Base64 */
    private static String encodeDigest(byte[] digest, String output) {
        if (FrameConstants.ALGO_DIGEST_OUT_BASE64.equals(output)) {
            return Base64.getEncoder().encodeToString(digest);
        }
        String hex = HexUtil.encodeHexStr(digest);
        return FrameConstants.ALGO_DIGEST_OUT_UPPER_HEX.equals(output) ? hex.toUpperCase() : hex;
    }

    /** 时间戳：1 秒 2 毫秒 + 偏移秒数 + 格式（1 数字 2 ISO8601） */
    private static String timestamp(String unit, Integer offset, String format) {
        long offsetSeconds = offset == null ? 0 : offset;
        long millis = System.currentTimeMillis() + offsetSeconds * 1000L;
        return FrameConstants.ALGO_TS_FORMAT_ISO.equals(format)
                ? Instant.ofEpochMilli(millis).toString()
                : FrameConstants.ALGO_TS_UNIT_SECONDS.equals(unit)
                ? String.valueOf(millis / 1000) : String.valueOf(millis);
    }

    /** 随机串：1 UUID；2/缺省 32 位十六进制；指定长度时按位截取 */
    private static String nonce(String mode, Integer length) {
        if ("1".equals(mode)) {
            return IdUtil.randomUUID();
        }
        int size = length == null ? 0 : length;
        if (size <= 0 || size == 32) {
            return IdUtil.fastSimpleUUID();
        }
        StringBuilder sb = new StringBuilder(size);
        while (sb.length() < size) {
            sb.append(IdUtil.fastSimpleUUID());
        }
        return sb.substring(0, size);
    }

    /** 密钥字段：appId 取快照；appKey/appSecret 同源，从信封密钥表取 */
    private static String keyField(AlgorithmSpec spec, Map<String, String> secrets, String name) {
        String ref = name == null ? "" : name.trim();
        if ("appId".equalsIgnoreCase(ref)) {
            return orDefault(spec.getAppId(), "");
        }
        if (ref.isEmpty() || "appKey".equalsIgnoreCase(ref) || "appSecret".equalsIgnoreCase(ref)) {
            return secrets.getOrDefault("appKey", "");
        }
        return "";
    }

    /** 请求体摘要：multipart 用原始字节，其余用请求体文本；小写 hex */
    private static String bodyDigest(RuntimeCtx ctx, String alg) {
        byte[] bytes = ctx.bodyBytes() != null ? ctx.bodyBytes()
                : orEmpty(ctx.bodyText()).getBytes(StandardCharsets.UTF_8);
        return switch (orDefault(alg, FrameConstants.ALGO_BODY_DIGEST_SHA256)) {
            case FrameConstants.ALGO_BODY_DIGEST_MD5 -> DigestUtil.md5Hex(bytes);
            case FrameConstants.ALGO_BODY_DIGEST_SHA1 -> DigestUtil.sha1Hex(bytes);
            default -> DigestUtil.sha256Hex(bytes);
        };
    }

    /** 运行时请求头：精确匹配 → 大小写不敏感 → Content-Type 用计算出的传输类型兜底 */
    private static String runtimeHeader(Map<String, String> headers, String contentType, String name) {
        String target = name == null ? "" : name.trim();
        if (target.isEmpty()) {
            return "";
        }
        String exact = headers.get(target);
        if (exact != null) {
            return exact;
        }
        for (Map.Entry<String, String> e : headers.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(target)) {
                return orEmpty(e.getValue());
            }
        }
        return "Content-Type".equalsIgnoreCase(target) ? orEmpty(contentType) : "";
    }

    // ==================== 签名 ====================

    /** 签名：要素取值 → signOrder 排序 → signAlg 摘要 → signOutput 编码；ts/nonce 与请求体同一份 */
    private static String[] sign(AlgorithmSpec.AuthSpec auth, AlgorithmSpec spec, Map<String, String> secrets,
                                 Map<String, String> query, String bodyText,
                                 Map<String, String> variables, String requestPath) {
        if (!FrameConstants.ALGO_AUTH_SIGN.equals(auth.getAuthType())) {
            return new String[]{null, null};
        }
        Map<String, String> vars = new LinkedHashMap<>(variables);
        vars.put("method", methodName(auth.getHttpMethod()));
        vars.put("path", requestPath);
        vars.put("query", toQuery(query));
        vars.put("body", orEmpty(bodyText));
        vars.put("appId", orDefault(spec.getAppId(), ""));
        vars.put("appKey", secrets.getOrDefault("appKey", ""));

        // 取要素 + 排序 + 拼接；signSource 声明次序即"指定顺序"
        List<String> keys = new ArrayList<>();
        for (String s : orDefault(auth.getSignSource(), "").split(",")) {
            if (!s.isBlank() && vars.containsKey(s.trim())) {
                keys.add(s.trim());
            }
        }
        String template = orDefault(auth.getSignTemplate(), "");
        StringBuilder sourceBuilder = new StringBuilder();
        if (FrameConstants.ALGO_SIGN_ORDER_TEMPLATE.equals(auth.getSignOrder()) && !template.isEmpty()) {
            // 自定义模板：直接替换 ${key}，覆盖带固定字面量前缀的平台
            String filled = template;
            for (Map.Entry<String, String> e : vars.entrySet()) {
                filled = filled.replace("${" + e.getKey() + "}", e.getValue());
            }
            sourceBuilder.append(filled);
        } else {
            if (FrameConstants.ALGO_SIGN_ORDER_ASCII.equals(auth.getSignOrder())) {
                java.util.Collections.sort(keys);
            }
            for (int i = 0; i < keys.size(); i++) {
                if (i > 0) {
                    sourceBuilder.append('&');
                }
                sourceBuilder.append(keys.get(i)).append('=').append(vars.get(keys.get(i)));
            }
        }
        String source = sourceBuilder.toString();
        byte[] plain = source.getBytes(StandardCharsets.UTF_8);
        byte[] hmacKey = secrets.getOrDefault("appKey", "").getBytes(StandardCharsets.UTF_8);
        byte[] digest = digest(auth.getSignAlg(), plain, hmacKey);
        return new String[]{source, encodeDigest(digest, auth.getSignOutput())};
    }

    // ==================== multipart 与杂项 ====================

    /** 分段字节：文件段二进制、文本段 UTF-8（请求体摘要按这份字节算，见段类型 11） */
    private static byte[] renderMultipart(List<MultipartPart> parts, String boundary) {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            for (MultipartPart part : parts) {
                out.writeBytes(("--" + boundary + "\r\n").getBytes(StandardCharsets.UTF_8));
                if (part.file() != null) {
                    out.writeBytes(("Content-Disposition: form-data; name=\"" + part.name()
                            + "\"; filename=\"frame.jpg\"\r\n"
                            + "Content-Type: application/octet-stream\r\n\r\n").getBytes(StandardCharsets.UTF_8));
                    out.writeBytes(part.file());
                    out.writeBytes("\r\n".getBytes(StandardCharsets.UTF_8));
                } else {
                    String value = part.wrap().isEmpty() ? part.value() : part.wrap().replace("${v}", part.value());
                    out.writeBytes(("Content-Disposition: form-data; name=\"" + part.name()
                            + "\"\r\n\r\n" + value + "\r\n").getBytes(StandardCharsets.UTF_8));
                }
            }
            out.writeBytes(("--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));
            return out.toByteArray();
        } catch (Exception e) {
            throw new IllegalStateException("multipart 分段生成失败", e);
        }
    }

    private static String specContentType(AlgorithmSpec.AuthSpec auth) {
        String contentType = auth.getContentType();
        return contentType == null ? "" : contentType.trim();
    }

    private static String methodName(String code) {
        return switch (orDefault(code, "")) {
            case FrameConstants.ALGO_METHOD_GET -> "GET";
            case FrameConstants.ALGO_METHOD_PUT -> "PUT";
            case FrameConstants.ALGO_METHOD_PATCH -> "PATCH";
            case FrameConstants.ALGO_METHOD_DELETE -> "DELETE";
            default -> "POST";
        };
    }

    /** 从接口地址里取 path 部分（不含协议与域名），供签名要素与段类型 8 使用 */
    private static String pathOf(String apiUrl, String pathAppend) {
        String base = orDefault(apiUrl, "");
        int scheme = base.indexOf("://");
        int pathStart = scheme < 0 ? 0 : base.indexOf('/', scheme + 3);
        String root = pathStart < 0 ? base : base.substring(0, pathStart);
        String path = pathStart < 0 ? "" : base.substring(pathStart);
        if (notBlank(pathAppend)) {
            path = (path.endsWith("/") ? path.substring(0, path.length() - 1) : path) + pathAppend;
        }
        return path.isEmpty() ? "/" : path;
    }

    /** URL 编码（RFC 3986，空格编 %20 而不是 +） */
    private static String urlEncode(String text) {
        return URLEncoder.encode(text == null ? "" : text, StandardCharsets.UTF_8).replace("+", "%20");
    }

    /** 键值对拼编码串（query 与 form 共用） */
    private static String toQuery(Map<String, String> params) {
        if (params == null || params.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        params.forEach((k, v) -> {
            if (!sb.isEmpty()) {
                sb.append('&');
            }
            sb.append(urlEncode(k)).append('=').append(urlEncode(v));
        });
        return sb.toString();
    }

    /** 规范化查询串：query 按 key 字典序排序后编码（段类型 10 与签名要素 query 分开用） */
    private static String canonicalQuery(Map<String, String> query) {
        return query == null || query.isEmpty() ? "" : toQuery(new TreeMap<>(query));
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }

    private static String orDefault(String value, String fallback) {
        return value == null || value.isEmpty() ? fallback : value;
    }

    private static String orEmpty(String value) {
        return value == null ? "" : value;
    }
}
