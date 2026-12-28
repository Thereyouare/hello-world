package plus.fire.frame.modules.ai.client;

import cn.hutool.json.JSONNull;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.ai.entity.Request;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 模板协议拼装口径：ts/nonce 同源、六处写入、请求头清单段求值、两轮 HMAC、签名、multipart 原始字节。
 */
class TemplateProtocolTest {

    private final byte[] image = new byte[]{1, 2, 3, 4};

    private AlgorithmSpec.ParamSpec param(String category, String type, String key, String source) {
        AlgorithmSpec.ParamSpec p = new AlgorithmSpec.ParamSpec();
        p.setParamCategory(category);
        p.setParamType(type);
        p.setParamKey(key);
        p.setKeySegment(key);
        p.setValueSource(source);
        return p;
    }

    private AlgorithmSpec spec(AlgorithmSpec.AuthSpec auth, AlgorithmSpec.ParamSpec... params) {
        AlgorithmSpec spec = new AlgorithmSpec();
        spec.setName("烟火了望");
        spec.setVersion("v1");
        spec.setApiUrl("https://api.example.com/algo");
        spec.setAppId("app-001");
        spec.setTimeout(30);
        spec.setAuth(auth);
        spec.setParams(List.of(params));
        spec.setOutputs(List.of(new AlgorithmSpec.OutputSpec()));
        return spec;
    }

    private AlgorithmSpec.AuthSpec auth() {
        AlgorithmSpec.AuthSpec a = new AlgorithmSpec.AuthSpec();
        a.setHttpMethod("2");
        a.setContentType("application/json");
        return a;
    }

    private Map<String, String> secrets() {
        return Map.of("appKey", "sk-test");
    }

    private Map<String, String> deviceCtx() {
        Map<String, String> ctx = new HashMap<>();
        ctx.put("deviceCode", "D001");
        ctx.put("deviceName", "东门探头");
        ctx.put("nodeCode", "N01");
        ctx.put("frameNo", "3");
        ctx.put("taskNo", "T100");
        ctx.put("grabTime", "2026-12-15 10:00:00");
        return ctx;
    }

    private Request assemble(AlgorithmSpec spec) {
        return TemplateProtocol.assemble(spec, image, secrets(), deviceCtx());
    }

    /** 时间戳参数与签名原串必须同值——两处各拼一份是平台验签失败的头号原因 */
    @Test
    void tsInBodyAndSignSourceMustBeSameValue() {
        AlgorithmSpec.AuthSpec a = auth();
        a.setAuthType("6");
        a.setSignSource("ts");
        a.setSignOrder("2");
        a.setSignAlg("1");
        a.setSignOutput("1");
        AlgorithmSpec.ParamSpec ts = param("4", "1", "ts", "51");
        Request req = assemble(spec(a, ts));
        String bodyTs = JSONUtil.parseObj(req.bodyText).getStr("ts");
        assertThat(bodyTs).isNotBlank();
        // 签名原串是 signSource 声明要素的 k=v 拼接，ts 值必须与请求体里的完全一致
        assertThat(req.signSource).isEqualTo("ts=" + bodyTs);
        assertThat(req.signResult).isNotBlank();
    }

    /** 容器先建 + 全路径写值 + 数组下标跨越补 null */
    @Test
    void bodyWritesContainerFirstAndPadsSparseArray() {
        AlgorithmSpec.ParamSpec container = param("3", "1", "data.extra", "31");
        container.setNodeType("4");
        container.setFixedValue("");
        AlgorithmSpec.ParamSpec leaf = param("3", "1", "data.extra.code", "31");
        leaf.setNodeType("1");
        leaf.setFixedValue("fire");
        AlgorithmSpec.ParamSpec arrayLeaf = param("3", "1", "data.items[2]", "31");
        arrayLeaf.setNodeType("1");
        arrayLeaf.setFixedValue("x");
        Request req = assemble(spec(auth(), container, leaf, arrayLeaf));
        JSONObject body = JSONUtil.parseObj(req.bodyText);
        assertThat(body.getJSONObject("data").getJSONObject("extra").getStr("code")).isEqualTo("fire");
        // 容器即使无子节点也要出现；稀疏数组中间补 null
        assertThat(body.getJSONObject("data").getJSONArray("items").size()).isEqualTo(3);
        // 稀疏位经 hutool 回读是 JSONNull.NULL（序列化后是合法 JSON 的 null），不能按 Java null 断言
        assertThat(body.getJSONObject("data").getJSONArray("items").get(0)).isEqualTo(JSONNull.NULL);
        assertThat(body.getJSONObject("data").getJSONArray("items").get(2)).isEqualTo("x");
    }

    /** 数字型参数必须输出不带引号的数字：hutool 收到 String 一律渲染成 "123"，必须传数值对象 */
    @Test
    void numberNodeTypeWritesUnquotedNumber() {
        AlgorithmSpec.ParamSpec num = param("3", "1", "count", "31");
        num.setNodeType("2");
        num.setFixedValue("100.500");
        AlgorithmSpec.ParamSpec bad = param("3", "1", "mixed", "31");
        bad.setNodeType("2");
        bad.setFixedValue("12a3");
        Request req = assemble(spec(auth(), num, bad));
        // 原始报文断言：数字不带引号，非数字值解析失败退回字符串
        assertThat(req.bodyText).contains("\"count\":100.5").contains("\"mixed\":\"12a3\"");
        assertThat(JSONUtil.parseObj(req.bodyText).get("count")).isInstanceOf(java.math.BigDecimal.class);
    }

    /** query/path/form/cookie 各走各的位置；path 按树次序追加到地址尾 */
    @Test
    void writesQueryPathFormCookiePositions() {
        AlgorithmSpec.ParamSpec q = param("3", "3", "region", "31");
        q.setFixedValue("cn-1");
        AlgorithmSpec.ParamSpec p = param("3", "4", "ignored", "31");
        p.setFixedValue("v1/v2");
        AlgorithmSpec.ParamSpec f = param("3", "5", "lang", "31");
        f.setFixedValue("zh");
        AlgorithmSpec.ParamSpec c = param("3", "7", "sid", "31");
        c.setFixedValue("abc");
        Request req = assemble(spec(auth(), q, p, f, c));
        assertThat(req.url).isEqualTo("https://api.example.com/algo/v1/v2?region=cn-1");
        assertThat(req.headers.get("Cookie")).isEqualTo("sid=abc");
        // form 只有在表单 Content-Type 下才生效，这里默认 JSON，form 字段进不了体（配置面负责校验组合）
        assertThat(req.bodyText).isEmpty();
    }

    /** 请求头清单：停用行跳过；变量行只进行值表；签名结果段与密钥段可被引用 */
    @Test
    void headerRowsEvaluateInOrderAndVariableRowsStayOutOfHttp() {
        AlgorithmSpec.AuthSpec a = auth();
        a.setAuthType("6");
        a.setSignSource("appKey,ts");
        a.setSignOrder("2");
        a.setSignAlg("1");
        a.setSignOutput("1");
        AlgorithmSpec.ParamSpec ts = param("4", "1", "ts", "51");

        AlgorithmSpec.HeaderRow signRow = new AlgorithmSpec.HeaderRow();
        signRow.setName("X-Sign");
        signRow.setSend(true);
        AlgorithmSpec.Segment signSeg = new AlgorithmSpec.Segment();
        signSeg.setType("6");
        signRow.setSegments(List.of(signSeg));

        AlgorithmSpec.HeaderRow varRow = new AlgorithmSpec.HeaderRow();
        varRow.setName("signText");
        varRow.setSend(false);
        AlgorithmSpec.Segment refSign = new AlgorithmSpec.Segment();
        refSign.setType("6");
        varRow.setSegments(List.of(refSign));

        AlgorithmSpec.HeaderRow refRow = new AlgorithmSpec.HeaderRow();
        refRow.setName("X-Token");
        AlgorithmSpec.Segment refSeg = new AlgorithmSpec.Segment();
        refSeg.setType("2");
        AlgorithmSpec.RefItem kindRow = new AlgorithmSpec.RefItem();
        kindRow.setKind("row");
        kindRow.setValue("signText");
        refSeg.setRefs(List.of(kindRow));
        refRow.setSegments(List.of(refSeg));

        AlgorithmSpec.HeaderRow disabled = new AlgorithmSpec.HeaderRow();
        disabled.setName("X-Off");
        disabled.setEnabled(false);
        AlgorithmSpec.Segment offSeg = new AlgorithmSpec.Segment();
        offSeg.setType("1");
        offSeg.setText("nope");
        disabled.setSegments(List.of(offSeg));

        a.setHeaders(List.of(signRow, varRow, refRow, disabled));
        Request req = assemble(spec(a, ts));
        // 签名结果段 = 签名结果；变量行不进 HTTP；后续行可引用变量行的值
        assertThat(req.headers.get("X-Sign")).isEqualTo(req.signResult);
        assertThat(req.headers).doesNotContainKey("signText");
        assertThat(req.headers.get("X-Token")).isEqualTo(req.signResult);
        assertThat(req.headers).doesNotContainKey("X-Off");
    }

    /** 两轮 HMAC：变量行先算 HMAC，后一行的段级加密引用变量行的值当密钥 */
    @Test
    void twoRoundHmacUsesPreviousRowValueAsKey() throws Exception {
        AlgorithmSpec.AuthSpec a = auth();
        AlgorithmSpec.ParamSpec ts = param("4", "1", "ts", "51");

        AlgorithmSpec.HeaderRow varRow = new AlgorithmSpec.HeaderRow();
        varRow.setName("round1");
        varRow.setSend(false);
        AlgorithmSpec.Segment r1 = new AlgorithmSpec.Segment();
        r1.setType("5");
        r1.setKeyRef("appKey");
        AlgorithmSpec.Encrypt enc1 = new AlgorithmSpec.Encrypt();
        enc1.setAlg("2"); // HMAC-SHA256，密钥字段 appKey
        enc1.setKeySource("1");
        enc1.setSecretRef("appKey");
        enc1.setOutput("1");
        r1.setEncrypt(enc1);
        varRow.setSegments(List.of(r1));

        AlgorithmSpec.HeaderRow outRow = new AlgorithmSpec.HeaderRow();
        outRow.setName("X-Double");
        AlgorithmSpec.Segment r2 = new AlgorithmSpec.Segment();
        r2.setType("5");
        r2.setKeyRef("appKey");
        AlgorithmSpec.Encrypt enc2 = new AlgorithmSpec.Encrypt();
        enc2.setAlg("2");
        enc2.setKeySource("2"); // 引用前面行的值当密钥（两轮 HMAC）
        enc2.setKeyRowRef("round1");
        enc2.setOutput("1");
        r2.setEncrypt(enc2);
        outRow.setSegments(List.of(r2));

        a.setHeaders(List.of(varRow, outRow));
        Request req = assemble(spec(a, ts));

        // 手工复算两轮：明文仍是 appKey 值，密钥换成前一轮的 hex 值（与 hmacKeyOf 口径一致）
        byte[] first = hmacSha256("sk-test".getBytes(StandardCharsets.UTF_8),
                "sk-test".getBytes(StandardCharsets.UTF_8));
        String firstHex = hex(first);
        byte[] second = hmacSha256("sk-test".getBytes(StandardCharsets.UTF_8),
                firstHex.getBytes(StandardCharsets.UTF_8));
        assertThat(req.headers.get("X-Double")).isEqualTo(hex(second));
    }

    /** GET/DELETE 不带请求体；form 编码只在表单 Content-Type 下生效 */
    @Test
    void getMethodCarriesNoBody() {
        AlgorithmSpec.AuthSpec a = auth();
        a.setHttpMethod("1");
        AlgorithmSpec.ParamSpec q = param("3", "3", "q", "31");
        q.setFixedValue("x y");
        Request req = assemble(spec(a, q));
        assertThat(req.method).isEqualTo("GET");
        assertThat(req.bodyText).isEmpty();
        // RFC3986：空格编 %20 而不是 +
        assertThat(req.url).endsWith("?q=x%20y");
    }

    /** multipart：图片文件段用原始字节，Content-Type 带实际 boundary */
    @Test
    void multipartUsesRawImageBytesAndBoundaryContentType() {
        AlgorithmSpec.AuthSpec a = auth();
        a.setContentType("multipart/form-data");
        AlgorithmSpec.ParamSpec file = param("2", "6", "image", "21");
        file.setImageMode("4");
        AlgorithmSpec.ParamSpec note = param("3", "6", "note", "31");
        note.setFixedValue("hello");
        Request req = assemble(spec(a, file, note));
        assertThat(req.bodyBytes).isNotNull();
        assertThat(req.bodyText).isNull();
        assertThat(req.contentType).startsWith("multipart/form-data; boundary=algo-");
        String payload = new String(req.bodyBytes, StandardCharsets.UTF_8);
        assertThat(payload).contains("name=\"image\"; filename=\"frame.jpg\"").contains("name=\"note\"");
        // 图片段是原始字节（1,2,3,4），不是 base64 文本
        assertThat(payload).doesNotContain("AQIDBA==");
    }

    /** 段级加密单段：SHA256 + 大写 hex 输出 */
    @Test
    void segmentEncryptSupportsDigestAndOutputFormats() throws Exception {
        AlgorithmSpec.AuthSpec a = auth();
        AlgorithmSpec.HeaderRow row = new AlgorithmSpec.HeaderRow();
        row.setName("X-Hash");
        AlgorithmSpec.Segment seg = new AlgorithmSpec.Segment();
        seg.setType("1");
        seg.setText("abc");
        AlgorithmSpec.Encrypt enc = new AlgorithmSpec.Encrypt();
        enc.setAlg("4"); // SHA256
        enc.setOutput("2"); // 大写 hex
        seg.setEncrypt(enc);
        row.setSegments(List.of(seg));
        a.setHeaders(List.of(row));
        Request req = assemble(spec(a));
        String expected = hex(MessageDigest.getInstance("SHA-256")
                .digest("abc".getBytes(StandardCharsets.UTF_8))).toUpperCase();
        assertThat(req.headers.get("X-Hash")).isEqualTo(expected);
    }

    /** 与平台侧一致的 HMAC-SHA256 参考实现（javax.crypto） */
    private static byte[] hmacSha256(byte[] data, byte[] key) throws Exception {
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data);
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
