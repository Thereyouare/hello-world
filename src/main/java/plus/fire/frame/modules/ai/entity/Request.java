package plus.fire.frame.modules.ai.entity;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 拼装结果：一次算法识别请求的完整形态（未发送）。
 *
 * <p><b>职责</b>：承载模板协议按快照拼好的一次请求——方法、地址、请求头、请求体与签名要素，
 * 由 HTTP 传输层照单发送；本身不做任何校验、重试与失败归因。</p>
 *
 * <p><b>体形态</b>：multipart 时 {@code bodyBytes} 非空（优先于 bodyText 发送）且
 * {@code contentType} 已带 boundary；表单与 JSON 形态放 {@code bodyText}；空体两者皆空。</p>
 *
 * <p><b>能力边界</b>：只是请求的数据载体，不负责编码、发送与超时；
 * {@code signSource/signResult} 只供日志与排障（签名关闭为 null，不含密钥）。</p>
 */
public class Request {

    /** 请求方法：GET/POST/PUT/PATCH/DELETE（按快照 httpMethod 码值换算） */
    public String method;
    /** 完整请求地址：apiUrl + path 段 + query 串 */
    public String url;
    /** 请求头（含鉴权与签名头，键序保持清单配置顺序） */
    public final Map<String, String> headers = new LinkedHashMap<>();
    /** 传输类型；multipart 时已带 boundary */
    public String contentType;
    /** 文本请求体（JSON/表单编码串）；multipart 时为 null */
    public String bodyText;
    /** 字节请求体（multipart 原始字节），非空时优先于 bodyText 发送 */
    public byte[] bodyBytes;
    /** 有键无值的参数名（调试场景提示用；正式识别照样发请求） */
    public final List<String> emptyParams = new ArrayList<>();
    /** 签名原文（日志与排障用；签名关闭为 null；不含密钥） */
    public String signSource;
    /** 签名结果（日志与排障用；签名关闭为 null） */
    public String signResult;
}
