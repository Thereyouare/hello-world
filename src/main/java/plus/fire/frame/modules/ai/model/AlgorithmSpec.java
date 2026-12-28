package plus.fire.frame.modules.ai.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;
import lombok.ToString;

import java.util.ArrayList;
import java.util.List;

/**
 * 算法清单快照（b_frame_task.algo_json 的一项）。
 *
 * <p>驼峰键名是与控制面之间的唯一契约：缺键即配置错误，不做「缺键即走内置协议」的容错，
 * 未知键静默忽略（快照由控制面组装，键集合由控制面版本决定）。</p>
 *
 * <p>密钥不在这里：从队列信封的 secrets 解密后，由模板协议按鉴权段的密钥字段
 * （{@code secretRef}）注入，只在内存存在一次调用，不落盘不入库不打日志。</p>
 *
 * <p>输入参数、鉴权与传输、输出规则三段由控制面「算法目录」维护，生成任务时随快照一起下发。
 * 执行端不猜报文——怎么拼请求、怎么读结果，全部按这里的配置来，所以同一个执行端
 * 可以对接任何形态的算法接口。</p>
 */
@Data
@ToString(exclude = "apiUrl")
@JsonIgnoreProperties(ignoreUnknown = true)
public class AlgorithmSpec {

    private String name;
    private String version;
    private String platform;
    private String apiUrl;
    private String appId;
    private String region;
    private String deviceUuid;
    private Integer timeout;
    private Integer retryTimes;
    /** 0 同步 1 异步；执行端只做同步识别 */
    private String callMode;

    /** 输入参数：参数树平铺节点，放哪、值从哪来、外面包什么壳 */
    private List<ParamSpec> params = new ArrayList<>();

    /** 鉴权与传输：请求方法、Content-Type、请求头清单与签名规则 */
    private AuthSpec auth;

    /** 输出规则：结果里哪个字段是告警类型、哪个是置信度 */
    private List<OutputSpec> outputs = new ArrayList<>();

    /**
     * 是否已按模板配置过。
     *
     * <p>没配置的算法不发请求。控制面的启用闸门会拦住这种配置，这里再兜一层是为了防
     * 「配置在任务生成后被清空」的窗口期——与其发一个没有参数的空请求去撞平台的 400，
     * 不如直接记成配置缺失。</p>
     *
     * @return 有参数与输出规则时为 true
     */
    @JsonIgnore
    public boolean isTemplated() {
        return params != null && !params.isEmpty() && outputs != null && !outputs.isEmpty();
    }

    /**
     * 一个输入参数（参数树平铺节点）
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ParamSpec {
        /** 树坐标：父节点 ID；本层键名 */
        private String parentId;
        private String keySegment;
        /** 节点类型：1 字符 2 数字 3 布尔 4 对象 5 数组（4/5 为容器，容器先建） */
        private String nodeType;
        /** 数组元素类型：nodeType=5 时必填，子节点 nodeType 必须与之一致 */
        private String elementType;
        /** 参数分类：1 设备 2 图片 3 固定 4 自定义 */
        private String paramCategory;
        /** 写入位置：1 body 3 query 4 path 5 form 6 multipart 7 cookie（请求头全部走鉴权清单，无 2 header） */
        private String paramType;
        /** 全路径，body 叶子按它写值，支持 a.b[0].c */
        private String paramKey;
        /** 值来源码，见 FrameConstants.ALGO_SRC_* */
        private String valueSource;
        /** 表达式（valueSource=53 时用它） */
        private String valueExpr;
        /** 固定值（valueSource=31/55 与图片 URL 时用它） */
        private String fixedValue;
        /** 图片形态：1 裸 base64 2 data URI 3 URL 4 multipart 文件段 */
        private String imageMode;
        /** 值外壳，${v} 表示值本身，只对叶子生效 */
        private String valueWrap;
        /** 1 必填；取不到值时记入空参数清单（照样发请求） */
        private String required;
        /** 排序号；求值顺序按配置顺序，依赖顺序由控制面保存顺序保证 */
        private Integer sortNo;
        /** 密钥字段名（valueSource=32 时用），与鉴权段密钥字段同一套取值 */
        private String secretRef;
        /** 加密值标记（valueSource=55 时按配置原样取固定值） */
        private String encryptFlag;
        /** 1 需要人工输入；与 required 一样用于空参数提示 */
        private String needInput;
        /** 依赖的参数键：先算被依赖节点；求值顺序由控制面按依赖关系保存 */
        private String dependsOn;
        /** 变量名：除全路径外再登记一个短名，供请求头引用项按名取值 */
        private String varName;
    }

    /**
     * 鉴权与传输
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class AuthSpec {
        /** 1 GET 2 POST 3 PUT 4 PATCH 5 DELETE */
        private String httpMethod;
        private String contentType;
        /** 请求头清单（主口径）：逐行求值，send=false 为变量行只登记不发送 */
        private List<HeaderRow> headers = new ArrayList<>();
        /** 1 MD5 2 HMAC-SHA256 3 HMAC-SHA1 4 SHA256 5 HMAC-MD5 */
        private String signAlg;
        /** 参与签名的要素，逗号分隔：method,path,query,body,appId,appKey,ts,nonce */
        private String signSource;
        /** 1 字典序 2 指定顺序 3 自定义模板 */
        private String signOrder;
        private String signTemplate;
        /** 1 小写hex 2 大写hex 3 Base64 */
        private String signOutput;
        /** 1 秒 2 毫秒（首请求变量表的时间戳单位） */
        private String tsUnit;
        private Integer tsOffsetSeconds;
        /** 1 UUID 2 三十二位hex 3 时间戳加随机 */
        private String nonceMode;
        /** 1 无 6 签名：决定是否按 signSource/signAlg/signOutput 计算签名 */
        private String authType;
    }

    /**
     * 请求头清单的一行：各段按行内分隔符拼成一个头的值
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class HeaderRow {
        private String name;
        /** 停用行直接跳过 */
        private Boolean enabled;
        /** false 为变量行：只登记行值供后续行引用，不写进 HTTP 请求头 */
        private Boolean send;
        /** 行内段分隔符，缺省 & */
        private String sep;
        private List<Segment> segments = new ArrayList<>();
    }

    /**
     * 头值的一个组成段：按段类型取真实值，可再叠加段级加密
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Segment {
        /** 段类型，见 FrameConstants.ALGO_SEG_* */
        private String type;
        /** 段类型 1 的固定文本 */
        private String text;
        /** 段类型 2：引用项之间的小分隔符，缺省 & */
        private String refSep;
        /** 段类型 2：引用项列表 */
        private List<RefItem> refs = new ArrayList<>();
        /** 段类型 3：时间戳单位 1 秒 2 毫秒 */
        private String unit;
        /** 段类型 3：偏移秒数 */
        private Integer offset;
        /** 段类型 3：输出格式 1 数字 2 ISO8601 */
        private String format;
        /** 段类型 4：随机串形态 1 UUID 2 三十二位hex */
        private String mode;
        /** 段类型 4：指定长度（位） */
        private Integer length;
        /** 段类型 5：密钥字段名 appId/appKey/appSecret */
        private String keyRef;
        /** 段类型 11：请求体摘要算法 1 SHA256 2 MD5 3 SHA1 */
        private String digestAlg;
        /** 段类型 12：引用的运行时请求头名 */
        private String runtimeHeader;
        /** 段级加密配置；为空表示该段不加密 */
        private Encrypt encrypt;
    }

    /**
     * 段类型 2 的一个引用项
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class RefItem {
        /** 引用类别，见 FrameConstants.ALGO_REF_* */
        private String kind;
        /** 引用目标：文本内容 / 参数键 / 行名 / 密钥字段名 / 请求头名 */
        private String value;
        /** kind=digest 时的摘要算法 */
        private String digestAlg;
    }

    /**
     * 段级加密：对段内容求摘要后参与行内拼接；HMAC 密钥二选一
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Encrypt {
        /** 1 MD5 2 HMAC-SHA256 3 HMAC-SHA1 4 SHA256 5 HMAC-MD5 */
        private String alg;
        /** 1 小写hex 2 大写hex 3 Base64 */
        private String output;
        /** 1 密钥字段 2 引用前面行的值（两轮 HMAC） */
        private String keySource;
        /** keySource=2 时的引用行名 */
        private String keyRowRef;
        /** keySource=1 时的密钥字段名 */
        private String secretRef;
    }

    /**
     * 一条输出规则
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class OutputSpec {
        /** 槽位：1 告警类型 2 置信度 3 是否告警 4 检测框 5 经度 6 纬度（只解析不落库） 9 附加字段 */
        private String slot;
        private String fieldName;
        private String fieldPath;
        /** 备选路径，换行分隔；首选路径无命中才轮到 */
        private String altPaths;
        /** 值类型：1 字符 2 数字 3 布尔 4 对象 5 数组 6 置信度（归一化失败丢弃） 7 布尔真值表 */
        private String valueType;
        /** 值映射，JSON 对象 {"原文":"替换"} 逐值查表 */
        private String valueMap;
        /** 1 大于 2 大于等于 3 小于 4 小于等于 5 等于 6 不等于 7 正则（是否告警槽位配了先比较） */
        private String compareOp;
        private String compareValue;
        /** 1 直接 2 先抠 JSON 3 正则优先 */
        private String textExtract;
        private String regexExpr;
        /** 聚合：1 第一个 2 最大 3 最小 4 全部拼接 5 逐条输出（行对齐） */
        private String aggregate;
        /** 取值内容：1 字段值 2 对象键名 */
        private String valueFrom;
        private String defaultValue;
        /** 1 必填；最终取不到记入缺失清单 */
        private String required;
        private Integer sortNo;
    }
}
