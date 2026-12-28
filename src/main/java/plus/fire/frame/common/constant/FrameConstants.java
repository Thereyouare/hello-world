package plus.fire.frame.common.constant;

import lombok.extern.slf4j.Slf4j;

/**
 * 采集面执行端常量。失败码、状态值与控制面字典保持一致，改这里要同步改字典。
 *
 * <p>除常量外，这里还收纳三类「只跟常量表有关」的转换方法：失败码取值
 * （{@link #parseFailCode}）、失败文案拼装（{@link #failReason(int, String)}）、
 * 容错整数解析（{@link #toIntOrNull}）。放在一起是为了让「不抛异常」这条纪律
 * 只有一个落点，而不是散落在各个调用方各写一份 try/catch。</p>
 */
@Slf4j
public final class FrameConstants {

    private FrameConstants() {
    }

    /** 失败码：1 拉流超时 */
    public static final int FAIL_GRAB_TIMEOUT = 1;
    /** 失败码：2 地址失效 */
    public static final int FAIL_STREAM_INVALID = 2;
    /** 失败码：3 设备离线 */
    public static final int FAIL_DEVICE_OFFLINE = 3;
    /** 失败码：4 消息体积超限 */
    public static final int FAIL_MESSAGE_TOO_LARGE = 4;
    /** 失败码：5 反序列化失败 */
    public static final int FAIL_DESERIALIZE = 5;
    /** 失败码：6 处理异常 */
    public static final int FAIL_PROCESS_ERROR = 6;

    /**
     * 解析结果里的哨兵值：文案里根本没有失败码（不是 1~6 中的任何一种）。
     *
     * <p>刻意用 -1 而不是 6：{@code b_mq_message.fail_reason} 是 char(1)、
     * {@code b_frame_task.fail_reason} 是「码 中文」文案，两者都只接受 1~6。
     * 把「没取到码」和「码是 6」混成一个值，上线后排查时根本分不清
     * 是算法超时还是根本没有码。这个值<b>绝不允许写进任何库表</b>，
     * 需要落库时请先过 {@link #failCodeOrProcessError}。</p>
     */
    public static final int FAIL_CODE_UNPARSED = -1;

    /** 任务状态：0 已生成 1 已投递 2 执行中 3 已完成 4 已失败 5 已跳过 */
    public static final int TASK_STATUS_GENERATED = 0;
    public static final int TASK_STATUS_DISPATCHED = 1;
    public static final int TASK_STATUS_RUNNING = 2;
    public static final int TASK_STATUS_DONE = 3;
    public static final int TASK_STATUS_FAILED = 4;
    public static final int TASK_STATUS_SKIPPED = 5;

    /** 任务类型：1 取流抽帧 2 复用取图 */
    public static final int TASK_TYPE_GRAB = 1;
    public static final int TASK_TYPE_REUSE = 2;

    /** 消息状态：0 待消费 1 消费中 2 待重试 3 已消费 4 最终失败（与 b_mq_message.msg_status 字典一致） */
    public static final String MSG_STATUS_PENDING = "0";
    public static final String MSG_STATUS_CONSUMING = "1";
    public static final String MSG_STATUS_RETRY = "2";
    public static final String MSG_STATUS_CONSUMED = "3";
    public static final String MSG_STATUS_FAILED = "4";

    /**
     * 可领取的消息状态集合：待消费与待重试。
     *
     * <p>领取闸门只用这一处口径（RF-02）：SQL 里不写字面量，改可领取范围只改这里。</p>
     */
    public static String[] claimableCodes() {
        return new String[]{MSG_STATUS_PENDING, MSG_STATUS_RETRY};
    }

    /** 调用类型 */
    public static final String CALL_TYPE_VIDEO_CLOUD = "VIDEO_CLOUD";
    public static final String CALL_TYPE_STREAM = "STREAM";
    public static final String CALL_TYPE_GRAB = "GRAB";
    public static final String CALL_TYPE_FILE = "FILE";
    public static final String CALL_TYPE_AI = "AI";

    // ==================== 算法快照协议码值 ====================
    // 以下码值全部来自控制面「算法目录」下发的 algo_json 快照（驼峰键名 + 码值字典），
    // 与控制面参数/鉴权/出参三段配置的字典一致，改这里要同步改控制面；执行端只机械按码拼装。

    /** 算法快照通用开关：1 = 是（required / needInput / encryptFlag 等「1 即真」的标记位共用） */
    public static final String ALGO_FLAG_YES = "1";

    /** 算法配置启用状态：与 b_ai_config.status 字典 algo_status 一致（0 草稿 / 1 启用 / 2 停用），改这里要同步改控制面 */
    public static final String ALGO_CONFIG_STATUS_ENABLED = "1";

    /** 参数写入位置（paramType）：1 body；无 2 header（请求头全部走鉴权清单）；3 query 4 path 5 form 6 multipart 7 cookie */
    public static final String ALGO_PARAM_BODY = "1";
    public static final String ALGO_PARAM_QUERY = "3";
    public static final String ALGO_PARAM_PATH = "4";
    public static final String ALGO_PARAM_FORM = "5";
    public static final String ALGO_PARAM_MULTIPART = "6";
    public static final String ALGO_PARAM_COOKIE = "7";

    /** 节点类型（nodeType）：1 字符 2 数字 3 布尔 4 对象 5 数组 */
    public static final String ALGO_NODE_CHAR = "1";
    public static final String ALGO_NODE_NUMBER = "2";
    public static final String ALGO_NODE_BOOL = "3";
    public static final String ALGO_NODE_OBJECT = "4";
    public static final String ALGO_NODE_ARRAY = "5";

    /** 取值来源（valueSource）：21 图片；31 固定 32 密钥字段 33 算法名 34 版本；41~46 设备上下文；51 时间戳 52 随机串 53 表达式 55 加密值 */
    public static final String ALGO_SRC_IMAGE = "21";
    public static final String ALGO_SRC_FIXED = "31";
    public static final String ALGO_SRC_SECRET = "32";
    public static final String ALGO_SRC_ALGO_NAME = "33";
    public static final String ALGO_SRC_ALGO_VERSION = "34";
    public static final String ALGO_SRC_DEVICE_CODE = "41";
    public static final String ALGO_SRC_DEVICE_NAME = "42";
    public static final String ALGO_SRC_NODE_CODE = "43";
    public static final String ALGO_SRC_FRAME_NO = "44";
    public static final String ALGO_SRC_TASK_NO = "45";
    public static final String ALGO_SRC_GRAB_TIME = "46";
    public static final String ALGO_SRC_TS = "51";
    public static final String ALGO_SRC_NONCE = "52";
    public static final String ALGO_SRC_EXPR = "53";
    public static final String ALGO_SRC_FIXED_ENCRYPTED = "55";

    /** 图片形态（imageMode）：1 裸 base64 2 data URI 3 URL 4 multipart 文件段 */
    public static final String ALGO_IMAGE_RAW_BASE64 = "1";
    public static final String ALGO_IMAGE_DATA_URI = "2";
    public static final String ALGO_IMAGE_URL = "3";
    public static final String ALGO_IMAGE_MULTIPART = "4";

    /** 请求方法（auth.httpMethod）：1 GET 2 POST 3 PUT 4 PATCH 5 DELETE */
    public static final String ALGO_METHOD_GET = "1";
    public static final String ALGO_METHOD_PUT = "3";
    public static final String ALGO_METHOD_PATCH = "4";
    public static final String ALGO_METHOD_DELETE = "5";

    /** 鉴权类型（auth.authType）：1 无 6 签名（决定是否按签名要素计算签名） */
    public static final String ALGO_AUTH_NONE = "1";
    public static final String ALGO_AUTH_SIGN = "6";

    /** 段类型（auth.headers[].segments[].type）：1 固定值 2 引用其他字段 3 时间戳 4 随机串 5 密钥字段 6 签名结果 7 请求方法 8 请求路径 10 规范化查询串 11 请求体摘要 12 运行时请求头 */
    public static final String ALGO_SEG_TEXT = "1";
    public static final String ALGO_SEG_REF = "2";
    public static final String ALGO_SEG_TS = "3";
    public static final String ALGO_SEG_NONCE = "4";
    public static final String ALGO_SEG_KEY = "5";
    public static final String ALGO_SEG_SIGN = "6";
    public static final String ALGO_SEG_METHOD = "7";
    public static final String ALGO_SEG_PATH = "8";
    public static final String ALGO_SEG_CANONICAL_QUERY = "10";
    public static final String ALGO_SEG_BODY_DIGEST = "11";
    public static final String ALGO_SEG_RUNTIME_HEADER = "12";

    /** 引用项类别（段类型 2 的 refs[].kind）：text/param/row/ts/nonce/key/sign/method/path/query/digest/runtimeHeader */
    public static final String ALGO_REF_TEXT = "text";
    public static final String ALGO_REF_PARAM = "param";
    public static final String ALGO_REF_ROW = "row";
    public static final String ALGO_REF_TS = "ts";
    public static final String ALGO_REF_NONCE = "nonce";
    public static final String ALGO_REF_KEY = "key";
    public static final String ALGO_REF_SIGN = "sign";
    public static final String ALGO_REF_METHOD = "method";
    public static final String ALGO_REF_PATH = "path";
    public static final String ALGO_REF_QUERY = "query";
    public static final String ALGO_REF_DIGEST = "digest";
    public static final String ALGO_REF_RUNTIME_HEADER = "runtimeHeader";

    /** 摘要算法（段级加密 alg 与 auth.signAlg 共用）：1 MD5 2 HMAC-SHA256 3 HMAC-SHA1 4 SHA256 5 HMAC-MD5 */
    public static final String ALGO_DIGEST_MD5 = "1";
    public static final String ALGO_DIGEST_HMAC_SHA256 = "2";
    public static final String ALGO_DIGEST_HMAC_SHA1 = "3";
    public static final String ALGO_DIGEST_SHA256 = "4";
    public static final String ALGO_DIGEST_HMAC_MD5 = "5";

    /** 请求体摘要算法（段类型 11 的 digestAlg）：1 SHA256 2 MD5 3 SHA1 */
    public static final String ALGO_BODY_DIGEST_SHA256 = "1";
    public static final String ALGO_BODY_DIGEST_MD5 = "2";
    public static final String ALGO_BODY_DIGEST_SHA1 = "3";

    /** 摘要输出编码（encrypt.output 与 signOutput 共用）：1 小写 hex 2 大写 hex 3 Base64 */
    public static final String ALGO_DIGEST_OUT_LOWER_HEX = "1";
    public static final String ALGO_DIGEST_OUT_UPPER_HEX = "2";
    public static final String ALGO_DIGEST_OUT_BASE64 = "3";

    /** 段级加密密钥来源（encrypt.keySource）：1 密钥字段 2 引用前面行的值（两轮 HMAC） */
    public static final String ALGO_KEY_SRC_SECRET = "1";
    public static final String ALGO_KEY_SRC_ROW = "2";

    /** 时间戳单位与格式：unit 1 秒 2 毫秒；format 1 数字 2 ISO8601 */
    public static final String ALGO_TS_UNIT_SECONDS = "1";
    public static final String ALGO_TS_FORMAT_ISO = "2";

    /** 签名要素排序（auth.signOrder）：1 字典序 2 指定顺序 3 自定义模板 */
    public static final String ALGO_SIGN_ORDER_ASCII = "1";
    public static final String ALGO_SIGN_ORDER_TEMPLATE = "3";

    /** 输出槽位（outputs[].slot）：1 告警类型 2 置信度 3 是否告警 4 检测框 5 经度 6 纬度 9 附加字段（5/6 只解析不落库） */
    public static final String ALGO_SLOT_ALARM_TYPE = "1";
    public static final String ALGO_SLOT_CONFIDENCE = "2";
    public static final String ALGO_SLOT_HAS_ALARM = "3";
    public static final String ALGO_SLOT_BOX = "4";
    public static final String ALGO_SLOT_LONGITUDE = "5";
    public static final String ALGO_SLOT_LATITUDE = "6";
    public static final String ALGO_SLOT_EXTRA = "9";

    /** 值类型（outputs[].valueType）：1 字符 2 数字 3 布尔 4 对象 5 数组 6 置信度（归一化失败丢弃） 7 布尔真值表 */
    public static final String ALGO_VALUE_CONFIDENCE = "6";
    public static final String ALGO_VALUE_BOOL_TABLE = "7";

    /** 聚合方式（outputs[].aggregate）：1 第一个 2 最大 3 最小 4 全部拼接 5 逐条输出（行对齐） */
    public static final String ALGO_AGG_FIRST = "1";
    public static final String ALGO_AGG_MAX = "2";
    public static final String ALGO_AGG_MIN = "3";
    public static final String ALGO_AGG_JOIN = "4";
    public static final String ALGO_AGG_PER_ITEM = "5";

    /** 取值内容（outputs[].valueFrom）：1 字段值 2 对象键名 */
    public static final String ALGO_VALUE_FROM_KEY = "2";

    /** 文本抽取（outputs[].textExtract）：2 先抠 JSON 3 正则优先 */
    public static final String ALGO_TEXT_JSON_FIRST = "2";
    public static final String ALGO_TEXT_REGEX_FIRST = "3";

    /** 比较运算（outputs[].compareOp）：1 大于 2 大于等于 3 小于 4 小于等于 5 等于 6 不等于 7 正则 contains */
    public static final String ALGO_CMP_GT = "1";
    public static final String ALGO_CMP_GTE = "2";
    public static final String ALGO_CMP_LT = "3";
    public static final String ALGO_CMP_LTE = "4";
    public static final String ALGO_CMP_EQ = "5";
    public static final String ALGO_CMP_NE = "6";
    public static final String ALGO_CMP_REGEX = "7";

    /** 布尔真值表：命中为 true 的字面量（其余真值由「非零数字」兜底） */
    public static final String[] ALGO_TRUE_WORDS = {"1", "true", "yes", "y", "on", "是", "有"};
    /** 布尔真值表：命中为 false 的字面量 */
    public static final String[] ALGO_FALSE_WORDS = {"0", "false", "no", "n", "off", "否", "无"};

    /** b_ai_call_log 响应截断长度：够还原平台回了什么，又不撑爆日志表 */
    public static final int AI_RESPONSE_LOG_LIMIT = 8000;

    /**
     * 非帧级调用的 frame_no 写 NULL：frame_no 表示"这次抽到了第几张"，
     * 拉流/取地址/复用图都不是某一帧的动作，不能拿 -1 冒充帧号。
     */
    public static final Integer FRAME_NO_NONE = null;

    /**
     * 失败帧记录的 frame_no：抽帧整体失败时一帧都没产出，但 {@code b_frame_grab_record}
     * 仍要留一行 success=0 的证据，这一行不属于任何帧，按清单口径写 0。
     */
    public static final int FRAME_NO_FAILED = 0;

    /** 控制面指令密钥请求头 */
    public static final String HEADER_CONTROL_SECRET = "X-Control-Secret";

    /** 信封体积上限（字节，K1 契约 ≤2KB） */
    public static final int MAX_ENVELOPE_LENGTH = 2048;

    /** 长连接任务失败通知最大尝试次数（首次 + 2 次重试，见 docs/长连接任务失败通知接口.md） */
    public static final int FAIL_NOTIFY_MAX_ATTEMPTS = 3;

    /** 长连接任务失败通知重试间隔（毫秒）：第 2 次等 1s，第 3 次等 2s */
    public static final long[] FAIL_NOTIFY_RETRY_BACKOFF_MS = {1000L, 2000L};

    /** H8 点对点关闭会话返回码：0 表示未找到该设备的会话 */
    public static final int CLOSE_SESSION_NOT_FOUND = 0;

    /** H8 点对点关闭会话返回码：1 表示已中断该设备的会话 */
    public static final int CLOSE_SESSION_INTERRUPTED = 1;

    /** H8 点对点关闭会话路径（控制面 → 执行端） */
    public static final String PATH_CONTROL_CLOSE_SESSION = "/control/closeSession";

    /** 图片压缩质量兜底：任务快照 image_quality 为空时按 100（不压缩） */
    public static final int FALLBACK_IMAGE_QUALITY = 100;

    /**
     * 视频云取址接口路径（配置里的服务地址后面拼这一段）。
     *
     * <p>与控制面 {@code device.constant.UrlConstants#MEDIA_PLAY_URL} 同值：
     * 视频云把 appkey 放在 query 上，所以 appKey 直接接在末尾。改这里必须同步控制面。</p>
     */
    public static final String VIDEO_CLOUD_MEDIA_PLAY_PATH = "/media/play?appkey=";

    /**
     * 取址时固定请求的协议类型，固定取 flv。
     *
     * <p>视频云按 protocolType 决定返回哪一类地址，只有它参与签名：
     * 改这个值会让签名与返回体一起变，不能当普通开关用。</p>
     */
    public static final String VIDEO_CLOUD_PROTOCOL_FLV = "flv";

    /**
     * 视频云签名盐：协议约定常量，不是环境参数。
     *
     * <p>与控制面 {@code device.util.Md5Utils#MD5_SIGN_KEY} 同值——两边算的是同一个签名，
     * 任一侧改了验签就会全部失败。它不落日志、不进配置，避免随部署漂移。</p>
     */
    public static final String VIDEO_CLOUD_SIGN_SALT = "5n01793f&&";

    /** 视频云业务码：1 成功 / 0 失败 / -1 设备离线（与控制面取址实现同口径） */
    public static final String VIDEO_CLOUD_CODE_SUCCESS = "1";
    public static final String VIDEO_CLOUD_CODE_FAIL = "0";
    public static final String VIDEO_CLOUD_CODE_OFFLINE = "-1";

    /** 视频云返回体里取址结果与业务码的字段名 */
    public static final String VIDEO_CLOUD_FIELD_RESULT = "result";
    public static final String VIDEO_CLOUD_FIELD_FLV_URI = "flvuri";
    public static final String VIDEO_CLOUD_FIELD_CODE = "code";
    public static final String VIDEO_CLOUD_FIELD_MSG = "msg";
    /** 视频云请求体字段名：参数块与签名 */
    public static final String VIDEO_CLOUD_FIELD_PARMDATA = "parmdata";
    public static final String VIDEO_CLOUD_FIELD_SIGN = "sign";
    /** 视频云请求体里表示协议类型的键（值固定为 {@link #VIDEO_CLOUD_PROTOCOL_FLV}） */
    public static final String VIDEO_CLOUD_PROTOCOL_FIELD = "protocolType";

    /**
     * 视频云取址的 HTTP 超时（秒），建连与整体请求共用同一个值。
     *
     * <p>取址是拉流前的同步步骤，超时太长会把消费线程一起拖住；视频云同行实测在 1 秒内返回，
     * 5 秒已经够覆盖网络抖动。建连也用 5 秒：太短的建连超时在链路抖动时会误判失败，
     * 固定值已能避免连接被视频云半开连接无限吊住。</p>
     */
    public static final int VIDEO_CLOUD_TIMEOUT_SECONDS = 10;

    /**
     * 地址缓存的 Redis 键前缀。
     *
     * <p>与控制面共用一个 Redis 实例与同一个库，靠前缀独占命名空间：
     * 只允许按前缀 SCAN 清理，禁止 FLUSHDB / KEYS。</p>
     */
    public static final String REDIS_PREFIX_STREAM_ADDRESS = "frame:stream:";

    /** 取址锁的 Redis 键前缀，同为 {@code frame:} 命名空间下的独占前缀 */
    public static final String REDIS_PREFIX_STREAM_LOCK = "frame:lock:stream:";

    /**
     * 有效期的三档取值（分钟），与 {@code frame.stream-cache.ttl-level} 字典一致。
     *
     * <p>视频云不返回真实有效期，只能按档位估算；档位之外的数字视为配置错误，直接拒绝启动。</p>
     */
    public static final int TTL_LEVEL_3M = 3;
    public static final int TTL_LEVEL_5M = 5;
    public static final int TTL_LEVEL_10M = 10;

    /**
     * 安全余量下限（秒）：档位时长的 10% 不足这个值时按它算。
     *
     * <p>余量是给「取到地址到真正连上」留的窗口——余量比这段耗时短，
     * 就会出现「刚取到就过期」的假失败。</p>
     */
    public static final int SAFE_MARGIN_FLOOR_SECONDS = 30;

    /**
     * 取址锁的默认等待与租期（毫秒），仅当 {@code frame.stream-cache.lock-*} 未配置时使用。
     *
     * <p>等待 3 秒是"让同一设备的并发线程排一次队"的量级：取址是同步 HTTP，正常小于 1 秒；
     * 租期 10 秒要明显大于正常取址耗时，否则会出现"取址还没完，锁已经过期被别人拿走"。</p>
     */
    public static final long STREAM_LOCK_WAIT_DEFAULT_MS = 3000L;
    public static final long STREAM_LOCK_LEASE_DEFAULT_MS = 10000L;

    /**
     * 等锁超时后的重读预算：只重读两级缓存、绝不取址（取不到说明对方也失败了，
     * 再取只会放大视联网调用）。默认 2 次 × 1 秒，覆盖"对方取址略慢于等待窗口"的竞态。
     */
    public static final int STREAM_RESOLVE_RETRY_MAX = 2;
    public static final long STREAM_RESOLVE_RETRY_BACKOFF_MS = 1000L;

    /** 换址次数硬上限：每个任务判定地址失效后最多换一次地址，防被改成"重试到成功"拖长失败时间 */
    public static final int STREAM_ADDRESS_REFRESH_MAX = 1;

    /**
     * 判定"地址失效"的异常文案关键字（FFmpeg / HTTP 错误文本取样）。
     * 命中任一即认为签出的地址已不可用，触发作废缓存并换址；
     * 超时、设备离线不在其列——换址对这两类问题无意义，只会翻倍外部调用。
     */
    public static final String[] ADDRESS_FAILURE_KEYWORDS = {
            "Invalid data found", "Server returned", "Connection refused", "404", "403"
    };

    /** 换址后仍失败的失败原因前缀；失败码仍用原值，控制面按码分支不受影响 */
    public static final String STREAM_REFRESH_FAIL_PREFIX = "已换址一次仍失败：";

    /** 返回码 */
    public static final int CODE_OK = 0;
    public static final int CODE_UNAUTHORIZED = 401;
    public static final int CODE_FORBIDDEN = 403;
    public static final int CODE_BAD_REQUEST = 400;
    public static final int CODE_NOT_FOUND = 404;
    public static final int CODE_SERVER_ERROR = 500;

    /**
     * 失败码中文说明，拼进 b_frame_task.fail_reason。
     *
     * @param code 失败码（1~6），越界或未知一律按 6「处理异常」兜底，不抛异常
     * @return 中文说明；未知码返回「处理异常」
     */
    public static String failMessage(int code) {
        return switch (code) {
            case FAIL_GRAB_TIMEOUT -> "拉流超时";
            case FAIL_STREAM_INVALID -> "地址失效";
            case FAIL_DEVICE_OFFLINE -> "设备离线";
            case FAIL_MESSAGE_TOO_LARGE -> "消息体积超限";
            case FAIL_DESERIALIZE -> "反序列化失败";
            default -> "处理异常";
        };
    }

    /**
     * 从「码 + 一句话」里取回失败码，取不到按 6（处理异常）处理。
     *
     * <p>只用于反解<b>历史文案</b>（比如排查旧数据、补写报表）。新代码请直接透传失败码
     * （{@code FrameException#getFailCode()} 与 {@code TaskOutcome#failCode()}），
     * 不要再走字符串解析——解析失败会把消费线程打挂（详见 {@link #parseFailCode}）。</p>
     *
     * <p>本方法是全仓唯一允许把字符串解析成失败码的入口，并且**保证不抛异常**：
     * 返回值的唯一例外是 {@link #FAIL_CODE_UNPARSED}，它表示「文案里根本没有失败码」，
     * 与「有码但码不认识」的 {@link #FAIL_PROCESS_ERROR} 是两种不同情况——
     * 前者是异常路径，后者是正常提交流上缺了一个字段。</p>
     */
    public static int parseFailCode(String failReason) {
        if (failReason == null || failReason.isBlank()) {
            return FAIL_CODE_UNPARSED;
        }
        String text = failReason.trim();
        int space = text.indexOf(' ');
        String head = space > 0 ? text.substring(0, space) : text;
        Integer code = toIntOrNull(head, "fail_reason");
        if (code == null || code < FAIL_GRAB_TIMEOUT || code > FAIL_PROCESS_ERROR) {
            // 不是「码 + 空格」格式（老数据、手填文案、码越界）一律按「没有码」收口，绝不抛给调用方
            return FAIL_CODE_UNPARSED;
        }
        return code;
    }

    /**
     * 在 {@link #parseFailCode} 结果上要求「必须取出一个合法失败码」，取不到就按 6。
     *
     * <p>给「已经拿到业务失败结果、只缺一个码」的调用方用（例如算法调用的 4 种失败形态）。
     * 这样调用方不必自己写 {@code "-1".equals(...)} 之类的字面量，也不会把非法码写进 char(1) 列。</p>
     *
     * @param failReason 失败文案（「码 + 一句话」），可为 null/空白
     * @return 合法失败码 1~6；文案里没有码时返回 6（不是 {@link #FAIL_CODE_UNPARSED}）
     */
    public static int failCodeOrProcessError(String failReason) {
        int code = parseFailCode(failReason);
        return code == FAIL_CODE_UNPARSED ? FAIL_PROCESS_ERROR : code;
    }

    /**
     * 容错解析配置项/报文里的整数：空值、非法格式、溢出都返回 null，<b>绝不抛异常</b>。
     *
     * <p>为什么需要它：{@code NumberFormatException} 是 RuntimeException，一旦从定时任务或
     * 控制面接口里逃出去，会让整条状态推进链路停在这个环节再也不会重试
     * （解析异常曾把消费线程打挂）。配置项应当由调用方给出兜底值，
     * 报文脏值应当直接拒绝，两者都不该以抛异常的方式表达。</p>
     *
     * @param raw     原始文本，允许 null/空白
     * @param field   字段名，只用于日志，便于定位是哪一项配错
     * @return 解析成功返回整数；空值/非法/溢出返回 null，绝不抛异常
     */
    public static Integer toIntOrNull(String raw, String field) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return Integer.valueOf(raw.trim());
        } catch (NumberFormatException e) {
            log.warn("整数解析失败，按未配置处理：field={} value={}", field, raw);
            return null;
        }
    }

    /**
     * 同 {@link #toIntOrNull}，但给出兜底值。
     *
     * @param raw      原始文本，允许 null/空白
     * @param fallback 解析失败时返回的兜底值
     * @param field    字段名，只用于日志
     * @return 解析成功返回整数，否则返回 {@code fallback}
     */
    public static int toInt(String raw, int fallback, String field) {
        Integer value = toIntOrNull(raw, field);
        return value == null ? fallback : value;
    }

    /**
     * 拼「失败码 + 一句话」，长度超过 500 字符时截断（列宽上限，避免撑爆 b_frame_task.fail_reason）。
     *
     * @param code   失败码（1~6）
     * @param detail 失败详情，可为 null/空白（此时只返回「码 + 中文」）
     * @return 形如「1 拉流超时：详情」的文案，最长 500 字符
     */
    public static String failReason(int code, String detail) {
        String base = code + " " + failMessage(code);
        if (detail == null || detail.isBlank()) {
            return base;
        }
        String text = base + "：" + detail.trim();
        return text.length() > 500 ? text.substring(0, 500) : text;
    }
}
