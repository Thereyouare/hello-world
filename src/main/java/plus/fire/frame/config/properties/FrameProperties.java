package plus.fire.frame.config.properties;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import plus.fire.frame.common.constant.FrameConstants;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * 采集面执行端配置，统一挂在 {@code frame} 前缀下。
 *
 * <p>配置只承载“跑起来需要的运行参数”：节点身份、控制面下发密钥、Kafka 消费与接口参数。
 * 三处连接类参数不在这里写死，写法与【火情预警平台】主工程一致：</p>
 * <ul>
 * <li>数据库连接、连接池：{@code spring.datasource.*}（Hikari 原生参数，由 Spring Boot 装配）</li>
 * <li>Kafka 地址：{@code spring.kafka.bootstrap-servers}</li>
 * <li>MyBatis-Plus：{@code mybatis-plus.*}（原生配置项，由 Starter 自动装配）</li>
 * </ul>
 *
 * <p><b>业务参数一律不进配置文件</b>：图片目录、保留天数、压缩质量、磁盘水位、
 * 算法地址与超时、回写重试、过载自保阈值，分别取自 {@code b_frame_task}（任务快照）、
 * {@code b_frame_node}（节点级磁盘水位）、{@code b_ai_config}（算法接口地址/超时/重试，不可用回退快照）
 * 与 {@code b_node_guard_policy}（过载策略）。执行端不猜、不兜、不设默认值。</p>
 *
 * <p><b>本类不设任何值默认值</b>：字段一律留 null，由 application-{dev,prod}.yml 显式给出，
 * 缺失即启动失败（见 {@link #validateRequired()}）。这样运行时取值只有一个来源，
 * 不会出现“代码写 8、yml 写 10、现场以为是 8”的三方对不上。
 * 字段类型用包装类型（Integer/Long/Boolean）而非基本类型，就是为了能区分“配了 0”和“没配”。</p>
 */
@Data
@ConfigurationProperties(prefix = "frame")
public class FrameProperties {

    /** 版本号，随启动日志与心跳上报（b_frame_node.agent_version） */
    private String version;

    /**
     * 租户编号。执行端写入的每一行（b_frame_node、b_frame_grab_record、b_frame_call_log、
     * b_ai_call_log）都带这一个 tenant_id，与主工程的多租户口径保持一致。必填。
     */
    private String tenantId;

    private Node node = new Node();

    private Control control = new Control();

    private Db db = new Db();

    private Kafka kafka = new Kafka();

    private Clean clean = new Clean();

    private StreamCache streamCache = new StreamCache();

    private VideoCloud videoCloud = new VideoCloud();

    private LongConnection longConnection = new LongConnection();

    private FailNotify failNotify = new FailNotify();

    /**
     * 长连接任务（b_frame_task.is_long_connection = 1）的运行参数。
     *
     * <p>这里只放执行端自身的线程与扫描节拍；抽帧间隔、重建间隔、图片参数、算法清单全部来自任务快照。</p>
     */
    @Data
    public static class LongConnection {
        /** 到达处理与节拍执行的线程池大小。必填 */
        private Integer poolSize;
        /** 调度器扫描节拍（毫秒）。必填 */
        private Long tickMs;
        /** 视频会话连续重连失败达到该次数即按失败收口。必填 */
        private Integer reconnectMaxAttempts;
        /** 会话重连退避基数（毫秒），按指数退避（基数 × 2^(失败次数-1)）并加随机抖动。必填 */
        private Long reconnectBackoffMs;
        /** 会话重连最大退避间隔（毫秒），指数退避封顶值。必填 */
        private Long reconnectMaxBackoffMs;
        /** 停止检测（查询 b_frame_task 是否已被控制面置终态）的间隔（毫秒）。必填 */
        private Long stopCheckIntervalMs;
        /** 到达记录/节拍提交的待处理队列上限。必填 */
        private Integer queueCapacity;
        /** 算法分发线程池大小；不配置时沿用 poolSize（抽帧与算法调用分开排队，避免慢算法拖住取图） */
        private Integer dispatchPoolSize;
        /** 算法分发待处理队列上限；不配置时沿用 queueCapacity */
        private Integer dispatchQueueCapacity;
    }

    /**
     * 长连接任务失败通知（执行端 → 控制面 HTTP，T20）。
     *
     * <p>地址留空表示只记日志不发送；密钥复用 {@code frame.control.secret}，不另起一份。</p>
     */
    @Data
    public static class FailNotify {
        /** 失败通知完整地址，例如 http://host:port/frame/frameTask/longConnectionFailure */
        private String url;
    }

    @Data
    public static class Node {
        /** 节点名称，唯一标识；未注册时控制面按它建节点。留空 = 用本机 IP */
        private String name;
        /** 节点编码，注册后由控制面写入 b_frame_node.node_code；留空回落到节点名称 */
        private String code;
        /** 绑定 IP，留空自动探测首个非回环 IPv4 */
        private String hostIp;
        /** 管理端口，必须与 server.port 一致，否则控制面 H1~H7 打不到本节点 */
        private Integer hostPort;
        /** 本机最大并发处理任务数，与分配器配额取交集 */
        private Integer maxConcurrency;
    }

    @Data
    public static class Control {
        /** 控制面下发指令共用的密钥，留空表示拒绝一切下发（H1~H7 全部 401） */
        private String secret;
        /** 本地订阅清单落盘目录，留空表示 {jar 所在目录}/node */
        private String topicDir;
    }

    /** 只放写库自身的重试策略；连接池与连接串在 spring.datasource 下 */
    @Data
    public static class Db {
        /** 写库自身重试次数。必填 */
        private Integer writeRetryCount;
        /** 写库重试间隔基数（毫秒），第 n 次等待 n × 该值。必填 */
        private Long writeRetryBackoffMs;
    }

    @Data
    public static class Kafka {
        /** 未下发清单时使用的消费组。必填 */
        private String consumerGroup;
        /** Topic 前缀，形如 fire-，短名 frame-task 拼成 fire-frame-task；留空表示不加前缀 */
        private String topicPrefix;
        /** 下行任务 Topic 短名。必填 */
        private String taskTopic;
        /** 上行回写 Topic 短名。必填 */
        private String reportTopic;
        /** 消费者线程数：不再从配置文件读，改为 {@code b_frame_node.max_concurrency}（此处保留字段仅为兼容旧 yml） */
        private Integer concurrency;
        /** 单次 poll 最大条数（同步到 max-poll-records）。必填 */
        private Integer maxPollRecords;
        /** 两次 poll 最大间隔（同步到 max-poll-interval-ms）。必填 */
        private Long maxPollIntervalMs;
        /** 会话超时（同步到 session-timeout-ms）。必填 */
        private Integer sessionTimeoutMs;
        /** 心跳间隔（同步到 heartbeat-interval-ms）。必填 */
        private Integer heartbeatIntervalMs;
        /** 消费进度回写间隔（秒）。必填 */
        private Integer offsetReportIntervalSeconds;
        /** 连通性自检超时（毫秒），启动自检与心跳用。必填 */
        private Integer adminTimeoutMs;
        /** 关闭消费者等待超时（秒）。必填 */
        private Integer closeTimeoutSeconds;

        public String resolveTopic(String shortName) {
            if (shortName == null || shortName.isBlank()) {
                return shortName;
            }
            String prefix = topicPrefix == null ? "" : topicPrefix;
            return shortName.startsWith(prefix) && !prefix.isEmpty() ? shortName : prefix + shortName;
        }
    }

    @Data
    public static class Clean {
        /** 过期图片清理表达式。必填 */
        private String cron;
        /** 是否启用清理。必填 */
        private Boolean enabled;
    }

    /**
     * 流地址自管（取址 + 两级缓存 + 到期换址）的策略参数。
     *
     * <p>这里只放<b>策略参数</b>：有效期档位、安全余量比例、取址锁的等待与租期、缓存键前缀。
     * 设备级的东西（memberKey、deviceId）从库里读，不进配置；协议类型固定 flv，也不做成开关。
     * 取址是拉流的唯一地址来源，没有开关形态，参数缺失即拒绝启动。</p>
     */
    @Data
    public static class StreamCache {
        /** 有效期档位（分钟），只允许 3 / 5 / 10。必填 */
        private Integer ttlLevel;
        /** 安全余量占档位时长的比例（0~1），如 0.1。必填 */
        private Double safeMarginRatio;
        /** 取址锁最长等待（毫秒）。必填 */
        private Long lockWaitMs;
        /** 取址锁租期（毫秒），必须大于一次取址耗时。必填 */
        private Long lockLeaseMs;
        /** Redis 键前缀，留空用 {@code FrameConstants.REDIS_PREFIX_STREAM_ADDRESS} */
        private String keyPrefix;
        /** 等锁超时后重读两级缓存的次数上限，留空用 {@code FrameConstants.STREAM_RESOLVE_RETRY_MAX} */
        private Integer resolveRetryMax;
        /** 等锁超时后每轮重读的退避（毫秒），留空用 {@code FrameConstants.STREAM_RESOLVE_RETRY_BACKOFF_MS} */
        private Long resolveRetryBackoffMs;

        /**
         * 档位时长。
         *
         * <p>档位之外的数字一律拒绝：3/5/10 是与设备侧约定的三档，写个 7 只会让
         * 地址在没人预期的时刻失效，排查时看不出是配置写错了。</p>
         */
        public Duration ttl() {
            if (ttlLevel == null) {
                throw new IllegalStateException("frame.stream-cache.ttl-level 未配置");
            }
            return switch (ttlLevel) {
                case 3 -> Duration.ofMinutes(3);
                case 5 -> Duration.ofMinutes(5);
                case 10 -> Duration.ofMinutes(10);
                default -> throw new IllegalStateException(
                        "frame.stream-cache.ttl-level 只能取 3 / 5 / 10，实际为 " + ttlLevel);
            };
        }

        /**
         * 安全余量＝档位时长的 {@code safeMarginRatio}，且不低于 30 秒。
         *
         * <p>余量就是"取到地址到真正连上"的预留窗口：比这段耗时长才有意义，
         * 所以比例与下限双约束，缺一档都可能在慢网络上刚取到就过期。</p>
         */
        public Duration safeMargin() {
            Duration ttl = ttl();
            if (safeMarginRatio == null) {
                throw new IllegalStateException("frame.stream-cache.safe-margin-ratio 未配置");
            }
            long byRatio = Math.round(ttl.getSeconds() * safeMarginRatio);
            return Duration.ofSeconds(Math.max(FrameConstants.SAFE_MARGIN_FLOOR_SECONDS, byRatio));
        }
    }

    /** 视频云取址接口的接入参数；`memberKey` 从库里读，`protocolType` 固定 flv，都不在这里 */
    @Data
    public static class VideoCloud {
        /** 视频云服务地址，如 http://host:port。启用自取址时必填 */
        private String url;
        /** appKey，按视频云约定拼在取址 URL 的 query 上。启用自取址时必填 */
        private String appKey;
    }

    /**
     * 收集未配置的必填项。
     *
     * <p>只列“必须显式给出”的键；语义上允许留空的键不在此列——
     * 留空即表示约定行为，不是默认值：</p>
     * <ul>
     * <li>{@code frame.node.name} 留空 = 节点名用本机 IP</li>
     * <li>{@code frame.node.host-ip} 留空 = 自动探测本机 IP</li>
     * <li>{@code frame.node.code} 留空 = 用节点名称</li>
     * <li>{@code frame.control.secret} 留空 = 拒绝一切下发（H1~H7 全 401）</li>
     * <li>{@code frame.control.topic-dir} 留空 = {jar 所在目录}/node</li>
     * <li>{@code frame.kafka.topic-prefix} 留空 = Topic 不加前缀</li>
     * </ul>
     */
    public List<String> missingRequiredKeys() {
        List<String> missing = new ArrayList<>();
        require(missing, "frame.version", version);
        require(missing, "frame.tenant-id", tenantId);
        require(missing, "frame.node.host-port", node == null ? null : node.getHostPort());
        require(missing, "frame.node.max-concurrency", node == null ? null : node.getMaxConcurrency());
        // 心跳间隔不在配置文件：真源是 b_frame_node.metric_interval（库值），缺失由启动自检按部署错误拦截
        require(missing, "frame.db.write-retry-count", db == null ? null : db.getWriteRetryCount());
        require(missing, "frame.db.write-retry-backoff-ms", db == null ? null : db.getWriteRetryBackoffMs());
        require(missing, "frame.kafka.consumer-group", kafka == null ? null : kafka.getConsumerGroup());
        require(missing, "frame.kafka.task-topic", kafka == null ? null : kafka.getTaskTopic());
        require(missing, "frame.kafka.report-topic", kafka == null ? null : kafka.getReportTopic());
        require(missing, "frame.kafka.max-poll-records", kafka == null ? null : kafka.getMaxPollRecords());
        require(missing, "frame.kafka.max-poll-interval-ms", kafka == null ? null : kafka.getMaxPollIntervalMs());
        require(missing, "frame.kafka.session-timeout-ms", kafka == null ? null : kafka.getSessionTimeoutMs());
        require(missing, "frame.kafka.heartbeat-interval-ms", kafka == null ? null : kafka.getHeartbeatIntervalMs());
        require(missing, "frame.kafka.offset-report-interval-seconds", kafka == null ? null : kafka.getOffsetReportIntervalSeconds());
        require(missing, "frame.kafka.admin-timeout-ms", kafka == null ? null : kafka.getAdminTimeoutMs());
        require(missing, "frame.kafka.close-timeout-seconds", kafka == null ? null : kafka.getCloseTimeoutSeconds());
        require(missing, "frame.clean.cron", clean == null ? null : clean.getCron());
        require(missing, "frame.clean.enabled", clean == null ? null : clean.getEnabled());
        // 取址是拉流的唯一地址来源，没有"开关关闭"形态：参数缺失等于每个抽帧任务都会失败，
        // 宁可启动不了也不带病运行
        require(missing, "frame.stream-cache.ttl-level", streamCache == null ? null : streamCache.getTtlLevel());
        require(missing, "frame.stream-cache.safe-margin-ratio", streamCache == null ? null : streamCache.getSafeMarginRatio());
        require(missing, "frame.stream-cache.lock-wait-ms", streamCache == null ? null : streamCache.getLockWaitMs());
        require(missing, "frame.stream-cache.lock-lease-ms", streamCache == null ? null : streamCache.getLockLeaseMs());
        require(missing, "frame.video-cloud.url", videoCloud == null ? null : videoCloud.getUrl());
        require(missing, "frame.video-cloud.app-key", videoCloud == null ? null : videoCloud.getAppKey());
        require(missing, "frame.long-connection.pool-size", longConnection == null ? null : longConnection.getPoolSize());
        require(missing, "frame.long-connection.tick-ms", longConnection == null ? null : longConnection.getTickMs());
        require(missing, "frame.long-connection.reconnect-max-attempts", longConnection == null ? null : longConnection.getReconnectMaxAttempts());
        require(missing, "frame.long-connection.reconnect-backoff-ms", longConnection == null ? null : longConnection.getReconnectBackoffMs());
        require(missing, "frame.long-connection.reconnect-max-backoff-ms", longConnection == null ? null : longConnection.getReconnectMaxBackoffMs());
        require(missing, "frame.long-connection.stop-check-interval-ms", longConnection == null ? null : longConnection.getStopCheckIntervalMs());
        require(missing, "frame.long-connection.queue-capacity", longConnection == null ? null : longConnection.getQueueCapacity());
        return missing;
    }

    /** 必填项缺失直接拒绝启动：执行端不猜值，猜出来的并发与超时最难排查 */
    public void validateRequired() {
        List<String> missing = missingRequiredKeys();
        if (missing.isEmpty()) {
            return;
        }
        StringBuilder sb = new StringBuilder("以下 frame.* 配置项未配置，拒绝启动（本服务不设默认值，必须显式给出）：");
        for (String key : missing) {
            sb.append("\n  - ").append(key);
        }
        throw new IllegalStateException(sb.toString());
    }

    private void require(List<String> missing, String key, Object value) {
        // 空串按“未配置”处理：yml 里写了 key 却没给值，与没写等价
        if (value == null || (value instanceof String text && text.isBlank())) {
            missing.add(key);
        }
    }
}
