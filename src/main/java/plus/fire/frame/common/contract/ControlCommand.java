package plus.fire.frame.common.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

import java.util.ArrayList;
import java.util.List;

/**
 * 控制面下发的运行参数指令（H1~H7）。
 *
 * <p>只承载运行参数，不承载业务数据；每个嵌套类对应一个指令的报文形态，
 * 新增字段要同步更新 {@code ControlController} 的对应分支与控制面指令清单。</p>
 */
public final class ControlCommand {

    private ControlCommand() {
    }

    /** H1 过载自保：熔断开关、并发配额、CPU/内存自保阈值 */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Overload {
        /** 是否熔断（开关） */
        private Boolean fused;
        /** 1 暂停领取新任务 2 暂停消费并挂起 3 全部停止 */
        private String fuseAction;
        /** 最大并发配额 */
        private Integer maxConcurrency;
        /** CPU 告警阈值（%） */
        private Integer cpuWarn;
        /** CPU 熔断阈值（%） */
        private Integer cpuFuse;
        /** CPU 恢复阈值（%） */
        private Integer cpuRecover;
        /** 内存告警阈值（%） */
        private Integer memWarn;
        /** 内存熔断阈值（%） */
        private Integer memFuse;
        /** 内存恢复阈值（%） */
        private Integer memRecover;
        /** 连续超阈值次数：达到才触发熔断 */
        private Integer continuousCount;
        /** 下发原因 */
        private String reason;
        /** 下发时间 */
        private String issuedAt;
    }

    /** H2 停止订阅：从本地清单移除指定 topic */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class StopSubscribe {
        /** 要移除的 topic 列表 */
        private List<String> topics = new ArrayList<>();
        private String reason;
        /** 优雅停机秒数：给在途消息一个收尾窗口 */
        private Integer gracefulSeconds;
    }

    /** H3 切换订阅：下发完整清单，先加后减 */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class SwitchTopic {
        /** 完整订阅清单（先加后减，非增量） */
        private List<String> topics = new ArrayList<>();
        private String consumerGroup;
        private String bootstrapServers;
        private String reason;
    }

    /**
     * H4 修改图片参数。
     *
     * <p><b>只有 {@code diskWarnPercent} 会生效</b>。另外三个字段是旧的字段形态，如今在执行端
     * 已经没有任何落点，保留它们只是为了"能收到、能明确拒绝"，而不是悄悄吞掉：
     * 只要报文中出现其中任一项，{@code ControlController.imageConfig} 会整条回 {@code code=400}。</p>
     *
     * <p>为什么不直接删字段：{@code @JsonIgnoreProperties(ignoreUnknown = true)} 会让删掉的字段
     * 在反序列化时被静默忽略，控制面照旧发、执行端照旧 200，等于把"静默不生效"换个位置复发。
     * 留着字段才能做到"发了就报错"。字段注释里标 {@code @deprecated} 是给控制面看的下线清单。</p>
     */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ImageConfig {
        /**
         * 已废弃：图片目录固定为 jar 旁的 {@code frames/}，不接受下发。
         *
         * @deprecated 下发即 H4 返回 400
         */
        @Deprecated(since = "2026-12-04", forRemoval = true)
        private String rootDir;
        /**
         * 已废弃：保留天数随任务行 {@code b_frame_task.image_keep_days}。
         *
         * @deprecated 下发即 H4 返回 400
         */
        @Deprecated(since = "2026-12-04", forRemoval = true)
        private Integer keepDays;
        /**
         * 已废弃：图片访问地址由控制面自己拼（H6 只给相对路径）。
         *
         * @deprecated 下发即 H4 返回 400
         */
        @Deprecated(since = "2026-12-04", forRemoval = true)
        private String accessBaseUrl;
        /** 磁盘使用率达到该百分比即停止领新任务，1~99；越界或 null 见控制器的分支说明 */
        private Integer diskWarnPercent;
    }

    /** H7 修改采集设置：改心跳间隔、采集项与指标保留天数 */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class MetricConfig {
        /** 采集项，逗号串：1CPU 2内存 3磁盘 4网络 5运行任务数 */
        private String metricItems;
        /** 采集频率（秒） */
        private Integer metricInterval;
        /** 性能数据保留天数 */
        private Integer metricKeepDays;
    }

    /** H8 点对点关闭会话：按设备标识关闭该设备当前的视频会话 */
    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class CloseSession {
        /** 设备编码 */
        private String deviceCode;
        private String reason;
    }
}
