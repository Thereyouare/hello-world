package plus.fire.frame.modules.ai.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.ai.entity.AiConfig;
import plus.fire.frame.modules.ai.model.AlgoCallPlan;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.ai.service.AlgoCallPlanner;

/**
 * 算法调用取数：以 {@code b_ai_config} 为真源，表不可用时回退任务快照。
 *
 * <p>为什么表优先：算法配置是控制面的「当前目录」，地址/超时/重试一改就该立即生效；
 * 快照是任务下发那一刻的拷贝，只在表里取不到（未命中、非启用、地址不合法）时兜底，
 * 这样目录调整不会把历史任务整条链路掐死。</p>
 *
 * <p>不猜默认值：单次超时在表与快照里都没有可用值时直接判不可用；只有重试次数缺省按 0
 * （0 就是「不重试」，与现网行为一致，不需要编一个非零默认值出来）。</p>
 *
 * <p>无状态，可独立 new 出来做单测。</p>
 */
@Slf4j
@Component
public class AlgoCallPlannerImpl implements AlgoCallPlanner {

    /**
     * 算出一条可执行/不可执行的调用计划。
     *
     * @param spec   任务快照里的算法清单条目（快照地址、超时、重试的兜底来源）
     * @param config 本算法对应的配置行；未命中时为 null
     * @return 计划：可用时带地址/超时/重试与来源，不可用时带中文原因
     */
    public AlgoCallPlan plan(AlgorithmSpec spec, AiConfig config) {
        String configUrl = enabledUrl(config);
        String targetUrl = configUrl != null ? configUrl : snapshotUrl(spec);
        String configStatus = config == null ? "未命中" : config.getStatus();
        if (targetUrl == null) {
            return AlgoCallPlan.fail("算法地址缺失：b_ai_config.api_url 与任务快照 algo_json.apiUrl 均不可用"
                    + "（配置状态=" + configStatus + "）");
        }
        Integer timeout = configUrl != null && positive(config.getTimeout()) ? config.getTimeout()
                : positive(spec.getTimeout()) ? spec.getTimeout() : null;
        if (timeout == null) {
            return AlgoCallPlan.fail("算法超时缺失：b_ai_config.timeout 与任务快照 timeout 均未给出可用值"
                    + "（配置状态=" + configStatus + "）");
        }
        if (configUrl == null && config != null) {
            log.warn("算法配置不可用，回退任务快照：算法={} 配置状态={}", spec.getName(), configStatus);
        }
        int retry = configUrl != null && nonNegative(config.getRetryTimes()) ? config.getRetryTimes()
                : nonNegative(spec.getRetryTimes()) ? spec.getRetryTimes() : 0;
        AlgoCallPlan.Source source = configUrl != null
                ? AlgoCallPlan.Source.ALGO_CONFIG : AlgoCallPlan.Source.TASK_SNAPSHOT;
        return new AlgoCallPlan(targetUrl, timeout, retry, source, null);
    }

    /** 配置行可用的判定：启用状态 + 绝对地址；任一不符即视为不可用，交给快照兜底 */
    private static String enabledUrl(AiConfig config) {
        if (config == null || !FrameConstants.ALGO_CONFIG_STATUS_ENABLED.equals(config.getStatus())) {
            return null;
        }
        return absoluteUrl(config.getApiUrl());
    }

    /** 快照地址只在完整 URL 时可用：相对路径没有主机可拼，交给上层报地址缺失 */
    private static String snapshotUrl(AlgorithmSpec spec) {
        return absoluteUrl(spec.getApiUrl());
    }

    private static String absoluteUrl(String url) {
        if (url == null || url.isBlank()) {
            return null;
        }
        String trimmed = url.trim();
        return trimmed.startsWith("http://") || trimmed.startsWith("https://") ? trimmed : null;
    }

    private static boolean positive(Integer value) {
        return value != null && value > 0;
    }

    private static boolean nonNegative(Integer value) {
        return value != null && value >= 0;
    }
}
