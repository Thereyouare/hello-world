package plus.fire.frame.modules.ai.model;

/**
 * 一次算法调用的取数结果：地址、单次超时、重试次数，以及它们各自来自哪里。
 *
 * <p>字段一律是调用前就能定下来的值，不含密钥、不含请求报文，便于单独断言「表优先、快照兜底」。</p>
 *
 * @param targetUrl      绝对 HTTP 地址；不可用时为 null
 * @param timeoutSeconds 单次请求超时（秒）；不可用时为 0
 * @param retryTimes     重试次数（0 表示只调一次）
 * @param source         地址来源：算法配置表或任务快照
 * @param failReason     不可用时的中文原因；可用时为 null
 */
public record AlgoCallPlan(String targetUrl, int timeoutSeconds, int retryTimes, Source source, String failReason) {

    /** 地址来源：能区分「这次调的是表里最新地址」还是「回退到了下发时的快照地址」 */
    public enum Source {
        /** 来自 b_ai_config.api_url */
        ALGO_CONFIG,
        /** 来自任务快照 algo_json.apiUrl */
        TASK_SNAPSHOT
    }

    /** 可用于发起调用：地址与超时都已在调用前确定 */
    public boolean usable() {
        return failReason == null;
    }

    /** 调用前即可判定的不可用结果：地址或超时缺失，没有任何可猜的默认值 */
    public static AlgoCallPlan fail(String reason) {
        return new AlgoCallPlan(null, 0, 0, null, reason);
    }
}
