package plus.fire.frame.modules.ai.service;

import plus.fire.frame.modules.ai.entity.AiConfig;
import plus.fire.frame.modules.ai.model.AlgoCallPlan;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;

/**
 * 算法调用取数契约：以 {@code b_ai_config} 为真源，表不可用时回退任务快照。
 */
public interface AlgoCallPlanner {

    /**
     * 算出一条可执行或不可执行的调用计划。
     *
     * @param spec   任务快照里的算法清单条目（快照地址、超时、重试的兜底来源）
     * @param config 本算法对应的配置行；未命中时为 null
     * @return 计划：可用时带地址/超时/重试与来源，不可用时带中文原因
     */
    AlgoCallPlan plan(AlgorithmSpec spec, AiConfig config);
}
