package plus.fire.frame.modules.ai.service;

import plus.fire.frame.modules.ai.entity.AiConfig;
import plus.fire.frame.modules.ai.model.AiResult;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;

import java.util.Map;

/**
 * 算法识别调用契约：把一张图交给算法平台，拿回识别结论。
 *
 * <p>执行端不认识具体平台报文，只负责编排：校验参数、模板拼装、传输、槽位解析、重试。
 * 调用地址以 {@code b_ai_config} 为真源，表不可用时回退任务快照（判定在 {@link AlgoCallPlanner}）；
 * 算法调用失败不会让任务判失败。</p>
 */
public interface AiClient {

    /**
     * 识别一张图。前置校验不过即返回 {@code success=false}，不抛异常。
     *
     * @param spec                  算法清单里这一条
     * @param algoId                算法配置 ID，可为空
     * @param config                本条对应的 {@code b_ai_config} 行，可为空
     * @param secrets               信封解密后的密钥表，只在内存存在一次调用
     * @param imageBytes            原始图片字节
     * @param connectTimeoutSeconds 建连超时（秒），来自任务快照
     * @param deviceCtx             设备与任务现场，供参数取值使用
     */
    AiResult recognize(AlgorithmSpec spec, Long algoId, AiConfig config, Map<String, String> secrets,
                       byte[] imageBytes, Integer connectTimeoutSeconds, Map<String, String> deviceCtx);
}
