package plus.fire.frame.modules.ai.service;

import plus.fire.frame.modules.ai.model.AiFrameContext;
import plus.fire.frame.modules.ai.model.AiTaskContext;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;

import java.util.List;

/**
 * 算法识别编排服务：按帧逐个算法调用、结果落库与主算法回填。
 *
 * <p>任务执行链路只负责在正确的时机传入任务/帧现场，清单解析与算法侧的全部落库细节
 * 收敛在本服务内；算法失败只记明细，不让任务判失败。</p>
 */
public interface AiInvokeService {

    /**
     * 解析 algo_json（控制面按抽帧策略生成的算法清单快照）。
     *
     * <p>空/格式错误都返回空清单，语义是「这个任务只抽帧不识别」而不是「任务失败」——
     * 抽帧本身有产出，算法只是附加识别，缺了不该让整条任务判失败。</p>
     *
     * @param algoJson 算法清单 JSON 文本，可为 null/空白
     * @return 算法清单；空/坏返回空列表（只抽帧不识别，不判失败）
     */
    List<AlgorithmSpec> parseAlgorithms(String algoJson);

    /**
     * 对一帧图依次调用任务配置的每个算法，并把结果按三种粒度落库。
     *
     * <p>三处落点各有分工：</p>
     * <ul>
     *   <li>{@code b_frame_call_log}：一次调用一行，带 attempt_no（本次执行内该算法的第几次尝试）；</li>
     *   <li>{@code b_ai_call_log}：每帧 × 每算法按「逐条结果」落行（纯 insert），是算法结果的权威表；</li>
     *   <li>{@code b_frame_grab_record.ai_*}：只回填主算法（algo_json 第一条），给图片列表页快速展示用。</li>
     * </ul>
     *
     * @param task       任务级现场（algo_ids、AI 建连超时、节点名、租户、密钥表）
     * @param frame      帧级现场（帧号、图片字节、截图时间等）
     * @param recordId   该帧的抽帧记录主键（主算法回填用，可空则不回填）
     * @param algorithms 算法清单（parseAlgorithms 产物）
     */
    void invokeFrame(AiTaskContext task, AiFrameContext frame, Long recordId, List<AlgorithmSpec> algorithms);
}
