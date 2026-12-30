package plus.fire.frame.modules.ai.service;

import plus.fire.frame.common.contract.AlgorithmResultEnvelope;

/**
 * 算法结果回调端口：算法识别链路把成功结论交出去的上游接口。
 *
 * <p>接口定义在算法模块（需要方），传输实现由消息模块提供——算法模块不反向依赖
 * 具体传输设施，换传输层不必改算法链路（同 {@code ConsumerControl} 先例）。</p>
 */
public interface AlgorithmResultPublisher {

    /**
     * 回传一条算法识别结果。
     *
     * <p>【前置条件】信封已按任务/帧现场构造完成，识别结论为成功（含 hasAlarm=0 的正常识别）。</p>
     *
     * <p>【后置条件】发送成功时信封已送达传输层且连续失败计数清零；
     * 失败时信封被丢弃、只记日志并累加连续失败计数。</p>
     *
     * <p>【异常语义】
     * 实现必须吞掉传输异常（回调失败不影响识别结果与本地回写），本方法约定不向外抛。</p>
     *
     * <p>【副作用】
     * 由实现决定（通常是一次 broker 发送与内存计数变化）；不得修改识别结果对象与库表。</p>
     *
     * <p>【能力边界】
     * 只负责把已构造好的信封送出去，不负责判定该不该回调、不负责重试策略、不负责信封构造。</p>
     *
     * @param result 已构造的算法结果信封，必填且非 null
     * @return 是否成功送达传输层
     */
    boolean publish(AlgorithmResultEnvelope result);

    /** 连续回调失败计数：成功回调一次就清零，供 /control/ping 暴露链路健康度 */
    long failureCount();
}
