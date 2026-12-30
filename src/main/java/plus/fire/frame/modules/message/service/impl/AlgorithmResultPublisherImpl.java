package plus.fire.frame.modules.message.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.contract.AlgorithmResultEnvelope;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.ai.service.AlgorithmResultPublisher;
import plus.fire.frame.modules.message.service.KafkaSubscriber;
import plus.fire.frame.modules.node.domain.NodeRuntime;

/**
 * 算法结果回调出口实现：把算法识别结论序列化为结果信封 JSON，发到上行结果 Topic
 * （{@code frame.kafka.report-topic}，短名拼前缀）。
 *
 * <p>【类职责】
 * 实现 {@link AlgorithmResultPublisher} 端口（接口定义在算法模块，传输实现在消息模块）；
 * 只负责"成功结果 → 信封 → broker"这一段传输，触发点在算法调用链路本地回写完成之后。
 * 识别结果已在 b_ai_call_log / b_frame_grab_record.ai_* 落库，回调失败不回滚、不重试、
 * 不改变算法调用的成功口径。</p>
 *
 * <p>【业务行为】
 * publish 把信封整体序列化后按 taskNo（缺省回 taskId）作消息 key 发送；
 * 序列化失败或 broker 发送失败都只记 ERROR 并累加连续失败计数，信封直接丢弃。</p>
 *
 * <p>【前置条件】
 * 依赖构造注入完成；frame.kafka.report-topic 已配置。</p>
 *
 * <p>【后置条件】
 * 发送成功时信封已送达 broker、连续失败计数清零；失败时内存计数变化、无库表与文件变更。</p>
 *
 * <p>【异常语义】
 * publish 不向外抛异常：Kafka 链路抖动只影响回调本身，不影响调用方的识别流程；
 * failureCount 只读内存计数，不抛异常。</p>
 *
 * <p>【副作用】
 * 外部交互：成功时向 broker 发一条消息；状态变化：连续失败计数的累加与清零；
 * 数据持久化、消息与任务、文件及资源：无。</p>
 *
 * <p>【能力边界】
 * 不做重试与退避（send 同步等 broker 确认，失败即返回）；不做信封体积裁剪
 * （resultRows 完整携带）；不负责判定结果是否该回调（由算法调用链路决定）。</p>
 */
@Slf4j
@Component
public class AlgorithmResultPublisherImpl implements AlgorithmResultPublisher {

    private final KafkaSubscriber kafkaSubscriber;
    private final FrameProperties properties;
    private final ObjectMapper objectMapper;
    private final NodeRuntime nodeRuntime;

    /**
     * 【方法职责】
     * 注入回调发送所需的 broker 客户端、配置、序列化器与节点运行态。
     *
     * <p>【业务行为】
     * 仅保存依赖引用，不创建线程与连接。</p>
     *
     * <p>【前置条件】
     * 各依赖非空；本方法不校验。</p>
     *
     * <p>【后置条件】
     * 对象可用但尚未发送任何消息。</p>
     *
     * <p>【异常语义】
     * 不抛出异常。</p>
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。</p>
     *
     * <p>【能力边界】
     * 只完成依赖装配，不拥有 broker 连接生命周期（由 {@link KafkaSubscriber} 管理）。</p>
     *
     * @param kafkaSubscriber broker 发送客户端，必填且非 null
     * @param properties      帧服务配置，必填且非 null；提供上行结果 Topic
     * @param objectMapper    JSON 序列化器，必填且非 null
     * @param nodeRuntime     节点运行态，必填且非 null；承载连续失败计数
     */
    public AlgorithmResultPublisherImpl(KafkaSubscriber kafkaSubscriber,
                                        FrameProperties properties,
                                        ObjectMapper objectMapper,
                                        NodeRuntime nodeRuntime) {
        this.kafkaSubscriber = kafkaSubscriber;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.nodeRuntime = nodeRuntime;
    }

    /**
     * 【方法职责】
     * 把一条算法识别结果发送到上行结果 Topic。
     *
     * <p>【业务行为】
     * 信封整体序列化为 JSON（序列化失败只记 ERROR 并返回 false，信封字段非法时宁可丢回调
     * 也不能把异常抛进识别流程）；topic 由 {@code frame.kafka.report-topic} 短名拼前缀得到；
     * 消息 key 取 taskNo，缺省回 taskId（同任务落同一分区，控制端按序消费）。
     * 发送失败只记 ERROR 并累加连续失败计数，不回滚已落库的识别结果。</p>
     *
     * <p>【前置条件】
     * 信封非空且识别结论为成功；由算法调用链路在本地回写完成之后调用。</p>
     *
     * <p>【后置条件】
     * 发送成功时信封已送达 broker 且连续失败计数清零；失败时计数累加、信封丢弃。</p>
     *
     * <p>【异常语义】
     * 不向外抛出：序列化与发送异常都在方法内消化并返回 false。</p>
     *
     * <p>【副作用】
     * 外部交互：成功时向 broker 发一条消息；状态变化：连续失败计数累加或清零；
     * 数据持久化、消息与任务、文件及资源：无。</p>
     *
     * <p>【能力边界】
     * 不重试、不退避、不裁剪信封体积，不负责判定该不该回调。</p>
     *
     * @param result 已构造的算法结果信封，必填且非 null
     * @return 是否成功送达 broker
     */
    @Override
    public boolean publish(AlgorithmResultEnvelope result) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(result);
        } catch (JsonProcessingException e) {
            // 信封字段非法导致序列化失败：宁可丢这条回调，也不能把异常抛进识别流程
            log.error("算法结果回调序列化失败，跳过回调 taskNo={} algorithm={}：{}",
                    result.getTaskNo(), result.getAlgorithmName(), e.getMessage());
            return false;
        }
        String topic = properties.getKafka().resolveTopic(properties.getKafka().getReportTopic());
        String key = result.getTaskNo() != null ? result.getTaskNo() : String.valueOf(result.getTaskId());
        try {
            kafkaSubscriber.send(topic, key, payload);
        } catch (RuntimeException e) {
            nodeRuntime.setReportFailureCount(nodeRuntime.reportFailureCount() + 1);
            log.error("算法结果回调发送失败（不影响本地识别结果）taskNo={} algorithm={} frameNo={} topic={}：{}",
                    result.getTaskNo(), result.getAlgorithmName(), result.getFrameNo(), topic, e.getMessage(), e);
            return false;
        }
        log.info("算法结果回调已发送 taskNo={} algorithm={} frameNo={} hasAlarm={}",
                result.getTaskNo(), result.getAlgorithmName(), result.getFrameNo(), result.getHasAlarm());
        nodeRuntime.setReportFailureCount(0L);
        return true;
    }

    /**
     * 【方法职责】
     * 返回连续回调失败次数，供 /control/ping 暴露链路健康度。
     *
     * <p>【业务行为】
     * 读取节点运行态的连续失败计数。</p>
     *
     * <p>【前置条件】
     * 无额外调用前置条件。</p>
     *
     * <p>【后置条件】
     * 不修改任何状态。</p>
     *
     * <p>【异常语义】
     * 不抛出异常。</p>
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。</p>
     *
     * <p>【能力边界】
     * 只读内存计数，不区分失败原因；历史失败明细看日志。</p>
     *
     * @return 连续回调失败次数，成功回调一次即清零
     */
    @Override
    public long failureCount() {
        return nodeRuntime.reportFailureCount();
    }
}
