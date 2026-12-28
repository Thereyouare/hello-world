package plus.fire.frame.modules.message.service.impl;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.capture.service.TaskDispatchService;
import plus.fire.frame.modules.message.service.KafkaSubscriber;
import plus.fire.frame.modules.message.service.OffsetReporter;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * 消费侧只判断「这条报文能不能读」：体积、反序列化、必填字段。
 *
 * <p>脏数据重投还是坏数据，所以记失败、放行位点，不进入 dispatch 的业务闭环。</p>
 */
class TaskConsumerGroupParseTest {

    private final NodeRuntime nodeRuntime = mock(NodeRuntime.class);
    private final SubscriptionManager subscriptions = mock(SubscriptionManager.class);
    private final KafkaSubscriber subscriber = mock(KafkaSubscriber.class);
    private final TaskDispatchService dispatch = mock(TaskDispatchService.class);
    private final OffsetReporter offsetReporter = mock(OffsetReporter.class);

    private final TaskConsumerGroupImpl group =
            new TaskConsumerGroupImpl(nodeRuntime, subscriptions, subscriber, dispatch, offsetReporter);

    private ConsumerRecord<String, String> record(String value) {
        return new ConsumerRecord<>("frame-task", 3, 42L, "T001", value);
    }

    @Test
    void 超长报文解析为空() {
        String tooLarge = "x".repeat(FrameConstants.MAX_ENVELOPE_LENGTH + 1);

        assertThat(group.parse(record(tooLarge))).isNull();
    }

    @Test
    void 反序列化失败解析为空() {
        assertThat(group.parse(record("not-a-json"))).isNull();
    }

    @Test
    void 信封缺taskNo解析为空() {
        assertThat(group.parse(record("{\"msgId\":11,\"taskId\":22}"))).isNull();
    }

    @Test
    void 合法信封解析成功() {
        TaskEnvelope envelope = group.parse(record(
                "{\"msgId\":11,\"taskId\":22,\"taskNo\":\"T001\",\"deviceCode\":\"D001\",\"taskType\":1}"));

        assertThat(envelope).isNotNull();
        assertThat(envelope.getTaskNo()).isEqualTo("T001");
    }
}
