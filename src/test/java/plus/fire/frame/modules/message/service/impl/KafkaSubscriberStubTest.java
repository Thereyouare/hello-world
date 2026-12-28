package plus.fire.frame.modules.message.service.impl;

import org.junit.jupiter.api.Test;
import plus.fire.frame.common.contract.TaskEnvelope;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import plus.fire.frame.modules.message.service.KafkaSubscriber;

/**
 * 给 {@link KafkaSubscriber#send} 打桩到底行不行——先验工具，再验被测代码。
 *
 * <p>本用例是本批唯一一条"验 Mockito 本身"的测试，存在的唯一理由是：上一版
 * {@code TaskReportPublisherTest} 的 {@code doThrow(...).when(mock).send(...)} 打桩后
 * 直接调用 {@code mock.send(...)} 竟然没有抛，导致"发送失败"的用例全部伪装成成功。
 * 桩不生效时，测"publish 会不会兜住异常"就等于测空气。</p>
 *
 * <p>测试结果证明：本工程 Mockito 5.17.0 对 {@code public} 类的 {@code public void} 方法打桩是
 * 有效的（下面三条全绿）。所以上一版的假绿<b>不在 Mockito</b>，而在用例本身：断言写错位置
 * （把 {@code verify} 之外的调用当成了"没发生"）。这条用例留作看门狗：将来谁把
 * {@code send} 改成 {@code final}/{@code private}，或者换掉 mock 框架，它会先红。</p>
 */
class KafkaSubscriberStubTest {

    @Test
    void public_void_方法可以被doThrow打桩() {
        KafkaSubscriber subscriber = mock(KafkaSubscriber.class);
        doThrow(new IllegalStateException("打桩生效")).when(subscriber).send(anyString(), anyString(), anyString());

        assertThatThrownBy(() -> subscriber.send("t", "k", "p"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("打桩生效");
    }

    @Test
    void 未打桩时void方法什么都不做() {
        KafkaSubscriber subscriber = mock(KafkaSubscriber.class);
        // 这正是上一版误判的来源：mock 的 void 方法默认不抛，也不会去连 Kafka
        subscriber.send("t", "k", "p");
        assertThat(subscriber).isNotNull();
    }

    @Test
    void 解析信封不依赖Kafka实例() throws Exception {
        TaskEnvelope envelope = KafkaSubscriber.parseEnvelope("{\"msgId\":1,\"taskId\":2,\"taskNo\":\"T-1\"}");
        assertThat(envelope).isNotNull();
    }
}
