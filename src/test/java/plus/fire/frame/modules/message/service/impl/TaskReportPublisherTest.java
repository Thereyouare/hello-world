package plus.fire.frame.modules.message.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.TestFrameProperties;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.support.TestSubscriptions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import plus.fire.frame.modules.message.service.KafkaSubscriber;
import plus.fire.frame.modules.message.service.TaskReportPublisher;

/**
 * K2 回写的失败语义。
 *
 * <p>两个层次各归各的：
 * <ul>
 *   <li>{@link KafkaSubscriber#send} 必须<b>抛</b>——不抛就等于静默丢消息；</li>
 *   <li>{@link TaskReportPublisher#publish} 必须<b>吞</b>——它的调用点一处在 try 内、
 *       两处在 catch 块里，异常放出去要么把正常任务误判成异常，要么直接打进消费线程。</li>
 * </ul>
 *
 * <p><b>三个坑，都在这份用例里踩过并留证</b>：
 * <ol>
 *   <li>{@code send} 是 void 方法，桩必须写成 {@code doThrow(...).when(mock).send(...)}；</li>
 *   <li>{@code assertThatCode(...).isInstanceOf(...)} 不存在（{@code CodeAssert} 没有这个方法），
 *       用 {@code assertThatThrownBy}；</li>
 *   <li>Mockito 的 {@code anyString()} <b>不匹配 null</b>。{@link TestFrameProperties} 不配
 *       {@code frame.kafka.report-topic}，拼出来的 topic 就是 {@code null}，于是
 *       {@code doThrow(...).when(mock).send(anyString(), anyString(), anyString())} 三处匹配里
 *       第一处永远不中——桩"打了但没生效"，发送失败的用例全部伪装成成功。
 *       统一改用 {@code any()} / {@code nullable(String.class)}。</li>
 * </ol>
 */
class TaskReportPublisherTest {

    private final KafkaSubscriber subscriber = mock(KafkaSubscriber.class);
    private final FrameProperties properties = TestFrameProperties.create();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final TaskReportPublisher publisher =
            new TaskReportPublisherImpl(subscriber, properties, objectMapper,
                    new NodeRuntime(properties, TestSubscriptions.create(properties)));

    private String reportTopic() {
        return properties.getKafka().resolveTopic(properties.getKafka().getReportTopic());
    }

    /** topic 参数用 any()：测试夹具没配 report-topic 时它是 null，anyString() 不匹配 null。 */
    private void sendAlwaysFails() {
        doThrow(new IllegalStateException("回写信封失败：原因=Connection refused"))
                .when(subscriber).send(any(), anyString(), anyString());
    }

    private void sendRecovers() {
        // 复位为默认行为（void 方法什么都不做）——模拟 Kafka 恢复
        org.mockito.Mockito.reset(subscriber);
    }

    /** 断桩自检：桩没生效的话，下面所有"应该失败"的用例都是假绿。 */
    @Test
    void 桩生效自检_打桩后直接调用send必然抛异常() {
        sendAlwaysFails();
        assertThatThrownBy(() -> subscriber.send(reportTopic(), "T-001", "{}"))
                .as("doThrow 没生效说明桩没打进 mock 层，后续用例不可信")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Connection refused");
    }

    @Test
    void 发送成功时返回true且失败计数归零() {
        assertThat(publisher.publish(1L, 2L, "T-001")).isTrue();
        assertThat(publisher.failureCount()).isZero();
        verify(subscriber).send(any(), eq("T-001"), anyString());
    }

    /**
     * 最核心的一条：Kafka 不通时 publish 不能抛。
     *
     * <p>旧实现里 send 从不抛，这条用例在旧代码下也会"通过"但毫无意义；
     * 现在 send 真的会抛，才验得出 publish 有没有兜住。</p>
     */
    @Test
    void 发送失败时不抛异常而是计数并返回false() {
        sendAlwaysFails();

        assertThatCode(() -> publisher.publish(1L, 2L, "T-001")).doesNotThrowAnyException();
        assertThat(publisher.publish(1L, 2L, "T-001")).isFalse();
        // 连续失败累加，供 /control/ping 的 reportFailureCount 暴露
        assertThat(publisher.failureCount()).isEqualTo(2);
    }

    @Test
    void 失败后下一次成功即清零() {
        sendAlwaysFails();
        assertThat(publisher.publish(1L, 2L, "T-001")).isFalse();
        assertThat(publisher.failureCount()).isEqualTo(1);

        sendRecovers();
        assertThat(publisher.publish(1L, 2L, "T-001")).isTrue();
        assertThat(publisher.failureCount()).isZero();
    }

    @Test
    void 信封只有三个字段不带业务数据() {
        publisher.publish(11L, 22L, "T-009");
        verify(subscriber).send(any(), eq("T-009"),
                eq("{\"msgId\":11,\"taskId\":22,\"taskNo\":\"T-009\"}"));
    }

    @Test
    void taskNo为空时用taskId做消息key() {
        publisher.publish(11L, 22L, null);
        verify(subscriber).send(any(), eq("22"), anyString());
    }

    @Test
    void 通过publish包装后异常不会传给调用方() {
        sendAlwaysFails();
        assertThatCode(() -> publisher.publish(1L, 2L, "T-001")).doesNotThrowAnyException();
    }

    /**
     * 夹具没配 report-topic 时 topic 是 null——这不是"测试环境的巧合"，而是真实的配置缺口：
     * {@code FrameProperties.Kafka.reportTopic} 在 TestFrameProperties 里确实没赋值。
     * 这里把它固化成断言，防止有人误以为是 publish 的 bug 去改被测代码。
     */
    @Test
    void 夹具未配置report_topic时topic为null() {
        assertThat(reportTopic()).isNull();
        assertThatCode(() -> publisher.publish(1L, 2L, "T-001")).doesNotThrowAnyException();
        verify(subscriber).send(isNull(), eq("T-001"), anyString());
    }
}
