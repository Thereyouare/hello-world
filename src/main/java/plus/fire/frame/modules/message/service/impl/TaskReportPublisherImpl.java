package plus.fire.frame.modules.message.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.common.contract.TaskReportEnvelope;
import plus.fire.frame.modules.message.service.KafkaSubscriber;
import plus.fire.frame.modules.message.service.TaskReportPublisher;
import plus.fire.frame.modules.node.domain.NodeRuntime;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * K2 回写：只发信封（msgId/taskId/taskNo），不带任何业务数据。
 * 触发点在使用方，写库提交之后。
 *
 * <p>失败不回滚已写的库、不重试、不抛给消费线程——见 {@link #publish} 的说明。</p>
 */
@Slf4j
@Component
public class TaskReportPublisherImpl implements TaskReportPublisher {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS");

    private final KafkaSubscriber kafkaSubscriber;
    private final FrameProperties properties;
    private final ObjectMapper objectMapper;
    private final NodeRuntime nodeRuntime;

    public TaskReportPublisherImpl(KafkaSubscriber kafkaSubscriber,
                               FrameProperties properties,
                               ObjectMapper objectMapper,
                               NodeRuntime nodeRuntime) {
        this.kafkaSubscriber = kafkaSubscriber;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.nodeRuntime = nodeRuntime;
    }

    /**
     * 回写 K2：只带 msgId/taskId/taskNo 三个字段，不加任何业务参数。
     *
     * <p>不重试、不退避：{@link KafkaSubscriber#send} 会同步等 broker 确认，失败就抛。</p>
     *
     * <p><b>这里必须自己兜住异常</b>：调用点分布在 {@code TaskDispatchServiceImpl.handle()} 的
     * 三处，其中一处在 try 内、两处在 catch 块里。若把异常放出去，catch 块里的那个会直接
     * 穿透到消费线程——K2 发不出去只是控制面少一次通知，不该让消费线程退休；
     * 而 try 内那个会被误判成"任务处理异常"，把已经写库成功的任务再打一遍失败。
     * 所以：<b>发送失败只 ERROR 留痕并计数，不回滚已写的库</b>。</p>
     *
     * @return 是否成功送达 broker，供调用方决定要不要在别处再提一句
     */
    public boolean publish(Long msgId, Long taskId, String taskNo) {
        TaskReportEnvelope envelope = new TaskReportEnvelope();
        envelope.setMsgId(msgId);
        envelope.setTaskId(taskId);
        envelope.setTaskNo(taskNo);
        String payload;
        try {
            payload = objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            log.error("K2 信封序列化失败，跳过回写 taskNo={}：{}", taskNo, e.getMessage());
            return false;
        }
        String topic = properties.getKafka().resolveTopic(properties.getKafka().getReportTopic());
        String key = taskNo != null ? taskNo : String.valueOf(taskId);
        try {
            kafkaSubscriber.send(topic, key, payload);
        } catch (RuntimeException e) {
            nodeRuntime.setReportFailureCount(nodeRuntime.reportFailureCount() + 1);
            log.error("K2 回写失败（不回滚已写的库）taskNo={} msgId={} topic={}：{}",
                    taskNo, msgId, topic, e.getMessage(), e);
            return false;
        }
        log.info("已回写任务结果 taskNo={} msgId={}", taskNo, msgId);
        nodeRuntime.setReportFailureCount(0L);
        return true;
    }

    /**
     * 连续失败计数：成功回写一次就清零。
     *
     * <p>用它而不是累加总数，是因为运维只关心"现在 K2 链路通不通"；
     * 历史失败数在日志里已经有一次一条的 ERROR，不需要再进内存。</p>
     */
    public long failureCount() {
        return nodeRuntime.reportFailureCount();
    }

    /** 便于测试：生成唯一 msgId */
    public static String nextMsgId() {
        return "K2" + LocalDateTime.now().format(TS);
    }
}
