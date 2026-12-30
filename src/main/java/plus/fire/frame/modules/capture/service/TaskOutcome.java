package plus.fire.frame.modules.capture.service;

import plus.fire.frame.common.constant.FrameConstants;

import java.time.LocalDateTime;

/**
 * 一条任务的执行结果，回传给消费层决定消息状态；任务闭环不发 Kafka 消息。
 *
 * <p>抽成独立 record 而不是内嵌在实现类里：接口化以后消费层（{@code TaskDispatchServiceImpl}）
 * 要拿到它，不能依赖实现类。</p>
 *
 * <p>{@code failCode} 是任务级失败码（1 拉流超时 / 2 地址失效 / 6 处理异常）。
 * 成功为 null；跳过时任务行不存在带 6（让 b_mq_message 看得出是脏消息）、被抢占为 null。
 * 它由 {@code execute} 从 {@code FrameException} 直接带出来，
 * <b>不从 fail_reason 文案反解</b>——文案一旦调整，反解就会把码解错。</p>
 */
public record TaskOutcome(String taskNo, Long taskId, Long msgId, int status, String failReason,
                          Integer failCode, LocalDateTime grabTime, Integer frameNo, long costMs, int frameCount) {

    /** @return 任务真的干成了（status=3 已完成）；对照 {@link #skipped()} 的"没干" */
    public boolean success() {
        return status == FrameConstants.TASK_STATUS_DONE;
    }

    /** @return 本节点没干这条任务（status=5 已跳过：任务行不存在 / 已被别的节点抢先收口） */
    public boolean skipped() {
        return status == FrameConstants.TASK_STATUS_SKIPPED;
    }
}
