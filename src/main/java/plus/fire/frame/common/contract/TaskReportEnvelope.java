package plus.fire.frame.common.contract;

import lombok.Data;

/**
 * 上行回写信封（K2）。只有三个字段，不带任何结果明细。
 */
@Data
public class TaskReportEnvelope {

    /** b_mq_message.id：回写消息行用 */
    private Long msgId;
    /** b_frame_task.id */
    private Long taskId;
    /** b_frame_task.task_no：控制面按它定位任务 */
    private String taskNo;

    /** Jackson 反序列化需要的无参构造；业务上统一走三参构造 */
    public TaskReportEnvelope() {
    }

    /** @param taskNo 任务号，控制面按它定位任务；msgId/taskId 仅用于回写消息行与任务行 */
    public TaskReportEnvelope(Long msgId, Long taskId, String taskNo) {
        this.msgId = msgId;
        this.taskId = taskId;
        this.taskNo = taskNo;
    }
}
