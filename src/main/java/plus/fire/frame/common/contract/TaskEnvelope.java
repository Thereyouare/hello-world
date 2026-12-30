package plus.fire.frame.common.contract;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

import java.util.Map;

/**
 * 下行任务信封（K1）。只有定位信息与密钥，业务参数一律回库取。
 */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class TaskEnvelope {

    /** b_mq_message.id，回写消费状态用 */
    private Long msgId;
    /** b_frame_task.id */
    private Long taskId;
    /** b_frame_task.task_no */
    private String taskNo;
    /** 设备编码，用于日志与视频云取流 */
    private String deviceCode;
    /**
     * 任务类型：与 b_frame_task.task_type 一致（1 取流抽帧 / 2 复用取图 / 3 长流抽帧）。
     *
     * <p>执行端按 taskType=3 分流长连接链路；缺省按短流处理，老控制面不会因此
     * 把短任务误丢进长连接通道。</p>
     */
    @JsonAlias({"task_type", "taskType"})
    private Integer taskType;
    /** 本次不需要的密钥可缺省 */
    private Secrets secrets;

    @Data
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Secrets {
        /** 设备密钥 */
        private String deviceKey;
        /** 视频云成员密钥（取址时作为 memberkey 回传） */
        private String memberKey;
        /** key=算法名称，value=算法密钥；不落库不进日志 */
        private Map<String, String> appKeys;
    }
}
