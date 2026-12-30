package plus.fire.frame.common.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

import java.util.List;
import java.util.Map;

/**
 * 算法结果回调信封：采集端把一次算法识别的成功结论发到上行结果 Topic（{@code frame-task-report}）的载体。
 *
 * <p>【类职责】
 * 承载"哪条任务、哪一帧、哪个算法、识别出了什么"的完整结论，替代原三字段任务回写信封
 * （原信封只有 msgId/taskId/taskNo，等于任务回执而非算法结果，控制端拿不到识别内容）。
 * 一个算法一次调用封装成一条消息；逐条输出（resultRows 多行）完整携带，不在发送端丢弃。</p>
 *
 * <p>【业务行为】
 * 由算法调用链路在本地回写（b_ai_call_log / b_frame_grab_record.ai_*）完成之后构造，
 * 经算法结果回调端口（{@link plus.fire.frame.modules.ai.service.AlgorithmResultPublisher}）
 * 序列化为 JSON 发送。只有识别成功（含 hasAlarm=0 的正常识别）才回调；
 * 算法失败不回调，失败明细已在 b_ai_call_log。</p>
 *
 * <p>【前置条件】
 * 各字段取值来自任务/帧现场与算法结果对象；algorithmId 可空（algo_ids 脏片段时该位置无配置 ID），
 * 其余标识字段由调用方保证非空。</p>
 *
 * <p>【后置条件】
 * 对象本身无状态、无行为；序列化结果即上行报文，字段增减需同步控制端接收协议。</p>
 *
 * <p>【异常语义】
 * 不抛出异常；纯数据载体。</p>
 *
 * <p>【副作用】
 * 无；可变对象但只在构造→发送之间短暂持有，不作为共享状态。</p>
 *
 * <p>【能力边界】
 * 只做结果搬运，不做判定与脱敏：告警口径（hasAlarm/alarmType/confidence/bbox）直接取算法返回值，
 * resultRows 原样携带；密钥、图片字节、完整流地址不进信封。信封不再限制 ≤2KB
 * （识别结论属于业务数据，体积随 resultRows 变化，消费端按需解析）。</p>
 */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class AlgorithmResultEnvelope {

    /** 任务主键（b_frame_task.id），控制端按它关联任务 */
    private Long taskId;

    /** 任务号（b_frame_task.task_no），控制端按它定位任务；发送时兼作消息 key */
    private String taskNo;

    /** 设备编码（b_frame_task.device_code），同一设备多任务时用于二级定位 */
    private String deviceCode;

    /** 帧号（同任务内递增），关联抽帧记录 b_frame_grab_record.frame_no */
    private Integer frameNo;

    /** 帧抓取时间，格式 yyyy-MM-dd'T'HH:mm:ss；构造时格式化为字符串，避免消费端依赖 JSR310 解析 */
    private String grabTime;

    /** 算法配置 ID（b_ai_config.id）；可空：algo_ids 脏片段时该位置无配置 ID */
    private Long algorithmId;

    /** 算法名（algo_json 第一层 name），与 b_ai_call_log.algo_name 同源 */
    private String algorithmName;

    /** 算法版本（algo_json version），与 b_ai_call_log.algo_version 同源 */
    private String algorithmVersion;

    /** 是否告警：1 是 / 0 否；主结果口径（逐条输出时取第一行结论） */
    private String hasAlarm;

    /** 告警类型，如 smoke/fire；无告警时可能为空 */
    private String alarmType;

    /** 置信度（0~1）；算法未返回时为空 */
    private Double confidence;

    /** 检测框坐标字符串，格式由算法平台定义，原样透传 */
    private String bbox;

    /** 图片落盘相对路径（{yyyy}/{MM}/{dd}/{deviceCode}/{taskNo}_{frameNo}.jpg），图片关联标识 */
    private String imagePath;

    /**
     * 逐条输出的完整结论行（aggregate=5 行对齐）：每行一条识别结果，行键=槽位固定名或附加字段列名。
     * 完整携带不在发送端丢弃；单值口径（未配逐条输出）时为 null 或空表。
     */
    private List<Map<String, String>> resultRows;
}
