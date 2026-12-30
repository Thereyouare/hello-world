package plus.fire.frame.modules.capture.service;

import plus.fire.frame.modules.capture.domain.entity.FrameTask;

import java.time.LocalDateTime;

/**
 * 任务行与消息行的状态读写能力。
 *
 * <p>两条边界写死在接口上：</p>
 * <ul>
 *   <li>准入只看消息行——{@link #claim(Long, Long)} 用一条条件 UPDATE 抢 {@code b_mq_message}
 *       （{@code msg_status in ('0','2')} → {@code '1'}），执行端不再读 {@code b_frame_task.status}
 *       做任务级幂等；</li>
 *   <li>任务行只回写 10 个结果列——{@link #markFinished} 的 SQL 在 mapper.xml 固定列清单，
 *       不写参数列、不写节点管理列（node_id 是结果列：执行端回填自己，控制面按它回查节点名）。</li>
 * </ul>
 */
public interface TaskStateService {

    /** 按任务号读任务行（只读取参数，不做准入判定） */
    FrameTask loadByTaskNo(String taskNo);

    /**
     * 领取消息行：影响行数 &gt; 0 才算抢到；抢不到调用方直接跳过，什么都不写。
     *
     * @param msgId  消息行主键，缺失直接返回 false
     * @param nodeId 本节点主键（领取即写入归属，供按节点统计）
     * @return true = 抢到，本条消息归本节点
     */
    boolean claim(Long msgId, Long nodeId);

    /** 置执行中（status=2 + begin_time + node_id）；返回 false 表示任务行已被别的节点收口 */
    boolean markRunning(String taskNo, Long nodeId);

    /**
     * 终态回写：成功 3 / 失败 4，一次写完 10 个结果列；内部 3 次短退避。
     * 帧号随每帧记录落在 b_frame_grab_record，任务行不再回写 frame_no。
     */
    void markFinished(String taskNo, int status, Long nodeId, String failReason,
                      LocalDateTime grabTime,
                      LocalDateTime apiBeginTime, LocalDateTime apiEndTime,
                      LocalDateTime beginTime);

    /** 回写消息消费状态（{@code msg_status / consume_time / fail_reason}） */
    void markMessage(Long msgId, String msgStatus, Integer failCode);

    /**
     * 任务行是否已到终态（3 已完成 / 4 已失败 / 5 已跳过，或行已被逻辑删除）。
     *
     * <p>只用于长连接任务的停止检测：任务是否被控制面收口由控制面写库表达，
     * 执行端只读回这个结果来决定是否移除规则、释放会话，不据此做准入判定。</p>
     *
     * @param taskNo 任务号，必填
     * @return true 表示任务已结束或行不存在
     */
    boolean isTaskTerminal(String taskNo);

    /**
     * 统计本节点累计已消费消息数（msg_status=3 且 node_id 归属本节点）。
     *
     * <p>consumedTotal 的真源，低频调用（快照/心跳时）；node_id 为空的历史行不计入。</p>
     *
     * @param nodeId 本节点主键（b_frame_node.id）
     * @return 累计已消费消息数
     */
    long countConsumed(Long nodeId);

    /**
     * 统计本节点累计最终失败消息数（msg_status=4 且 node_id 归属本节点）。
     *
     * <p>failedTotal 的真源；node_id 为空的历史行不计入。</p>
     *
     * @param nodeId 本节点主键（b_frame_node.id）
     * @return 累计最终失败消息数
     */
    long countFailed(Long nodeId);
}
