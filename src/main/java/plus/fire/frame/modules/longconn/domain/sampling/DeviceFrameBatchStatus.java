package plus.fire.frame.modules.longconn.domain.sampling;

/**
 * 设备抽帧批次的生命周期状态。
 *
 * <p>【能力边界】状态机只有单向推进，允许的迁移都写在
 * {@link DeviceFrameBatch} 的对应方法里；本枚举只承载取值，不承载迁移逻辑。</p>
 */
public enum DeviceFrameBatchStatus {

    /** 已建立、仍在合并策略请求，尚未开始抽帧 */
    WAITING_CAPTURE,

    /** 抽帧任务已领取（占用已登记），正在持续读取视频流取图 */
    CAPTURING,

    /** 图片已产生并封口，策略集合已固化，等待分发到算法执行线程池 */
    IMAGE_READY,

    /** 已提交到算法执行线程池，快照正在逐策略处理 */
    DISTRIBUTING,

    /** 全部策略处理完成（含个别策略中途失败，失败已写入记录与回写） */
    COMPLETED,

    /** 抽帧或分发失败，批次作废；请求帧号已预留，由下一次调度重新补齐 */
    FAILED
}
