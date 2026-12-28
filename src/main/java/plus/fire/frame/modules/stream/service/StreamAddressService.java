package plus.fire.frame.modules.stream.service;

import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.stream.domain.StreamAddress;

/**
 * 取址入口契约：本节点要抽帧时，流地址从这里拿。
 *
 * <p>顺序为本地缓存 → Redis 缓存 → 抢锁 → 锁内复查 → 真取址；
 * 失败只有设备信息缺失与取址失败两种出口，统一抛 {@link FrameException}。</p>
 */
public interface StreamAddressService {

    /**
     * 取一条可用的流地址。
     *
     * @throws FrameException 失败码 2（设备信息缺失 / 取址失败 / 等锁超时未命中）或 3（设备离线）
     */
    StreamAddress resolve(FrameTask task);

    /** 判定一次拉流失败是否是地址本身不可用 */
    boolean isAddressFailure(Throwable cause);

    /** 作废某设备的本地与 Redis 缓存地址 */
    void invalidate(String deviceCode);
}
