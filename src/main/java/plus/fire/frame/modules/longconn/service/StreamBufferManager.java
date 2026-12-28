package plus.fire.frame.modules.longconn.service;

import org.springframework.stereotype.Component;
import plus.fire.frame.modules.longconn.domain.frame.BufferedFrame;

import java.awt.image.BufferedImage;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 【类职责】
 * 按设备维护有界解码帧缓冲：读取线程持续向对应设备写入最近解码帧，帧处理器按需等待并取走最新一帧。
 *
 * <p>这里没有采用“压缩 packet 缓冲 + GOP 边界可解码”的方案：javacv 的
 * {@code FFmpegFrameGrabber} 没有独立解码器，packet 解码状态绑定在抓帧器内部，无法离线缓存 packet 再解码。
 * 因此由读取线程持续读取并在独立解码上下文中维护状态，读取线程把最近若干帧放入本缓冲，帧处理器只通过缓冲取帧。</p>
 *
 * <p>有界约束：每设备最多保留 {@link #MAX_FRAMES_PER_DEVICE} 帧，超出时按帧边界淘汰最旧帧；
 * 每帧都是读取线程新建的独立图片，不与其他帧共享像素缓冲，取帧方可直接缩放与编码。</p>
 */
@Component
public class StreamBufferManager {

    /** 每设备保留帧数上限：足够覆盖一次调度节拍的抖动，又不会积压内存 */
    private static final int MAX_FRAMES_PER_DEVICE = 6;

    private final ConcurrentHashMap<String, DeviceBuffer> buffers = new ConcurrentHashMap<>();
    private final AtomicLong sequence = new AtomicLong(0);

    /**
     * 【方法职责】
     * 写入一帧解码结果，供帧处理器后续通过 {@link #awaitLatest} 取用。
     *
     * <p>【业务行为】
     * 设备编码或图片为空时直接忽略，不创建缓冲；否则按设备取（无则新建）缓冲，生成单调递增序号后写入。
     * 序号全局递增，用于区分帧的新旧。
     *
     * <p>【前置条件】
     * 调用方负责保证图片为不再复用的独立副本（读取线程已复制）；本方法只校验非空。
     *
     * <p>【后置条件】
     * 写入成功后该设备缓冲持有新帧并唤醒等待取帧的线程；超过上限时最旧帧被淘汰。
     * 入参为空时不产生任何变化。
     *
     * <p>【异常语义】
     * 不抛出异常；内部不捕获运行时异常（当前实现不会产生业务异常）。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：修改指定设备的缓冲队列与最新帧引用、递增全局序号。
     * 外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只负责入缓冲与淘汰旧帧，不复制图片、不校验帧内容，也不负责清理设备缓冲。
     *
     * @param deviceCode        设备编码，可为 null；为 null 时忽略本次写入
     * @param image             读取线程新建的图片，所有权移交给缓冲，可为 null；为 null 时忽略
     * @param captureTimeMillis 取帧时间戳，透传到 {@link BufferedFrame}，无范围校验
     */
    public void offer(String deviceCode, BufferedImage image, long captureTimeMillis) {
        if (deviceCode == null || image == null) {
            return;
        }
        DeviceBuffer buffer = buffers.computeIfAbsent(deviceCode, key -> new DeviceBuffer());
        buffer.offer(new BufferedFrame(image, captureTimeMillis, sequence.incrementAndGet()));
    }

    /**
     * 【方法职责】
     * 等待并取出指定设备当前最新的一帧解码图。
     *
     * <p>【业务行为】
     * 设备没有缓冲时立即返回 null；有缓冲时把超时下限收敛为 1 毫秒后等待该设备出现最新帧，
     * 超时仍未收到新帧则返回 null，否则返回最近写入的帧。
     *
     * <p>【前置条件】
     * 调用方需传入设备编码与等待超时；本方法自行处理空缓冲与超时下限。
     *
     * <p>【后置条件】
     * 不消费队列中的帧（帧保留到被淘汰或缓冲清理），只返回最新帧引用。
     *
     * <p>【异常语义】
     * 不向调用方抛出异常；等待被中断时恢复当前线程中断标记并返回当前最新帧（可能为 null）。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：等待期间可能阻塞调用线程，被中断时设置线程中断标记。
     * 外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法不负责图片复制与编码，也不判断读取线程是否已退出；断流判定由上层依据返回值与读取者状态完成。
     *
     * @param deviceCode 设备编码，必填且非 null 才可能命中缓冲；为 null 时返回 null
     * @param timeoutMs  最长等待毫秒数，非正值会被收敛为 1 毫秒
     * @return 设备当前最新帧；设备无缓冲或等待超时时为 null
     */
    public BufferedFrame awaitLatest(String deviceCode, long timeoutMs) {
        DeviceBuffer buffer = buffers.get(deviceCode);
        if (buffer == null) {
            return null;
        }
        return buffer.awaitLatest(Math.max(1L, timeoutMs));
    }

    /**
     * 【方法职责】
     * 清理指定设备的全部缓冲帧，用于会话关闭后释放该设备的画面内存。
     *
     * <p>【业务行为】
     * 设备编码非空时从缓冲表移除该设备条目；为空时不做任何事。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 移除后该设备不再有缓冲帧，等待中的取帧方不会因本次清理被唤醒，后续写入会重新创建缓冲。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：移除该设备的缓冲条目（含帧引用）。
     * 外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只移除缓冲，不关闭视频会话或读取线程，也不清理其他设备缓冲。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时不执行清理
     */
    public void clear(String deviceCode) {
        if (deviceCode != null) {
            buffers.remove(deviceCode);
        }
    }

    /**
     * 【方法职责】
     * 清空全部设备的解码帧缓冲，用于节点整体停止时的内存清理。
     *
     * <p>【业务行为】
     * 直接清空缓冲表。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 全部设备缓冲条目被移除；后续写入会重新创建条目。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：清空全部缓冲条目。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只清理缓冲，不负责关闭视频会话或读取线程。
     */
    public void clearAll() {
        buffers.clear();
    }

    /**
     * 【方法职责】
     * 返回指定设备当前缓冲的帧数量，供诊断与测试观察缓冲水位。
     *
     * <p>【业务行为】
     * 设备无缓冲时返回 0，否则返回该设备缓冲队列长度。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 缓冲状态保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只返回计数，不返回帧内容，也不保证并发下数值的实时一致性。
     *
     * @param deviceCode 设备编码，可为 null；为 null 或未建档时返回 0
     * @return 当前缓冲帧数，范围 0 到 {@link #MAX_FRAMES_PER_DEVICE}
     */
    public int bufferedCount(String deviceCode) {
        DeviceBuffer buffer = buffers.get(deviceCode);
        return buffer == null ? 0 : buffer.size();
    }

    /**
     * 【类职责】
     * 单个设备的解码帧缓冲：保存有界队列与最新帧引用，并对写入、等待取帧与计数提供线程安全的同步访问。
     *
     * <p>能力边界：只维护本设备的帧集合与等待唤醒，不感知会话生命周期，也不做图片转换。</p>
     */
    private static final class DeviceBuffer {
        private final Deque<BufferedFrame> frames = new ArrayDeque<>();
        private BufferedFrame latest;

        /**
         * 【方法职责】
         * 把一帧放入本设备缓冲并唤醒正在等待取帧的线程。
         *
         * <p>【业务行为】
         * 帧追加到队尾并更新最新帧引用，队列超过上限时从队头淘汰最旧帧。
         *
         * <p>【前置条件】
         * 调用方保证 frame 非 null；本方法不校验。
         *
         * <p>【后置条件】
         * 最新帧指向 frame，队列长度不超过上限，所有等待线程被唤醒。
         *
         * <p>【异常语义】
         * 不抛出异常。
         *
         * <p>【副作用】
         * 数据持久化：无。状态变化：修改本缓冲队列与最新帧引用、唤醒等待线程。
         * 外部交互：无。消息与任务：无。文件及资源：无。
         *
         * <p>【能力边界】
         * 只维护缓冲内容，不复制图片，也不负责跨设备协调。
         *
         * @param frame 待缓冲的解码帧，必填且非 null
         */
        synchronized void offer(BufferedFrame frame) {
            frames.addLast(frame);
            latest = frame;
            // 按帧边界淘汰最旧帧：不做部分帧裁剪，避免留下不可用的半帧
            while (frames.size() > MAX_FRAMES_PER_DEVICE) {
                frames.removeFirst();
            }
            notifyAll();
        }

        /**
         * 【方法职责】
         * 在当前缓冲上等待并返回最新帧，超时返回 null。
         *
         * <p>【业务行为】
         * 已存在最新帧时立即返回；否则按超时时间循环等待，直到出现最新帧、超时或被中断。
         * 被中断时恢复线程中断标记并提前结束等待。
         *
         * <p>【前置条件】
         * 调用方需传入正数超时毫秒；本方法按绝对截止时间计算剩余等待时长。
         *
         * <p>【后置条件】
         * 不消费缓冲中的帧，只返回当时的最新帧引用；不修改缓冲内容。
         *
         * <p>【异常语义】
         * 不向调用方抛出异常；等待期间捕获 {@link InterruptedException} 并恢复中断标记。
         *
         * <p>【副作用】
         * 数据持久化：无。状态变化：等待期间阻塞调用线程，被中断时设置线程中断标记。
         * 外部交互：无。消息与任务：无。文件及资源：无。
         *
         * <p>【能力边界】
         * 只负责等待与返回引用，不判断读取线程是否存活，也不复制帧。
         *
         * @param timeoutMs 最长等待毫秒数，应为正数
         * @return 本设备最新帧；等待超时且此前无帧时为 null
         */
        synchronized BufferedFrame awaitLatest(long timeoutMs) {
            if (latest == null) {
                long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
                while (latest == null) {
                    long remainingMs = (deadline - System.nanoTime()) / 1_000_000L;
                    if (remainingMs <= 0) {
                        break;
                    }
                    try {
                        wait(remainingMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
            return latest;
        }

        /**
         * 【方法职责】
         * 返回当前缓冲队列中的帧数量。
         *
         * <p>【业务行为】
         * 直接读取队列长度。
         *
         * <p>【前置条件】
         * 无额外调用前置条件。
         *
         * <p>【后置条件】
         * 缓冲内容保持不变。
         *
         * <p>【异常语义】
         * 不抛出异常。
         *
         * <p>【副作用】
         * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
         *
         * <p>【能力边界】
         * 只返回计数，不返回或消费帧。
         *
         * @return 缓冲队列长度，范围 0 到 {@link #MAX_FRAMES_PER_DEVICE}
         */
        synchronized int size() {
            return frames.size();
        }
    }
}
