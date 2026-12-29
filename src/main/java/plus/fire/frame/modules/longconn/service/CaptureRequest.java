package plus.fire.frame.modules.longconn.service;

import plus.fire.frame.modules.longconn.domain.frame.BufferedFrame;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 【类职责】
 * 一次按需抽帧请求：帧处理器提交请求后等待读取线程在下一帧到达时生成独立图片，并通过 Future 取回结果。
 *
 * <p>状态机：WAITING 等待读取线程认领；CAPTURING 读取线程已认领并正在生成图片；终态为 COMPLETED / FAILED / TIMEOUT / CANCELLED。
 * WAITING 与 CAPTURING 之间只有一个写入者能通过 CAS 成功；终态设置同样以 CAS 保证只设置一次，
 * 因此同一请求不会被重复认领，也不会被超时、关闭与读取线程同时完成。</p>
 *
 * <p>能力边界：只保存一次抽帧请求的状态与结果，不做等待超时控制、不操作解码器与图片缓冲。</p>
 */
public class CaptureRequest {

    /** 请求生命周期状态：由等待、被认领到终态单向流转。 */
    public enum CaptureRequestStatus {
        /** 已提交，等待读取线程认领 */
        WAITING,
        /** 读取线程已认领，正在生成图片 */
        CAPTURING,
        /** 图片已生成并完成 Future */
        COMPLETED,
        /** 生成图片或读取中断导致失败 */
        FAILED,
        /** 等待方超时，读取线程不得再生成图片 */
        TIMEOUT,
        /** 请求被取消（会话关闭等） */
        CANCELLED
    }

    private final String requestId;
    private final long requestNanoTime;
    private final long timeoutMs;
    private final AtomicReference<CaptureRequestStatus> status = new AtomicReference<>(CaptureRequestStatus.WAITING);
    private final CompletableFuture<BufferedFrame> future = new CompletableFuture<>();
    /** 提交请求时所在的待处理槽位，仅用于超时/完成后清理本请求占用，避免误清后续请求。 */
    private AtomicReference<CaptureRequest> pendingSlot;

    /**
     * 【方法职责】
     * 创建一条等待读取线程处理的抽帧请求，状态初始化为 WAITING。
     *
     * <p>【业务行为】
     * 保存请求标识、提交时的单调时钟纳秒值与等待超时，其他状态由实例字段初始化。
     *
     * <p>【前置条件】
     * 调用方传入请求标识、提交时间与超时毫秒数；本构造不校验非空与范围。
     *
     * <p>【后置条件】
     * 请求处于 WAITING，Future 尚未完成，尚未被读取线程认领。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无持久化、外部交互或资源占用。
     *
     * <p>【能力边界】
     * 只创建请求对象，不提交给读取线程，也不开始等待。
     *
     * @param requestId     请求标识，用于日志区分
     * @param requestNanoTime 提交请求时的单调时钟纳秒值
     * @param timeoutMs     等待图片生成的最长毫秒数
     */
    public CaptureRequest(String requestId, long requestNanoTime, long timeoutMs) {
        this(requestId, requestNanoTime, timeoutMs, null);
    }

    /**
     * 【方法职责】
     * 创建一条带待处理槽位引用的抽帧请求：除保存请求属性外，记录其占用槽位以便完成时安全清理。
     *
     * <p>【业务行为】
     * 保存请求标识、提交时间、超时毫秒数与槽位引用；状态初始化为 WAITING。
     *
     * <p>【前置条件】
     * 槽位引用可空；本构造不校验入参。
     *
     * <p>【后置条件】
     * 请求处于 WAITING，Future 尚未完成；槽位引用指向调用方传入的 {@code pendingSlot}。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无持久化、外部交互或资源占用。
     *
     * <p>【能力边界】
     * 只保存引用，不把请求放入槽位，也不启动等待。
     *
     * @param requestId       请求标识
     * @param requestNanoTime 提交请求时的单调时钟纳秒值
     * @param timeoutMs       等待图片生成的最长毫秒数
     * @param pendingSlot     待处理请求槽位引用，可为 null
     */
    public CaptureRequest(String requestId, long requestNanoTime, long timeoutMs,
                          AtomicReference<CaptureRequest> pendingSlot) {
        this.requestId = requestId;
        this.requestNanoTime = requestNanoTime;
        this.timeoutMs = timeoutMs;
        this.pendingSlot = pendingSlot;
    }

    /**
     * 【方法职责】
     * 读取线程尝试认领请求，把 WAITING 推进为 CAPTURING。
     *
     * <p>【业务行为】
     * 仅当当前状态为 WAITING 时通过 CAS 置为 CAPTURING 并返回 true；已超时、已取消、已被其他处理标记失败等终态返回 false。
     *
     * <p>【前置条件】
     * 由唯一持有解码器的读取线程在拿到一帧后调用；任意线程可调用，但只有首次成功者继续处理。
     *
     * <p>【后置条件】
     * 成功时状态为 CAPTURING，其他线程的后续认领都会失败；失败时状态保持不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：可能把状态从 WAITING 改为 CAPTURING；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只做认领，不生成图片，不设置超时或失败结果。
     *
     * @return 认领成功为 true，否则为 false
     */
    public boolean tryClaim() {
        return status.compareAndSet(CaptureRequestStatus.WAITING, CaptureRequestStatus.CAPTURING);
    }

    /**
     * 【方法职责】
     * 用生成的图片完成本次请求，把 CAPTURING 推进为 COMPLETED 并完成 Future。
     *
     * <p>【业务行为】
     * 仅当状态为 CAPTURING 且 Future 尚未结束时，把状态 CAS 为 COMPLETED 并正常完成 Future；
     * 等待方已超时放弃（Future 已完成）时不再交付图片，并清理请求槽位，返回 false。
     *
     * <p>【前置条件】
     * 调用方必须已成功认领请求且 frame 非 null；本方法不校验非空，但 Future 对 null 会抛异常。
     *
     * <p>【后置条件】
     * 成功时状态为 COMPLETED，Future 以 frame 正常完成；失败时状态可能为 TIMEOUT 或终态，槽位清理只针对本请求。
     *
     * <p>【异常语义】
     * 无业务异常；frame 为 null 时 Future 抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 状态变化：可能把状态改为 COMPLETED；影响等待该 Future 的线程；清理待处理请求槽位。
     * 无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只完成结果交付，不负责超时、取消或读取线程循环。
     *
     * @param frame 本次按需生成的独立图片结果，必填且非 null
     * @return 本次完成生效为 true；等待方已放弃或请求已处于其他终态时为 false
     */
    public boolean complete(BufferedFrame frame) {
        if (!status.compareAndSet(CaptureRequestStatus.CAPTURING, CaptureRequestStatus.COMPLETED)) {
            return false;
        }
        if (!future.complete(frame)) {
            // 等待方已超时放弃：把状态收尾为 TIMEOUT 并释放请求槽位，避免请求停在生成中或占住槽位
            status.compareAndSet(CaptureRequestStatus.COMPLETED, CaptureRequestStatus.TIMEOUT);
            cleanupSlot();
            return false;
        }
        return true;
    }

    /**
     * 【方法职责】
     * 清理本请求在读取线程待处理槽位中的占用，只清理仍指向本请求的槽位。
     *
     * <p>【业务行为】
     * 若构造时传入了待处理槽位引用，则仅当槽位当前值等于本请求时 CAS 置空，不误清后续请求。
     *
     * <p>【前置条件】
     * 无特定线程要求，可重复调用。
     *
     * <p>【后置条件】
     * 槽位为空或指向本请求时被置空；指向其他请求时保持不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：可能清空待处理槽位；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只清理槽位，不取消或结束请求，不修改 Future。
     */
    private void cleanupSlot() {
        if (pendingSlot != null) {
            pendingSlot.compareAndSet(this, null);
        }
    }

    /**
     * 【方法职责】
     * 以失败原因结束本次请求，把 WAITING 或 CAPTURING 推进为 FAILED 并以异常完成 Future。
     *
     * <p>【业务行为】
     * 读取线程在生成图片失败、流中断或关闭时调用；只有当前处于 WAITING 或 CAPTURING 才推进，
     * 已超时、已取消或已完成的请求不做任何改变。
     *
     * <p>【前置条件】
     * 任意线程可调用；reason 为失败描述，可为 null。
     *
     * <p>【后置条件】
     * 成功时状态为 FAILED，Future 以 {@link java.util.concurrent.CompletionException} 包裹的
     * {@link IllegalStateException} 异常完成，异常消息为 reason；失败时状态与 Future 不变。
     *
     * <p>【异常语义】
     * 不向调用方抛出异常。
     *
     * <p>【副作用】
     * 状态变化：可能把状态改为 FAILED；影响等待 Future 的线程；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只结束请求，不负责判断流是否可用、清理请求槽位或停止读取线程。
     *
     * @param reason 失败原因描述，可为 null
     * @return 本次失败生效为 true；请求已处于其他终态时为 false
     */
    public boolean fail(String reason) {
        while (true) {
            CaptureRequestStatus current = status.get();
            if (current != CaptureRequestStatus.WAITING && current != CaptureRequestStatus.CAPTURING) {
                return false;
            }
            if (status.compareAndSet(current, CaptureRequestStatus.FAILED)) {
                future.completeExceptionally(new IllegalStateException(reason));
                return true;
            }
        }
    }

    /**
     * 【方法职责】
     * 以超时结束本次请求：尚未被认领的请求推进为 TIMEOUT，正在生成图片的请求只让等待方放弃。
     *
     * <p>【业务行为】
     * 提交请求的线程在等待超时后调用。若当前为 WAITING，CAS 为 TIMEOUT 并成功返回；
     * 若已是 CAPTURING，说明读取线程已开始生成图片，不强行打断当前转换，只在 future 上设置超时结果并返回，
     * 由读取线程在转换完成后观察到终态并丢弃结果；其他终态直接返回。
     *
     * <p>【前置条件】
     * 调用方传入超时毫秒数；超时请求不能再被读取线程认领且不能长期占用待处理槽位，
     * 槽位清理由提交方在等待结束后完成。
     *
     * <p>【后置条件】
     * 返回 true 时请求已处于 TIMEOUT 或等待的 Future 已超时完成；之后读取线程即使认领失败或完成图片都不会再交付结果。
     * 返回 false 时请求已处于其他终态。
     *
     * <p>【异常语义】
     * 不向调用方抛出异常。
     *
     * <p>【副作用】
     * 状态变化：WAITING 时置为 TIMEOUT；影响等待 Future 的线程；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只处理超时语义，不释放底层 Frame 或转换器，不清理请求槽位，也不停止读取线程。
     *
     * @param timeoutMs 本次等待超时的毫秒数
     * @return 超时生效为 true；请求已处于其他终态时为 false
     */
    public boolean timeout(long timeoutMs) {
        if (status.compareAndSet(CaptureRequestStatus.WAITING, CaptureRequestStatus.TIMEOUT)) {
            future.completeExceptionally(new TimeoutException("等待抽帧图片超时：" + timeoutMs + "ms"));
            return true;
        }
        // 等待方超时与读取线程认领竞争：可能恰好在 CAS 失败后状态已转 CAPTURING，
        // 此时不打断当前图片生成，只让等待方以超时结束，读取线程完成后因非 CAPTURING 终态而丢弃结果
        if (status.get() == CaptureRequestStatus.CAPTURING
                && future.completeExceptionally(new TimeoutException("等待抽帧图片超时：" + timeoutMs + "ms"))) {
            return true;
        }
        return false;
    }

    /**
     * 【方法职责】
     * 取消本次请求，把 WAITING 或 CAPTURING 推进为 CANCELLED 并以取消异常完成 Future。
     *
     * <p>【业务行为】
     * 会话关闭或上层主动取消时调用；只有当前处于 WAITING 或 CAPTURING 才推进，其他终态不改变；
     * 推进成功后以 {@link java.util.concurrent.CancellationException} 完成 Future，唤醒等待方。
     *
     * <p>【前置条件】
     * 任意线程可调用，可重复调用；reason 为取消原因，可为 null。
     *
     * <p>【后置条件】
     * 成功时状态为 CANCELLED，Future 以取消异常完成；失败时状态与 Future 不变。
     *
     * <p>【异常语义】
     * 不向调用方抛出异常。
     *
     * <p>【副作用】
     * 状态变化：可能把状态改为 CANCELLED；影响等待 Future 的线程；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只结束请求，不操作解码器、转换器与读取线程。
     *
     * @param reason 取消原因描述，可为 null
     * @return 本次取消生效为 true；请求已处于其他终态时为 false
     */
    public boolean cancel(String reason) {
        while (true) {
            CaptureRequestStatus current = status.get();
            if (current != CaptureRequestStatus.WAITING && current != CaptureRequestStatus.CAPTURING) {
                return false;
            }
            if (status.compareAndSet(current, CaptureRequestStatus.CANCELLED)) {
                future.cancel(false);
                return true;
            }
        }
    }

    /**
     * 【方法职责】
     * 判断请求是否仍可被读取线程认领。
     *
     * <p>【业务行为】
     * 仅当状态为 WAITING 时返回 true；超时、取消、失败、完成与正在生成图片都返回 false。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读状态，不做认领。
     *
     * @return 仍可被认领时为 true，否则为 false
     */
    public boolean isWaiting() {
        return status.get() == CaptureRequestStatus.WAITING;
    }

    /**
     * 【方法职责】
     * 返回等待图片结果的 Future，供提交线程按超时等待。
     *
     * <p>【业务行为】
     * 直接返回内部 Future 引用，不复制、不做超时转换。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只返回引用，不负责等待超时、取消或异常包装。
     *
     * @return 请求结果 Future，非 null
     */
    public CompletableFuture<BufferedFrame> getFuture() {
        return future;
    }

    /**
     * 【方法职责】
     * 读取请求当前所处状态。
     *
     * <p>【业务行为】
     * 直接返回原子状态字段的当前值。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读取快照，不等待状态变化。
     *
     * @return 当前请求状态，非 null
     */
    public CaptureRequestStatus getStatus() {
        return status.get();
    }

    /**
     * 【方法职责】
     * 读取请求标识。
     *
     * <p>【业务行为】
     * 直接返回创建时保存的 requestId。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不负责标识去重。
     *
     * @return 请求标识，可能为 null
     */
    public String getRequestId() {
        return requestId;
    }

    /**
     * 【方法职责】
     * 读取提交请求时的单调时钟纳秒值。
     *
     * <p>【业务行为】
     * 直接返回创建时保存的纳秒值，可用于计算请求等待时长。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不做时钟校准。
     *
     * @return 请求提交时的单调时钟纳秒值
     */
    public long getRequestNanoTime() {
        return requestNanoTime;
    }

    /**
     * 【方法职责】
     * 读取请求的等待超时毫秒数。
     *
     * <p>【业务行为】
     * 直接返回创建时保存的超时毫秒数。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不做超时判定。
     *
     * @return 请求超时毫秒数
     */
    public long getTimeoutMs() {
        return timeoutMs;
    }

    /**
     * 【方法职责】
     * 判断请求是否已处于任意终态。
     *
     * <p>【业务行为】
     * 状态为 COMPLETED、FAILED、TIMEOUT、CANCELLED 时返回 true；WAITING 与 CAPTURING 返回 false。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读状态做集合判定，不区分具体终态。
     *
     * @return 已处于终态为 true，否则为 false
     */
    public boolean isTerminal() {
        CaptureRequestStatus current = status.get();
        return current != CaptureRequestStatus.WAITING && current != CaptureRequestStatus.CAPTURING;
    }
}
