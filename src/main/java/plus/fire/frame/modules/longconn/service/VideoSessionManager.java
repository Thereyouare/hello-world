package plus.fire.frame.modules.longconn.service;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.sampling.SamplingRule;
import plus.fire.frame.modules.longconn.domain.stream.StreamInfo;
import plus.fire.frame.modules.longconn.domain.stream.VideoSession;
import plus.fire.frame.modules.stream.domain.StreamAddress;
import plus.fire.frame.modules.stream.service.StreamAddressService;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 【类职责】
 * 视频会话管理器：按设备维护唯一的视频会话及其流读取者，负责会话的建立、查询、失效与关闭。
 *
 * <p>取址统一走 {@link StreamAddressService}（执行端自取址），并把取址调用记入
 * {@code b_frame_call_log}。会话的创建与关闭同设备规则引用保持一致：设备规则清空后由
 * {@link RuntimeManager} 立即释放会话，不保留空闲会话。</p>
 *
 * <p>能力边界：不调度抽帧、不判断规则到期、不执行落盘与算法调用；连接重试次数与失败收口由 RuntimeManager 决策。</p>
 */
@Slf4j
@Component
public class VideoSessionManager {

    private final StreamAddressService streamAddressService;
    private final CallLogService callLogService;
    private final StreamBufferManager bufferManager;
    private final ConcurrentHashMap<String, ManagedSession> sessions = new ConcurrentHashMap<>();
    private final AtomicInteger sessionSeq = new AtomicInteger(0);

    /**
     * 【方法职责】
     * 注入视频会话管理器所需的取址、调用流水与帧缓冲依赖。
     *
     * <p>【业务行为】
     * 仅保存依赖引用，构造阶段不建立会话、不访问外部服务。
     *
     * <p>【前置条件】
     * 调用方必须提供非空的依赖实例；本方法不校验。
     *
     * <p>【后置条件】
     * 会话表为空，序列号从 0 开始。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只完成依赖装配，不负责连接建立与资源释放。
     *
     * @param streamAddressService 流地址服务，必填且非 null
     * @param callLogService       接口调用流水服务，必填且非 null
     * @param bufferManager        解码帧缓冲管理器，必填且非 null
     */
    public VideoSessionManager(StreamAddressService streamAddressService,
                               CallLogService callLogService,
                               StreamBufferManager bufferManager) {
        this.streamAddressService = streamAddressService;
        this.callLogService = callLogService;
        this.bufferManager = bufferManager;
    }

    /**
     * 【方法职责】
     * 为设备建立一条新的视频会话并启动其流读取者，替换该设备原有会话。
     *
     * <p>【业务行为】
     * 先用最密集规则对应的任务向流地址服务取址并写入一条 VIDEO_CLOUD/STREAM 调用流水；
     * 取址成功后按任务配置的连接/读取超时构造流信息，递增设备连接代次生成新会话与读取者并等待连接建立；
     * 建连成功后把新会话登记到设备槽位，并关闭、标记被替换的旧会话。取址失败与建连失败都会写失败流水并抛出带失败码的异常。
     *
     * <p>【前置条件】
     * 调用方必须已持有该设备的连接锁（{@link DeviceRuntime#tryLockConnect()}），并保证 primary 非空且其任务已加载完整配置。
     *
     * <p>【后置条件】
     * 成功时设备槽位指向新会话，新会话处于已连接、读取中状态，旧会话已请求关闭并标记关闭；
     * 失败时不会登记会话，本次新建的读取者被关闭，会话被标记失败。
     *
     * <p>【异常语义】
     * 取址阶段的运行时异常转换成 {@link FrameException}（沿用原失败码，非 FrameException 用处理异常码）抛出；
     * 会话建立阶段的运行时异常在关闭本次读取者后转换成 {@link FrameException}（沿用原失败码，非 FrameException 用拉流超时码）抛出。
     *
     * <p>【副作用】
     * 数据持久化：向 {@code b_frame_call_log} 写入取址调用流水（成功与失败各一条）。
     * 状态变化：递增设备连接代次、登记新会话、关闭并标记旧会话、修改会话连接/读取状态。
     * 外部交互：调用流地址服务取址、建立视频流连接。消息与任务：无。
     * 文件及资源：创建读取线程与解码资源，替换旧会话时触发旧读取者释放资源。
     *
     * <p>【能力边界】
     * 本方法负责取址、建连与登记，不负责重连次数统计、退避与任务失败收口（由 RuntimeManager 处理），也不负责抽帧调度。
     *
     * @param runtime 设备运行实例，必填且非 null；其当前连接代次会被递增
     * @param primary 决定取址与超时配置的最密集生效规则，必填且非 null，必须带有任务与信封信息
     * @return 新建并已连接成功的视频会话，非 null
     * @throws FrameException 取址失败或视频会话建立失败时抛出，携带对应失败码
     */
    public VideoSession connect(DeviceRuntime runtime, SamplingRule primary) {
        String deviceCode = runtime.getDeviceCode();
        FrameTask task = primary.getTask();
        LocalDateTime resolveBegin = LocalDateTime.now();
        StreamAddress address;
        try {
            address = streamAddressService.resolve(task);
            callLogService.write(task.getTaskNo(), task.getId(), task.getDeviceCode(),
                    FrameConstants.FRAME_NO_NONE, FrameConstants.CALL_TYPE_VIDEO_CLOUD, "streamUrl",
                    1, resolveBegin, LocalDateTime.now(), true, null, null);
        } catch (RuntimeException e) {
            int failCode = e instanceof FrameException fe ? fe.getFailCode() : FrameConstants.FAIL_PROCESS_ERROR;
            callLogService.write(task.getTaskNo(), task.getId(), task.getDeviceCode(),
                    FrameConstants.FRAME_NO_NONE, FrameConstants.CALL_TYPE_VIDEO_CLOUD, "streamUrl",
                    1, resolveBegin, LocalDateTime.now(), false, null, truncate(e.getMessage(), 500));
            throw new FrameException(failCode, "取址失败：" + brief(e), e);
        }
        StreamInfo info = new StreamInfo(address.url(), address.streamType(),
                task.getConnectTimeoutSeconds(), task.getReadTimeoutSeconds());
        int generation = runtime.nextConnectionGeneration();
        VideoSession session = new VideoSession(deviceCode + "-" + generation + "-" + sessionSeq.incrementAndGet(),
                deviceCode, info, generation);
        StreamIngestion ingestion = new StreamIngestion(session, bufferManager);
        try {
            ingestion.open();
        } catch (RuntimeException e) {
            ingestion.close();
            session.markFailed(brief(e));
            int failCode = e instanceof FrameException fe ? fe.getFailCode() : FrameConstants.FAIL_GRAB_TIMEOUT;
            throw new FrameException(failCode, "视频会话建立失败：" + brief(e), e);
        }
        ManagedSession previous = sessions.put(deviceCode, new ManagedSession(session, ingestion));
        if (previous != null && previous.session() != session) {
            previous.ingestion().close();
            previous.session().markClosed();
        }
        log.info("长连接视频会话建立成功 deviceCode={} sessionId={} generation={}",
                deviceCode, session.getSessionId(), session.getConnectionGeneration());
        return session;
    }

    /**
     * 【方法职责】
     * 判断设备当前是否存在已连接且读取线程仍在运行的视频会话。
     *
     * <p>【业务行为】
     * 设备编码为空或未登记会话时返回 false；否则同时校验会话连接状态与读取者运行状态。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只做状态判断，不触发连接或重连，也不保证缓冲中已有可取的帧。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时返回 false
     * @return 存在已连接且读取者运行中的会话时为 true，否则为 false
     */
    public boolean isConnected(String deviceCode) {
        ManagedSession managed = deviceCode == null ? null : sessions.get(deviceCode);
        return managed != null && managed.session().isConnected() && managed.ingestion().isRunning();
    }

    /**
     * 【方法职责】
     * 返回指定设备当前的流读取者，供帧处理器取帧。
     *
     * <p>【业务行为】
     * 设备编码为空或未登记会话时返回 null；否则返回登记会话的读取者。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只返回引用，不保证读取者正在运行或会话已连接。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时返回 null
     * @return 该设备的流读取者；无会话时为 null
     */
    public StreamIngestion ingestion(String deviceCode) {
        ManagedSession managed = deviceCode == null ? null : sessions.get(deviceCode);
        return managed == null ? null : managed.ingestion();
    }

    /**
     * 【方法职责】
     * 返回指定设备当前的视频会话。
     *
     * <p>【业务行为】
     * 设备编码为空或未登记会话时返回 null；否则返回登记的会话对象。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只返回引用，不校验会话连接状态。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时返回 null
     * @return 该设备的视频会话；无会话时为 null
     */
    public VideoSession session(String deviceCode) {
        ManagedSession managed = deviceCode == null ? null : sessions.get(deviceCode);
        return managed == null ? null : managed.session();
    }

    /**
     * 【方法职责】
     * 返回指定设备当前会话的连接代次，用于判断一次帧执行是否仍属于当前连接。
     *
     * <p>【业务行为】
     * 设备编码为空或未登记会话时返回 0；否则返回会话创建时记录的连接代次。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只读取代次，不负责代次递增与校验。
     *
     * @param deviceCode 设备编码，可为 null；为 null 或无会话时返回 0
     * @return 当前会话连接代次；无会话时为 0
     */
    public int currentGeneration(String deviceCode) {
        ManagedSession managed = deviceCode == null ? null : sessions.get(deviceCode);
        return managed == null ? 0 : managed.session().getConnectionGeneration();
    }

    /**
     * 【方法职责】
     * 使指定代次的视频会话失效并释放其资源，用于取帧失败后主动断开当前连接。
     *
     * <p>【业务行为】
     * 只有当设备当前登记的会话代次与入参一致时才移除该会话，移除成功后关闭读取者、
     * 标记会话关闭并清空设备解码缓冲；代次不匹配（例如迟到的旧连接事件）时不做任何操作。
     *
     * <p>【前置条件】
     * 调用方需提供设备编码与期望失效的连接代次；本方法自行比对代次并保证只移除匹配项。
     *
     * <p>【后置条件】
     * 代次匹配且移除成功时设备槽位被清空、会话关闭、读取者被请求关闭、缓冲被清理；
     * 未匹配或未移除时状态保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常；代次不匹配属于正常忽略路径。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：移除会话登记、标记会话关闭、设置读取者关闭标记。
     * 外部交互：无。消息与任务：无。文件及资源：中断读取线程并触发其释放解码资源、清理帧缓冲。
     *
     * <p>【能力边界】
     * 只负责失效并关闭会话，不负责触发重连与连接失败计数。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时直接返回
     * @param generation 期望失效的连接代次，必须与当前会话代次一致
     */
    public void invalidate(String deviceCode, int generation) {
        ManagedSession managed = deviceCode == null ? null : sessions.get(deviceCode);
        if (managed == null || managed.session().getConnectionGeneration() != generation) {
            return;
        }
        if (sessions.remove(deviceCode, managed)) {
            managed.ingestion().close();
            managed.session().markClosed();
            bufferManager.clear(deviceCode);
            log.info("长连接视频会话失效关闭 deviceCode={} generation={}", deviceCode, generation);
        }
    }

    /**
     * 【方法职责】
     * 关闭并移除指定设备的视频会话，用于规则清空或控制面点对点关闭会话。
     *
     * <p>【业务行为】
     * 设备编码为空或未登记会话时返回 false；否则移除登记项、关闭读取者、标记会话关闭并清空设备缓冲，返回 true。
     *
     * <p>【前置条件】
     * 无额外调用前置条件；传入空编码按无会话处理。
     *
     * <p>【后置条件】
     * 返回 true 时设备槽位为空、读取者被请求关闭、会话标记关闭、缓冲被清理；返回 false 时无状态变化。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：移除会话登记、标记会话关闭、设置读取者关闭标记。
     * 外部交互：无。消息与任务：无。文件及资源：中断读取线程并触发其释放解码资源、清理帧缓冲。
     *
     * <p>【能力边界】
     * 只关闭会话，不负责移除设备规则或运行实例；也不负责重连决策。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时返回 false
     * @return 找到并关闭了会话时为 true；设备编码为空或未登记会话时为 false
     */
    public boolean close(String deviceCode) {
        if (deviceCode == null) {
            return false;
        }
        ManagedSession managed = sessions.remove(deviceCode);
        if (managed == null) {
            return false;
        }
        managed.ingestion().close();
        managed.session().markClosed();
        bufferManager.clear(deviceCode);
        return true;
    }

    /**
     * 【方法职责】
     * 关闭并移除本节点当前登记的全部视频会话。
     *
     * <p>【业务行为】
     * 复制当前设备编码集合后逐个调用 {@link #close(String)}，避免遍历时直接受并发修改影响。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 调用完成后会话表为空（并发新建的会话可能仍保留，此处不保证强一致）。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：逐个移除会话并标记关闭。
     * 外部交互：无。消息与任务：无。文件及资源：逐个中断读取线程、释放解码资源并清理帧缓冲。
     *
     * <p>【能力边界】
     * 只关闭会话，不负责运行实例、规则与调度线程的停止。
     */
    public void closeAll() {
        for (String deviceCode : new ArrayList<>(sessions.keySet())) {
            close(deviceCode);
        }
    }

    /**
     * 【方法职责】
     * 应用销毁时关闭全部视频会话，释放读取线程与解码资源。
     *
     * <p>【业务行为】
     * 在容器销毁阶段调用 {@link #closeAll()}。
     *
     * <p>【前置条件】
     * 由 Spring 容器在销毁阶段调用。
     *
     * <p>【后置条件】
     * 已登记的会话被逐个关闭并移除。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：清空会话表并标记会话关闭。
     * 外部交互：无。消息与任务：无。文件及资源：关闭读取线程并释放解码资源。
     *
     * <p>【能力边界】
     * 只负责应用停止时的会话收尾，不负责调度器与运行实例的清理。
     */
    @PreDestroy
    public void shutdown() {
        closeAll();
    }

    /**
     * 【类职责】
     * 设备会话槽位的不可变配对：把视频会话与其流读取者作为一个登记单元一起存取与替换。
     *
     * <p>能力边界：只承载配对引用，不含任何会话或读取者行为。</p>
     *
     * @param session   视频会话状态对象
     * @param ingestion 该会话对应的流读取者
     */
    private record ManagedSession(VideoSession session, StreamIngestion ingestion) {
    }

    /**
     * 【方法职责】
     * 把文本截断到指定长度，用于调用流水的失败原因字段。
     *
     * <p>【业务行为】
     * 值为 null 或长度不超过上限时原样返回，否则截取前 max 个字符。
     *
     * <p>【前置条件】
     * 调用方需传入非负的 max；value 可空。
     *
     * <p>【后置条件】
     * 不修改入参，返回长度不超过 max 的文本或 null。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只做字符截断，不做内容过滤与脱敏。
     *
     * @param value 待截断文本，可为 null
     * @param max   最大允许长度，应为非负数
     * @return 截断后的文本；value 为 null 时返回 null
     */
    private static String truncate(String value, int max) {
        if (value == null || value.length() <= max) {
            return value;
        }
        return value.substring(0, max);
    }

    /**
     * 【方法职责】
     * 把异常压缩为不超过 200 字符的简短原因文本，用于错误消息与日志。
     *
     * <p>【业务行为】
     * 异常消息为 null 时返回异常类简单名；消息超长时截取前 200 个字符。
     *
     * <p>【前置条件】
     * 调用方需传入非空异常对象。
     *
     * <p>【后置条件】
     * 不修改异常对象，返回非空文本。
     *
     * <p>【异常语义】
     * 不抛出异常；入参为 null 时抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只提取原因，不做异常分类与失败码映射。
     *
     * @param e 待摘要的异常，必填且非 null
     * @return 异常类名或截断后的消息文本，长度不超过 200
     */
    private static String brief(Throwable e) {
        String msg = e.getMessage();
        if (msg == null) {
            return e.getClass().getSimpleName();
        }
        return msg.length() > 200 ? msg.substring(0, 200) : msg;
    }
}
