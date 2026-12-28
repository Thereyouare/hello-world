package plus.fire.frame.modules.longconn.domain.stream;

import java.time.LocalDateTime;

/**
 * 视频会话运行态：只表达会话的生命周期、读取线程状态与规则引用计数，不持有 FFmpeg 对象。
 *
 * <p>FFmpeg 抓帧器只由 {@code StreamIngestion} 的唯一读取线程持有，会话对象可以在任意线程读取状态；
 * 状态字段用 volatile 保证可见性，但复合状态转换的串行化由调用方（会话管理/读取线程）保证。</p>
 *
 * <p>引用计数按任务规则数计（一任务一规则）：规则到达时 {@link #addRuntimeRef()} 加一，
 * 规则停止/移除时 {@link #removeRuntimeRef()} 减一；归零即释放，不设空闲释放期。</p>
 */
public class VideoSession {

    private final String sessionId;
    private final String deviceCode;
    private final StreamInfo streamInfo;
    private final int connectionGeneration;
    private final LocalDateTime createdAt = LocalDateTime.now();

    private volatile ConnectionStatus status = ConnectionStatus.NEW;
    private volatile ReaderStatus readerStatus = ReaderStatus.NEW;
    private volatile LocalDateTime connectedAt;
    private volatile LocalDateTime lastReadAt;
    private volatile int retryCount;
    private volatile int runtimeRefCount;
    private volatile String lastError;

    /**
     * 【方法职责】
     * 创建一次视频会话的运行态对象，绑定会话标识、设备、流配置与连接代次。
     *
     * <p>【业务行为】
     * 直接保存四个入参，并把连接状态与读取状态初始化为 {@link ConnectionStatus#NEW} /
     * {@link ReaderStatus#NEW}；连接时间、最近读帧时间、重试计数、引用计数、最近错误均保持初始值
     * （后三者为 0，时间与错误为 null）。
     *
     * <p>【前置条件】
     * 调用方传入该会话的标识、设备编码、流配置与连接代次；本构造不做非空或范围校验。
     *
     * <p>【后置条件】
     * 会话对象可读；status=NEW、readerStatus=NEW、runtimeRefCount=0、retryCount=0，
     * createdAt 为创建时刻。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无持久化、外部交互或资源占用。
     *
     * <p>【能力边界】
     * 只创建内存对象，不建立 FFmpeg 连接、不启动读取线程，也不增加引用计数。
     *
     * @param sessionId 会话标识，本构造不校验非空，用于日志区分不同会话
     * @param deviceCode 会话所属设备编码，本构造不校验非空
     * @param streamInfo 会话使用的流地址与超时配置，可为 null（本构造不校验）
     * @param connectionGeneration 建立该会话时的设备连接代次，用于上层丢弃迟到事件
     */
    public VideoSession(String sessionId, String deviceCode, StreamInfo streamInfo, int connectionGeneration) {
        this.sessionId = sessionId;
        this.deviceCode = deviceCode;
        this.streamInfo = streamInfo;
        this.connectionGeneration = connectionGeneration;
    }

    /**
     * 【方法职责】
     * 将会话连接状态标记为正在连接。
     *
     * <p>【业务行为】
     * 直接把 status 置为 {@link ConnectionStatus#CONNECTING}，不校验当前状态，也不修改其他字段。
     *
     * <p>【前置条件】
     * 调用方在发起建连前调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * status=CONNECTING；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：连接状态改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不发起网络连接、不记录时间戳。
     */
    public void markConnecting() {
        status = ConnectionStatus.CONNECTING;
    }

    /**
     * 【方法职责】
     * 将会话连接状态标记为已连接并记录连接时间。
     *
     * <p>【业务行为】
     * 把 status 置为 {@link ConnectionStatus#CONNECTED}，并把 connectedAt 刷新为当前时间；
     * 不校验当前状态，不清除 lastError。
     *
     * <p>【前置条件】
     * 调用方在连接成功后调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * status=CONNECTED、connectedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：连接状态与连接时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不代表读取线程已就绪；可用连接需结合 {@link #isConnected()} 判断。
     */
    public void markConnected() {
        status = ConnectionStatus.CONNECTED;
        connectedAt = LocalDateTime.now();
    }

    /**
     * 【方法职责】
     * 将会话标记为连接断开并进入重连阶段，同时记录错误描述。
     *
     * <p>【业务行为】
     * 把 status 置为 {@link ConnectionStatus#RECONNECTING}，并把 lastError 设为入参错误描述；
     * 不校验当前状态，不重置 retryCount 或读取状态。
     *
     * <p>【前置条件】
     * 调用方在读取线程检测到流断开/读流失败时调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * status=RECONNECTING、lastError=入参；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：连接状态与最近错误改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不关闭 FFmpeg 抓帧器、不触发重连调度。
     *
     * @param error 断开原因描述，可为 null（本方法不校验），用于上层诊断与日志
     */
    public void markDisconnected(String error) {
        status = ConnectionStatus.RECONNECTING;
        lastError = error;
    }

    /**
     * 【方法职责】
     * 将会话标记为已关闭。
     *
     * <p>【业务行为】
     * 直接把 status 置为 {@link ConnectionStatus#CLOSED}，不校验当前状态，也不修改读取状态或错误字段。
     *
     * <p>【前置条件】
     * 调用方在关闭会话或引用计数归零时调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * status=CLOSED；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：连接状态改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不释放 FFmpeg 资源、不停止读取线程，也不移除会话引用。
     */
    public void markClosed() {
        status = ConnectionStatus.CLOSED;
    }

    /**
     * 【方法职责】
     * 将会话标记为失败并记录错误描述。
     *
     * <p>【业务行为】
     * 把 status 置为 {@link ConnectionStatus#FAILED}，并把 lastError 设为入参错误描述；
     * 不校验当前状态，不修改读取状态或重试计数。
     *
     * <p>【前置条件】
     * 调用方在会话无法恢复时调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * status=FAILED、lastError=入参；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：连接状态与最近错误改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不关闭会话或触发上层失败通知。
     *
     * @param error 失败原因描述，可为 null（本方法不校验），用于上层诊断与日志
     */
    public void markFailed(String error) {
        status = ConnectionStatus.FAILED;
        lastError = error;
    }

    /**
     * 【方法职责】
     * 将会话的读取状态标记为正在读流。
     *
     * <p>【业务行为】
     * 直接把 readerStatus 置为 {@link ReaderStatus#READING}，不校验当前状态，也不修改其他字段。
     *
     * <p>【前置条件】
     * 调用方在读取线程开始循环读帧前调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * readerStatus=READING；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：读取状态改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不启动读取线程，也不改变连接状态。
     */
    public void markReaderReading() {
        readerStatus = ReaderStatus.READING;
    }

    /**
     * 【方法职责】
     * 将会话的读取状态标记为已停止。
     *
     * <p>【业务行为】
     * 直接把 readerStatus 置为 {@link ReaderStatus#STOPPED}，不校验当前状态，也不修改其他字段。
     *
     * <p>【前置条件】
     * 调用方在读取线程正常退出后调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * readerStatus=STOPPED；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：读取状态改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不关闭连接或清理读取线程资源。
     */
    public void markReaderStopped() {
        readerStatus = ReaderStatus.STOPPED;
    }

    /**
     * 【方法职责】
     * 将会话的读取状态标记为失败并记录错误描述。
     *
     * <p>【业务行为】
     * 把 readerStatus 置为 {@link ReaderStatus#FAILED}，并把 lastError 设为入参错误描述；
     * 不校验当前状态，不修改连接状态或重试计数。
     *
     * <p>【前置条件】
     * 调用方在读取线程发生不可恢复错误时调用；本方法不做状态合法性校验。
     *
     * <p>【后置条件】
     * readerStatus=FAILED、lastError=入参；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：读取状态与最近错误改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不终止读取线程、不关闭连接。
     *
     * @param error 读取失败原因描述，可为 null（本方法不校验），用于上层诊断与日志
     */
    public void markReaderFailed(String error) {
        readerStatus = ReaderStatus.FAILED;
        lastError = error;
    }

    /**
     * 【方法职责】
     * 刷新最近一次成功读帧的时间。
     *
     * <p>【业务行为】
     * 把 lastReadAt 置为当前时间，不改变任何状态字段。
     *
     * <p>【前置条件】
     * 调用方在成功读到一帧后调用；本方法不做条件校验。
     *
     * <p>【后置条件】
     * lastReadAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：最近读帧时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只刷新时间戳，不负责读流超时判断或断流检测。
     */
    public void touchRead() {
        lastReadAt = LocalDateTime.now();
    }

    /**
     * 【方法职责】
     * 将本会话的重试次数加一。
     *
     * <p>【业务行为】
     * 对 volatile 字段执行普通自增；不校验当前状态或上限。
     *
     * <p>【前置条件】
     * 调用方应在发起重连时调用；读-改-写非原子，调用方需自行串行化。
     *
     * <p>【后置条件】
     * retryCount 加一；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：重试计数增加；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只递增计数，不判断重试上限，也不触发重连。
     */
    public void incrementRetry() {
        retryCount++;
    }

    /**
     * 【方法职责】
     * 增加一条任务规则对该会话的引用，并返回新的引用计数。
     *
     * <p>【业务行为】
     * 对 volatile 字段执行前缀自增并返回新值，用于规则到达时登记会话占用。
     *
     * <p>【前置条件】
     * 调用方在规则绑定到本会话时调用；读-改-写非原子，调用方需自行串行化。
     *
     * <p>【后置条件】
     * runtimeRefCount 加一并返回；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：引用计数增加；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只维护计数，不创建会话、不启动读取线程，也不判断会话是否已关闭。
     *
     * @return 自增后的引用计数，至少为 1。
     */
    public int addRuntimeRef() {
        return ++runtimeRefCount;
    }

    /**
     * 【方法职责】
     * 减少一条任务规则对该会话的引用，并返回剩余引用数。
     *
     * <p>【业务行为】
     * 若 runtimeRefCount 大于 0 则执行前缀自减并返回新值；否则返回 0，计数保持为 0，
     * 避免重复释放导致计数为负。
     *
     * <p>【前置条件】
     * 调用方在规则停止/移除时调用；读-改-写非原子，调用方需自行串行化。
     *
     * <p>【后置条件】
     * runtimeRefCount 变为 max(原值-1, 0)；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：可能减少引用计数；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只维护计数，不关闭会话、不释放连接；归零后的释放动作由调用方执行。
     *
     * @return 递减后的剩余引用计数；原计数为 0 时返回 0。
     */
    public int removeRuntimeRef() {
        // 归零后不再自减，避免同一规则被重复移除时把引用计数减成负数
        return runtimeRefCount > 0 ? --runtimeRefCount : 0;
    }

    /**
     * 【方法职责】
     * 判断会话是否处于可用的已连接状态。
     *
     * <p>【业务行为】
     * 仅当 status 为 {@link ConnectionStatus#CONNECTED} 且 readerStatus 为
     * {@link ReaderStatus#READING} 时返回 true，否则返回 false。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只做内存状态判断，不探测实际流是否仍存活，也不触发重连。
     *
     * @return true 表示连接已建立且读取线程在读流；否则为 false。
     */
    public boolean isConnected() {
        return status == ConnectionStatus.CONNECTED && readerStatus == ReaderStatus.READING;
    }

    /**
     * 【方法职责】
     * 读取会话标识。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的 sessionId。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不校验或生成标识。
     *
     * @return 会话标识；构造传入 null 时返回 null。
     */
    public String getSessionId() {
        return sessionId;
    }

    /**
     * 【方法职责】
     * 读取会话所属设备编码。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的 deviceCode。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不做校验或转换。
     *
     * @return 设备编码；构造传入 null 时返回 null。
     */
    public String getDeviceCode() {
        return deviceCode;
    }

    /**
     * 【方法职责】
     * 读取会话使用的流配置。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的 streamInfo 引用，不复制。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不校验流地址是否可用。
     *
     * @return 流配置；构造传入 null 时返回 null。
     */
    public StreamInfo getStreamInfo() {
        return streamInfo;
    }

    /**
     * 【方法职责】
     * 读取建立该会话时的设备连接代次。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的 connectionGeneration。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不负责新旧代次比较。
     *
     * @return 连接代次，由创建会话时的设备运行态提供。
     */
    public int getConnectionGeneration() {
        return connectionGeneration;
    }

    /**
     * 【方法职责】
     * 读取会话当前连接状态。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 status，不做状态推导。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读快照，不负责状态流转。
     *
     * @return 当前连接状态，初始为 {@link ConnectionStatus#NEW}，不为 null。
     */
    public ConnectionStatus getStatus() {
        return status;
    }

    /**
     * 【方法职责】
     * 读取读取线程当前状态。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 readerStatus，不做状态推导。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读快照，不负责读取线程控制。
     *
     * @return 当前读取状态，初始为 {@link ReaderStatus#NEW}，不为 null。
     */
    public ReaderStatus getReaderStatus() {
        return readerStatus;
    }

    /**
     * 【方法职责】
     * 读取会话对象的创建时间。
     *
     * <p>【业务行为】
     * 直接返回构造时记录的 createdAt。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不负责时间比较。
     *
     * @return 创建时间，非 null。
     */
    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    /**
     * 【方法职责】
     * 读取最近一次连接成功的时间。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 connectedAt；尚未连接成功时为 null。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读快照，不负责连接时间计算。
     *
     * @return 最近一次连接成功时间；未连接过返回 null。
     */
    public LocalDateTime getConnectedAt() {
        return connectedAt;
    }

    /**
     * 【方法职责】
     * 读取最近一次成功读帧的时间。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 lastReadAt；从未成功读帧时为 null。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读快照，不负责读流超时判断。
     *
     * @return 最近一次读帧时间；未读过返回 null。
     */
    public LocalDateTime getLastReadAt() {
        return lastReadAt;
    }

    /**
     * 【方法职责】
     * 读取本会话的累计重试次数。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 retryCount。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读快照，不负责重试上限判断。
     *
     * @return 累计重试次数，初始为 0。
     */
    public int getRetryCount() {
        return retryCount;
    }

    /**
     * 【方法职责】
     * 读取当前任务规则引用计数。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 runtimeRefCount。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读快照，不负责引用增减或会话释放。
     *
     * @return 当前引用计数，初始为 0，不会为负。
     */
    public int getRuntimeRefCount() {
        return runtimeRefCount;
    }

    /**
     * 【方法职责】
     * 读取最近一次会话错误描述。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 lastError；无错误时为 null。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无。
     *
     * <p>【能力边界】
     * 只读字段，不负责错误分类或日志脱敏。
     *
     * @return 最近一次连接或读取错误描述；无错误时为 null。
     */
    public String getLastError() {
        return lastError;
    }
}
