package plus.fire.frame.modules.longconn.domain.runtime;

import plus.fire.frame.modules.longconn.domain.sampling.DeviceSamplingPlan;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 一个设备在本节点的长连接运行实例，聚合该设备的运行状态、采样计划、连接代次与重连计数。
 *
 * <p>实例只在「有规则登记」时存在；最后一条规则被移除/停止后，会话随之关闭并移除实例。
 * 连接代次每次会话建立/重连时递增，用于丢弃迟到的旧连接事件。</p>
 *
 * <p>本类只维护运行态字段与连接互斥标记，不负责实际建连、读流、取帧或调度；
 * 这些动作由会话与服务层完成，并调用本类的状态方法回写快照。</p>
 */
public class DeviceRuntime {

    private final String deviceCode;
    private final String runtimeId;
    private final DeviceSamplingPlan plan;
    private final LocalDateTime createdAt = LocalDateTime.now();

    private volatile RuntimeStatus status = RuntimeStatus.STARTING;
    private volatile LocalDateTime updatedAt = LocalDateTime.now();
    private final AtomicInteger connectionGeneration = new AtomicInteger(0);
    /** 同一设备的会话建立/重连互斥 */
    private final AtomicBoolean connecting = new AtomicBoolean(false);
    private volatile LocalDateTime lastConnectAttemptAt;
    private volatile int reconnectFailures;
    private volatile String lastError;
    private volatile LocalDateTime lastStopCheckAt;
    /** 实例已被关闭（规则引用归零或等待连接无可用会话）：关闭后不得再创建会话 */
    private volatile boolean closed;

    /**
     * 【方法职责】
     * 创建指定设备的运行实例，初始化空采样计划、STARTING 状态与创建时间。
     *
     * <p>【业务行为】
     * runtimeId 复用 deviceCode；采样计划按设备编码新建且不登记任何规则；
     * 状态初始为 STARTING，连接代次与重连失败计数初始为 0，关闭标记初始为 false。
     *
     * <p>【前置条件】
     * 调用方传入设备编码；本构造不校验非空。
     *
     * <p>【后置条件】
     * 实例可读；status=STARTING、closed=false、connectionGeneration=0、reconnectFailures=0，
     * createdAt 与 updatedAt 为创建时刻。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无持久化、外部交互或资源占用。
     *
     * <p>【能力边界】
     * 只创建内存对象，不建立视频会话，也不向采样计划登记规则。
     *
     * @param deviceCode 设备编码，必填但本构造不校验非空，后续作为会话与缓存键使用
     */
    public DeviceRuntime(String deviceCode) {
        this.deviceCode = deviceCode;
        this.runtimeId = deviceCode;
        this.plan = new DeviceSamplingPlan(deviceCode);
    }

    /**
     * 【方法职责】
     * 读取实例所属的设备编码。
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
     * @return 设备编码；若构造时传入 null 则返回 null。
     */
    public String getDeviceCode() {
        return deviceCode;
    }

    /**
     * 【方法职责】
     * 读取运行实例标识。
     *
     * <p>【业务行为】
     * 直接返回 construction 时赋值的 runtimeId（当前与设备编码相同）。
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
     * 只读字段，不生成或校验标识。
     *
     * @return 运行实例标识，与设备编码一致，非 null（构造传入 null 时除外）。
     */
    public String getRuntimeId() {
        return runtimeId;
    }

    /**
     * 【方法职责】
     * 读取该设备的采样计划。
     *
     * <p>【业务行为】
     * 返回构造时创建的可变 {@link DeviceSamplingPlan} 引用，不复制。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 实例状态不变；调用方对返回计划所做的规则增删会直接作用于本实例。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 无；但暴露内部可变对象，修改由调用方负责。
     *
     * <p>【能力边界】
     * 只提供访问入口，不校验规则状态，也不负责规则的注册与移除。
     *
     * @return 设备采样计划，非 null，构造时创建。
     */
    public DeviceSamplingPlan getPlan() {
        return plan;
    }

    /**
     * 【方法职责】
     * 读取设备实例当前的生命周期状态。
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
     * @return 当前生命周期状态，初始为 {@link RuntimeStatus#STARTING}，不为 null。
     */
    public RuntimeStatus getStatus() {
        return status;
    }

    /**
     * 【方法职责】
     * 将设备实例标记为运行中并刷新更新时间。
     *
     * <p>【业务行为】
     * 直接把状态置为 {@link RuntimeStatus#RUNNING} 并调用 touch() 刷新更新时间；
     * 不校验当前状态，也不检查实例是否已关闭。
     *
     * <p>【前置条件】
     * 调用方应确认规则已装载且可用会话已建立；本方法不做校验。
     *
     * <p>【后置条件】
     * status=RUNNING、updatedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：生命周期状态与更新时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不建立会话、不触发调度；状态迁移是否合法由调用方保证。
     */
    public void markRunning() {
        this.status = RuntimeStatus.RUNNING;
        touch();
    }

    /**
     * 【方法职责】
     * 将设备实例标记为等待连接并刷新更新时间。
     *
     * <p>【业务行为】
     * 直接把状态置为 {@link RuntimeStatus#WAITING_CONNECTION} 并调用 touch()；不校验当前状态。
     *
     * <p>【前置条件】
     * 无；调用方可在开始建连或发现无可用会话时调用。
     *
     * <p>【后置条件】
     * status=WAITING_CONNECTION、updatedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：生命周期状态与更新时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不发起连接、不安排重连。
     */
    public void markWaitingConnection() {
        this.status = RuntimeStatus.WAITING_CONNECTION;
        touch();
    }

    /**
     * 【方法职责】
     * 将设备实例标记为正在停止并刷新更新时间。
     *
     * <p>【业务行为】
     * 直接把状态置为 {@link RuntimeStatus#STOPPING} 并调用 touch()；不校验当前状态。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * status=STOPPING、updatedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：生命周期状态与更新时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不派发停止指令、不关闭会话。
     */
    public void markStopping() {
        this.status = RuntimeStatus.STOPPING;
        touch();
    }

    /**
     * 【方法职责】
     * 将设备实例标记为已停止并刷新更新时间。
     *
     * <p>【业务行为】
     * 直接把状态置为 {@link RuntimeStatus#STOPPED} 并调用 touch()；不校验当前状态。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * status=STOPPED、updatedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：生命周期状态与更新时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不关闭会话、不释放资源，也不移除实例。
     */
    public void markStopped() {
        this.status = RuntimeStatus.STOPPED;
        touch();
    }

    /**
     * 【方法职责】
     * 将设备实例标记为失败并刷新更新时间。
     *
     * <p>【业务行为】
     * 直接把状态置为 {@link RuntimeStatus#FAILED} 并调用 touch()；不校验当前状态。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * status=FAILED、updatedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：生命周期状态与更新时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写内存状态，不处理失败恢复或实例清理。
     */
    public void markFailed() {
        this.status = RuntimeStatus.FAILED;
        touch();
    }

    /**
     * 【方法职责】
     * 刷新实例的最近更新时间。
     *
     * <p>【业务行为】
     * 将 updatedAt 置为当前时间，不改变生命周期状态或其他字段。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * updatedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：更新时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只刷新时间戳，不做状态校验或流转。
     */
    public void touch() {
        this.updatedAt = LocalDateTime.now();
    }

    /**
     * 【方法职责】
     * 读取实例创建时间。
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
     * 只读字段，不负责时间比较或过期判断。
     *
     * @return 实例创建时间，非 null。
     */
    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    /**
     * 【方法职责】
     * 读取实例最近更新时间。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 updatedAt。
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
     * 只读快照，不负责时间比较或过期判断。
     *
     * @return 最近更新时间，非 null，初始为创建时刻。
     */
    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }

    /**
     * 【方法职责】
     * 判断实例是否已关闭。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 closed，初始为 false；由 {@link #markClosed()} 置为 true。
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
     * 只读标记，不检查会话或规则是否已清理。
     *
     * @return true 表示实例已关闭，不应再为它创建会话。
     */
    public boolean isClosed() {
        return closed;
    }

    /**
     * 【方法职责】
     * 将实例标记为已关闭并置为已停止。
     *
     * <p>【业务行为】
     * 先置 closed=true，再调用 {@link #markStopped()} 把状态设为 STOPPED 并刷新更新时间；
     * 不校验当前状态，重复调用结果一致，但会再次刷新更新时间。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * closed=true、status=STOPPED、updatedAt=当前时间；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：关闭标记与生命周期状态改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只改本对象状态；关闭会话、移除实例由调用方负责，本方法不执行。
     */
    public void markClosed() {
        this.closed = true;
        markStopped();
    }

    /**
     * 【方法职责】
     * 读取最近一次会话建立或重建的尝试时间。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 lastConnectAttemptAt，从未尝试过时为 null。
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
     * 只读快照，不负责退避时间计算。
     *
     * @return 最近一次建连尝试时间；未尝试过返回 null。
     */
    public LocalDateTime getLastConnectAttemptAt() {
        return lastConnectAttemptAt;
    }

    /**
     * 【方法职责】
     * 记录最近一次会话建立或重建的尝试时间。
     *
     * <p>【业务行为】
     * 将传入时间直接赋给 lastConnectAttemptAt，不校验时间先后或非空。
     *
     * <p>【前置条件】
     * 调用方在发起建连尝试前写入；本方法不校验。
     *
     * <p>【后置条件】
     * lastConnectAttemptAt 等于入参；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：建连尝试时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写字段，不触发建连，也不计算退避。
     *
     * @param lastConnectAttemptAt 最近一次建连尝试时间，可为 null（用于清空记录）
     */
    public void setLastConnectAttemptAt(LocalDateTime lastConnectAttemptAt) {
        this.lastConnectAttemptAt = lastConnectAttemptAt;
    }

    /**
     * 【方法职责】
     * 读取当前连续重连失败次数。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 reconnectFailures，初始为 0，会话成功后由调用方重置。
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
     * 只读快照，不负责失败上限判断或退避计算。
     *
     * @return 连续重连失败次数，非负。
     */
    public int getReconnectFailures() {
        return reconnectFailures;
    }

    /**
     * 【方法职责】
     * 设置当前连续重连失败次数。
     *
     * <p>【业务行为】
     * 将入参直接赋给 reconnectFailures，不校验非负或上限。
     *
     * <p>【前置条件】
     * 调用方按当前连接流程决定写入或重置；本方法不校验。
     *
     * <p>【后置条件】
     * reconnectFailures 等于入参；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：失败计数改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写字段，不触发重连、失败处理或日志记录。
     *
     * @param reconnectFailures 新的连续重连失败次数，允许为 0 或负数（本方法不校验）
     */
    public void setReconnectFailures(int reconnectFailures) {
        this.reconnectFailures = reconnectFailures;
    }

    /**
     * 【方法职责】
     * 将连续重连失败次数加一并返回新值。
     *
     * <p>【业务行为】
     * 对 volatile 字段执行前缀自增，返回自增后的值。
     *
     * <p>【前置条件】
     * 无；该读-改-写不是原子操作，调用方需自行串行化（如仅在连接流程内调用）。
     *
     * <p>【后置条件】
     * reconnectFailures 加一；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：失败计数增加；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只递增计数，不判断是否达到重连上限，也不记录失败错误。
     *
     * @return 自增后的连续重连失败次数。
     */
    public int incrementReconnectFailures() {
        return ++reconnectFailures;
    }

    /**
     * 【方法职责】
     * 读取最近一次连接错误的描述。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 lastError；未发生错误或已被清空时为 null。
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
     * @return 最近一次连接错误描述；无错误时为 null。
     */
    public String getLastError() {
        return lastError;
    }

    /**
     * 【方法职责】
     * 记录或清空最近一次连接错误描述。
     *
     * <p>【业务行为】
     * 将传入描述直接赋给 lastError，传入 null 表示清空。
     *
     * <p>【前置条件】
     * 无；本方法不校验内容长度或是否包含敏感信息。
     *
     * <p>【后置条件】
     * lastError 等于入参；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：错误描述改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写字段，不记录日志、不处理失败恢复。
     *
     * @param lastError 最近一次连接错误描述，可为 null 表示无错误
     */
    public void setLastError(String lastError) {
        this.lastError = lastError;
    }

    /**
     * 【方法职责】
     * 读取最近一次规则停止/清理检查的时间。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段 lastStopCheckAt；从未检查过时为 null。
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
     * 只读快照，不负责检查间隔计算或规则清理判定。
     *
     * @return 最近一次停止检查时间；未检查过返回 null。
     */
    public LocalDateTime getLastStopCheckAt() {
        return lastStopCheckAt;
    }

    /**
     * 【方法职责】
     * 记录最近一次规则停止/清理检查的时间。
     *
     * <p>【业务行为】
     * 将传入时间直接赋给 lastStopCheckAt，不校验时间先后或非空。
     *
     * <p>【前置条件】
     * 调用方在调度检查节流判定通过后写入；本方法不校验。
     *
     * <p>【后置条件】
     * lastStopCheckAt 等于入参；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：检查时间改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只写字段，不执行规则检查或清理。
     *
     * @param lastStopCheckAt 最近一次停止检查时间，可为 null（用于清空记录）
     */
    public void setLastStopCheckAt(LocalDateTime lastStopCheckAt) {
        this.lastStopCheckAt = lastStopCheckAt;
    }

    /**
     * 【方法职责】
     * 尝试占用该设备的连接/重连互斥权。
     *
     * <p>【业务行为】
     * 以 CAS 将 connecting 从 false 改为 true：成功返回 true，已被占用返回 false。
     * 连接互斥与取图执行分离，避免建立会话阻塞取图。
     *
     * <p>【前置条件】
     * 无。
     *
     * <p>【后置条件】
     * 成功时 connecting=true，调用方必须在连接流程结束后（含异常路径）调用
     * {@link #unlockConnect()} 释放；失败时不改变任何字段。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：可能改变连接互斥标志；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只负责占用标志，不建立会话，也不判断是否需要重连。
     *
     * @return true 表示成功取得连接权；false 表示该设备已有连接流程在进行。
     */
    public boolean tryLockConnect() {
        return connecting.compareAndSet(false, true);
    }

    /**
     * 【方法职责】
     * 释放该设备的连接/重连互斥权。
     *
     * <p>【业务行为】
     * 将 connecting 置为 false，不校验调用方是否持有该锁。
     *
     * <p>【前置条件】
     * 调用方应已通过 {@link #tryLockConnect()} 成功占用，并在连接流程结束后调用；
     * 本方法自身不校验持有关系。
     *
     * <p>【后置条件】
     * connecting=false；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：清除连接互斥标志；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只释放标志，不关闭会话或清理连接资源。
     */
    public void unlockConnect() {
        connecting.set(false);
    }

    /**
     * 【方法职责】
     * 递增并返回该设备的下一个连接代次。
     *
     * <p>【业务行为】
     * 对 AtomicInteger 执行前缀自增，返回新代次；新代次作为会话建立/重连的版本标识，
     * 供上层识别并丢弃迟到的旧连接事件。
     *
     * <p>【前置条件】
     * 调用方应在持连接锁期间调用；本方法自身不校验锁状态。
     *
     * <p>【后置条件】
     * connectionGeneration 加一并返回新值；其他字段不变。
     *
     * <p>【异常语义】
     * 无。
     *
     * <p>【副作用】
     * 状态变化：连接代次改变；无持久化或外部交互。
     *
     * <p>【能力边界】
     * 只生成序号，不建立会话，也不判断事件是否过期。
     *
     * @return 自增后的连接代次。
     */
    public int nextConnectionGeneration() {
        return connectionGeneration.incrementAndGet();
    }

    /**
     * 【方法职责】
     * 读取当前连接代次。
     *
     * <p>【业务行为】
     * 直接返回 AtomicInteger 的当前值，初始为 0。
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
     * 只读快照，不负责新旧事件比较。
     *
     * @return 当前连接代次，非负。
     */
    public int currentConnectionGeneration() {
        return connectionGeneration.get();
    }
}
