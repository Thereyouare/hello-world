package plus.fire.frame.modules.longconn.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.ai.service.AiInvokeService;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.runtime.RuntimeStatus;
import plus.fire.frame.modules.longconn.domain.sampling.ExecutionWindow;
import plus.fire.frame.modules.longconn.domain.sampling.SamplingRule;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 【类职责】
 * 长连接运行实例管理器：任务到达时建实例、按任务增删规则、维护连接建立与失败收口，并响应控制面点对点关闭会话。
 *
 * <p>到达语义：消费线程投递信封后立即返回，由到达线程池完成加载任务行、标记执行中、校验配置与建规则，不等待抽帧。
 * 连接建立失败按退避重试，达到上限只收口本次尝试所依据的那条任务，设备其他任务继续重试。</p>
 *
 * <p>能力边界：不执行抽帧调度（由 {@link DeviceSamplingScheduler} 驱动）、不直接操作 FFmpeg 抓帧器
 * （由视频会话管理器与流读取者负责），也不负责写算法结果。</p>
 */
@Slf4j
@Component
public class RuntimeManager {

    private final FrameProperties properties;
    private final TaskStateService taskState;
    private final AiInvokeService aiInvokeService;
    private final NodeIdentityHolder identity;
    private final LongConnectionFailureNotifier failureNotifier;
    private final RuntimeRegistry registry;
    private final VideoSessionManager sessionManager;

    private final AtomicBoolean started = new AtomicBoolean(false);
    private volatile boolean stopping;
    private ThreadPoolExecutor arrivalPool;

    /**
     * 【方法职责】
     * 注入长连接运行管理所需的配置、任务状态、算法、节点与运行实例依赖。
     *
     * <p>【业务行为】
     * 仅保存依赖引用，构造阶段不创建线程池、不注册设备实例。
     *
     * <p>【前置条件】
     * 调用方必须提供非空依赖实例；本方法不校验。
     *
     * <p>【后置条件】
     * 对象尚未启动，到达线程池为 null，直到 {@link #start()} 被调用。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只完成依赖装配，不拥有调度与连接生命周期。
     *
     * @param properties       帧服务配置，必填且非 null；提供长连接线程池与重连/退避参数
     * @param taskState        任务状态服务，必填且非 null；用于加载任务与回写任务状态
     * @param aiInvokeService  算法调用服务，必填且非 null；用于解析任务算法清单
     * @param identity         节点身份持有者，必填且非 null；提供节点名用于状态回写
     * @param failureNotifier  长连接失败通知器，必填且非 null；用于失败收口后通知控制面
     * @param registry         运行实例索引，必填且非 null
     * @param sessionManager   视频会话管理器，必填且非 null
     */
    public RuntimeManager(FrameProperties properties,
                          TaskStateService taskState,
                          AiInvokeService aiInvokeService,
                          NodeIdentityHolder identity,
                          LongConnectionFailureNotifier failureNotifier,
                          RuntimeRegistry registry,
                          VideoSessionManager sessionManager) {
        this.properties = properties;
        this.taskState = taskState;
        this.aiInvokeService = aiInvokeService;
        this.identity = identity;
        this.failureNotifier = failureNotifier;
        this.registry = registry;
        this.sessionManager = sessionManager;
    }

    /**
     * 【方法职责】
     * 启动长连接到达处理线程池，使任务到达可被异步处理。
     *
     * <p>【业务行为】
     * 通过原子标记保证只启动一次；按配置的池大小与队列容量创建固定大小、有界队列且队列满时拒绝的线程池，
     * 线程为带编号的守护线程。
     *
     * <p>【前置条件】
     * 由 Spring 容器在应用启动阶段调用；重复调用会被忽略。
     *
     * <p>【后置条件】
     * 首次调用后到达线程池可用，后续调用不改变已创建的线程池。
     *
     * <p>【异常语义】
     * 不抛出异常；线程池创建失败时其运行时异常向上传播。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：置启动标记并创建到达线程池。
     * 外部交互：无。消息与任务：无。文件及资源：占用线程池资源（守护线程）。
     *
     * <p>【能力边界】
     * 只负责创建到达线程池，不创建调度线程，也不主动建立连接。
     */
    @PostConstruct
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        FrameProperties.LongConnection cfg = properties.getLongConnection();
        int poolSize = cfg.getPoolSize();
        int queueCapacity = cfg.getQueueCapacity();
        arrivalPool = new ThreadPoolExecutor(poolSize, poolSize, 60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(queueCapacity), namedThreadFactory("longconn-arrival"),
                new ThreadPoolExecutor.AbortPolicy());
        log.info("长连接运行管理启动 poolSize={} queueCapacity={}", poolSize, queueCapacity);
    }

    /**
     * 【方法职责】
     * 应用停止时收口全部长连接运行实例、清空运行实例索引并关闭到达线程池。
     *
     * <p>【业务行为】
     * 置停止标记；遍历当前全部实例，标记计划停止并关闭实例；清空索引；对到达线程池立即关闭并最多等待 5 秒收尾。
     *
     * <p>【前置条件】
     * 由 Spring 容器在销毁阶段调用；到达线程池可能尚未创建。
     *
     * <p>【后置条件】
     * 停止标记生效，索引为空，已提交但未执行的到达任务被丢弃；各实例标记为停止与关闭。
     * 不负责关闭视频会话（由会话管理器的销毁回调负责）。
     *
     * <p>【异常语义】
     * 等待线程池收尾被中断时恢复当前线程中断标记，不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：设置停止标记、标记实例停止并关闭、清空索引。
     * 外部交互：无。消息与任务：无。文件及资源：停止到达线程池线程，最多阻塞调用线程 5 秒。
     *
     * <p>【能力边界】
     * 只收口到达线程池与运行实例登记，不负责关闭视频会话读取者与调度线程。
     */
    @PreDestroy
    public void shutdown() {
        stopping = true;
        for (DeviceRuntime runtime : registry.all()) {
            runtime.getPlan().markStopped();
            runtime.markClosed();
        }
        registry.clear();
        if (arrivalPool != null) {
            arrivalPool.shutdownNow();
            try {
                arrivalPool.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("长连接运行管理停止");
    }

    /**
     * 【方法职责】
     * 创建带统一前缀与递增编号的守护线程工厂，供长连接线程池命名线程。
     *
     * <p>【业务行为】
     * 每次调用创建独立编号序列，线程名为“前缀-序号”，并设置为守护线程。
     *
     * <p>【前置条件】
     * 调用方需提供非空前缀文本。
     *
     * <p>【后置条件】
     * 返回的工厂可被线程池复用，编号在线程池存续期间单调递增。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无（线程由工厂被调用时创建）。
     *
     * <p>【能力边界】
     * 只负责线程创建与命名，不管理线程生命周期。
     *
     * @param prefix 线程名前缀，必填且非 null
     * @return 守护线程工厂，非 null
     */
    private static ThreadFactory namedThreadFactory(String prefix) {
        AtomicInteger seq = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }

    /**
     * 【方法职责】
     * 长连接任务到达入口：把任务信封投递到到达线程池后立即返回，消费线程不等待抽帧。
     *
     * <p>【业务行为】
     * 已处于停止状态时记日志并丢弃；否则提交到到达线程池。线程池拒绝任务时（队列已满）记错误日志，
     * 并按任务号加载任务行后走失败收口，避免任务久悬。
     *
     * <p>【前置条件】
     * 调用方需在 {@link #start()} 之后调用，并提供非空信封；本方法自行处理停止标记与线程池拒绝。
     *
     * <p>【后置条件】
     * 投递成功时任务异步进入加载、校验与规则登记流程；停止或拒绝时不建立规则，拒绝路径会尝试失败收口。
     *
     * <p>【异常语义】
     * 提交与拒绝处理中的运行时异常在方法内捕获并记录，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：拒绝路径可能加载任务行并回写任务失败状态与失败原因。
     * 状态变化：任务异步处理中会修改运行实例与规则登记。外部交互：拒绝路径可能通知控制面失败。
     * 消息与任务：投递一个到达处理任务到线程池。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只负责投递与拒绝兜底，不负责消息领取、位点提交与任务状态前置校验。
     *
     * @param envelope 任务到达信封，必填且非 null；其中任务号用于后续加载任务行
     */
    public void submitArrival(TaskEnvelope envelope) {
        if (stopping) {
            log.warn("长连接调度已停止，忽略到达任务 taskNo={}", envelope.getTaskNo());
            return;
        }
        try {
            arrivalPool.execute(() -> {
                try {
                    handleArrival(envelope);
                } catch (Exception e) {
                    log.error("长连接任务到达处理异常 taskNo={}", envelope.getTaskNo(), e);
                }
            });
        } catch (RuntimeException e) {
            log.error("长连接到达线程池拒绝 taskNo={} reason={}", envelope.getTaskNo(), e.getMessage());
            failOnArrivalRejected(envelope);
        }
    }

    /**
     * 【方法职责】
     * 到达任务被线程池拒绝后的兜底处理：加载任务行并写入失败收口，避免任务停留在执行中。
     *
     * <p>【业务行为】
     * 按任务号加载任务行；加载失败或任务不存在时只记日志并直接返回；加载成功则按处理异常码与
     * “长连接到达线程池已满”写失败收口。
     *
     * <p>【前置条件】
     * 仅在到达线程池拒绝任务时调用；调用方保证信封非空。
     *
     * <p>【后置条件】
     * 任务存在时尝试将其标记为失败并发送失败通知（通知失败不影响其他路径）；
     * 任务不存在或加载失败时不修改任何数据。
     *
     * <p>【异常语义】
     * 任务加载异常在方法内捕获并告警，不向外抛出；失败收口内部异常由收口方法自行处理。
     *
     * <p>【副作用】
     * 数据持久化：可能将任务置为失败并写失败原因。状态变化：无本方法直接持有的内存状态变化。
     * 外部交互：可能通知控制面任务失败。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只做线程池拒绝场景的失败收口，不重新入队，也不重试到达处理。
     *
     * @param envelope 被拒绝的任务信封，必填且非 null；其任务号用于加载任务行
     */
    private void failOnArrivalRejected(TaskEnvelope envelope) {
        FrameTask task = null;
        try {
            task = taskState.loadByTaskNo(envelope.getTaskNo());
        } catch (RuntimeException e) {
            log.warn("长连接到达拒绝后加载任务失败 taskNo={}：{}", envelope.getTaskNo(), e.getMessage());
        }
        if (task == null) {
            return;
        }
        failLongTask(task, FrameConstants.FAIL_PROCESS_ERROR, "长连接到达线程池已满");
    }

    /**
     * 【方法职责】
     * 处理一条到达的长连接任务：加载任务、校验终态与执行状态、校验关键参数并登记为设备采样规则。
     *
     * <p>【业务行为】
     * 按任务号加载任务行，不存在则忽略；任务已是终态则忽略；尝试把任务标记为执行中，被其他节点抢先则忽略。
     * 依次校验抽帧间隔、重建间隔、连接与读取超时均为正数，并解析生效时段（time_start，空/空白视为全天，
     * 解析失败按配置校验失败收口），不合法则失败收口并返回。
     * 解析算法清单后构造采样规则，在同一设备的实例创建或规则登记中用原子计算完成：
     * 实例不存在或已关闭时新建实例并登记规则，否则向既有计划追加规则；被替换的旧规则置为停用，
     * 失败的既有实例重新置为等待连接；同一设备策略图片参数不一致时登记失败，任务收口为失败。
     *
     * <p>【前置条件】
     * 由到达线程池调用；信封需带有任务号，任务行已由控制面写入且参数完整。
     *
     * <p>【后置条件】
     * 校验通过后设备运行实例存在并持有生效规则，旧规则停用；校验失败时任务被标记失败，
     * 不登记规则；已终态或已被其他节点处理的任务不被修改。
     *
     * <p>【异常语义】
     * 任务加载、状态回写与算法解析中的运行时异常不在此捕获，向上传播给到达线程池并记录错误；
     * 配置校验失败通过失败收口返回，不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：把任务置为执行中；校验失败时写任务失败状态与失败原因。
     * 状态变化：登记或替换设备运行实例与采样规则，可能将已失败实例重置为等待连接。
     * 外部交互：状态回写阶段可能写数据库；失败收口会通知控制面。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只做到规则登记，不建立视频连接（由调度器转交协调器在工作池中触发），也不执行抽帧。
     *
     * @param envelope 任务到达信封，必填且非 null；其任务号用于加载任务行，并随规则保存供算法调用使用
     */
    private void handleArrival(TaskEnvelope envelope) {
        String taskNo = envelope.getTaskNo();
        FrameTask task = taskState.loadByTaskNo(taskNo);
        if (task == null) {
            log.warn("长连接任务行不存在，忽略：taskNo={}", taskNo);
            return;
        }
        // 重复投递的任务行已是终态时，不抢也不建规则
        if (taskState.isTaskTerminal(taskNo)) {
            log.info("长连接任务已是终态，忽略：taskNo={}", taskNo);
            return;
        }
        if (!taskState.markRunning(taskNo, identity.nodeName())) {
            log.info("长连接任务已被其他节点处理，忽略：taskNo={}", taskNo);
            return;
        }
        Integer interval = task.getSamplingIntervalSeconds();
        Integer rebuild = task.getRebuildIntervalSeconds();
        if (interval == null || interval <= 0) {
            failLongTask(task, FrameConstants.FAIL_PROCESS_ERROR, "配置校验失败：抽帧间隔缺失或非法");
            return;
        }
        if (rebuild == null || rebuild <= 0) {
            failLongTask(task, FrameConstants.FAIL_PROCESS_ERROR, "配置校验失败：重建间隔缺失或非法");
            return;
        }
        if (task.getConnectTimeoutSeconds() == null || task.getConnectTimeoutSeconds() <= 0
                || task.getReadTimeoutSeconds() == null || task.getReadTimeoutSeconds() <= 0) {
            failLongTask(task, FrameConstants.FAIL_PROCESS_ERROR, "配置校验失败：连接/读取超时缺失或非法");
            return;
        }
        // 生效时段在登记前解析：非法配置的任务不进规则，直接失败收口（空/空白 = 全天）
        ExecutionWindow executionWindow;
        try {
            executionWindow = ExecutionWindow.parse(task.getTimeStart());
        } catch (IllegalArgumentException e) {
            failLongTask(task, FrameConstants.FAIL_PROCESS_ERROR, "配置校验失败：" + e.getMessage());
            return;
        }
        List<AlgorithmSpec> algorithms = aiInvokeService.parseAlgorithms(task.getAlgoJson());
        SamplingRule rule = new SamplingRule(task, envelope, algorithms, interval, rebuild, executionWindow);
        String deviceCode = task.getDeviceCode();
        try {
            // 同一设备的实例创建/规则登记放进 compute，避免并发到达时丢规则（任务增量加规则）
            registry.asMap().compute(deviceCode, (key, existing) -> {
                if (existing == null || existing.isClosed()) {
                    DeviceRuntime created = new DeviceRuntime(key);
                    SamplingRule replaced = created.getPlan().putRule(rule);
                    if (replaced != null) {
                        replaced.deactivate();
                    }
                    created.markWaitingConnection();
                    return created;
                }
                SamplingRule replaced = existing.getPlan().putRule(rule);
                if (replaced != null) {
                    replaced.deactivate();
                }
                if (existing.getStatus() == RuntimeStatus.FAILED) {
                    existing.markWaitingConnection();
                }
                return existing;
            });
        } catch (IllegalArgumentException e) {
            // 设备图片参数不一致等计划级校验失败：registry 未变化，任务失败收口
            failLongTask(task, FrameConstants.FAIL_PROCESS_ERROR, "配置校验失败：" + e.getMessage());
            return;
        }
        log.info("长连接任务到达 deviceCode={} taskNo={} intervalSeconds={} rebuildIntervalSeconds={} algorithms={}",
                deviceCode, taskNo, interval, rebuild, algorithms.size());
    }

    /**
     * 【方法职责】
     * 从设备采样计划中移除一条规则并标记移除；计划清空时释放整个运行实例。
     *
     * <p>【业务行为】
     * 按规则标识从计划中摘除规则，未找到时直接返回；找到则标记规则移除并记日志，
     * 若计划已无任何规则则调用 {@link #retire(DeviceRuntime)} 收口实例与会话。
     *
     * <p>【前置条件】
     * 调用方需传入非空运行实例与规则标识；本方法不校验参数空值。
     *
     * <p>【后置条件】
     * 规则从计划移除且状态为移除；计划为空时实例关闭、登记移除、会话关闭。
     *
     * <p>【异常语义】
     * 不抛出业务异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：摘除规则并改变其状态，可能移除运行实例。
     * 外部交互：无。消息与任务：无。文件及资源：计划空时关闭视频会话并释放读取线程与缓冲。
     *
     * <p>【能力边界】
     * 只负责规则移除与实例收口，不负责回写任务结果，也不关闭会话以外的外部资源。
     *
     * @param runtime 设备运行实例，必填且非 null
     * @param ruleId  规则标识（任务号），必填且非 null
     * @param reason  移除原因，用于日志记录，可为 null
     */
    public void removeRule(DeviceRuntime runtime, String ruleId, String reason) {
        SamplingRule removed = runtime.getPlan().removeRule(ruleId);
        if (removed == null) {
            return;
        }
        removed.remove();
        log.info("长连接任务规则移除 deviceCode={} taskNo={} reason={}",
                runtime.getDeviceCode(), ruleId, reason);
        if (runtime.getPlan().isEmpty()) {
            retire(runtime);
        }
    }

    /**
     * 【方法职责】
     * 让设备运行实例退出：标记计划停止、关闭实例、从索引移除并关闭其视频会话。
     *
     * <p>【业务行为】
     * 标记计划停止与实例关闭，按条件从运行实例索引移除该实例（避免误删新实例），再关闭该设备会话并记日志。
     *
     * <p>【前置条件】
     * 调用方需传入非空实例；可由规则清空、停止检测或控制面关闭会话触发。
     *
     * <p>【后置条件】
     * 实例已关闭，索引不再包含该实例（若仍为当前实例），视频会话关闭且设备缓冲清理；重复调用保持已关闭状态。
     *
     * <p>【异常语义】
     * 不抛出业务异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：标记实例计划停止并关闭，移除实例登记。
     * 外部交互：无。消息与任务：无。文件及资源：关闭视频会话读取线程并清理帧缓冲。
     *
     * <p>【能力边界】
     * 只负责实例与会话收口，不负责任务状态回写与失败通知。
     *
     * @param runtime 待退出的设备运行实例，必填且非 null
     */
    public void retire(DeviceRuntime runtime) {
        runtime.getPlan().markStopped();
        runtime.markClosed();
        registry.remove(runtime.getDeviceCode(), runtime);
        sessionManager.close(runtime.getDeviceCode());
        log.info("设备长连接运行实例移除 deviceCode={}", runtime.getDeviceCode());
    }

    /**
     * 【方法职责】
     * 停止检测：检查设备计划中每条规则对应的任务是否已终态，逐条移除已结束任务的规则。
     *
     * <p>【业务行为】
     * 实例已关闭或计划为空时直接返回；复制规则集合后逐条查询任务终态，
     * 已终态则移除规则；单条查询异常记告警并继续处理其他规则；最后若计划为空则收口实例。
     *
     * <p>【前置条件】
     * 调用方需传入非空实例；由调度器以维护任务形式触发执行。
     *
     * <p>【后置条件】
     * 终态任务对应规则被移除，可能进一步关闭实例与会话；查询失败的任务保持原状等待下次检测。
     *
     * <p>【异常语义】
     * 单个任务的终态查询异常在循环内捕获并告警，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：无（只读取任务状态）。状态变化：移除终态任务规则，可能关闭实例。
     * 外部交互：查询任务状态时读取数据库。消息与任务：无。
     * 文件及资源：规则清空时关闭会话与读取线程、清理缓冲。
     *
     * <p>【能力边界】
     * 只做终态任务的规则清理，不负责任务失败收口与重连。
     *
     * @param runtime 设备运行实例，必填且非 null
     */
    public void removeTerminalRules(DeviceRuntime runtime) {
        if (runtime.isClosed() || runtime.getPlan().isEmpty()) {
            return;
        }
        for (SamplingRule rule : new ArrayList<>(runtime.getPlan().getRules().values())) {
            try {
                if (taskState.isTaskTerminal(rule.getTaskNo())) {
                    removeRule(runtime, rule.getRuleId(), "控制面已结束任务");
                }
            } catch (RuntimeException e) {
                log.warn("长连接停止检测失败 taskNo={}：{}", rule.getTaskNo(), e.getMessage());
            }
        }
        if (runtime.getPlan().isEmpty()) {
            retire(runtime);
        }
    }

    /**
     * 【方法职责】
     * 判断设备是否到了下一次连接或重连尝试时间，供调度线程做非阻塞的时机判断。
     *
     * <p>【业务行为】
     * 实例已关闭、无生效规则或当前已连接时返回 false；否则计算等待间隔为
     * 计划最小重建间隔与重连退避中的较大值，若从未尝试连接或距上次尝试已不少于等待间隔则返回 true。
     *
     * <p>【前置条件】
     * 调用方需传入非空实例与当前时间；本方法不执行连接。
     *
     * <p>【后置条件】
     * 不修改实例状态与时间戳。
     *
     * <p>【异常语义】
     * 不抛出异常；入参为 null 会抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只负责时间判断，不负责加连接锁与真正建立连接（由 {@link #ensureSession} 在工作线程执行）。
     *
     * @param runtime 设备运行实例，必填且非 null
     * @param now     当前时间，必填且非 null；与上次连接尝试时间比较
     * @return 允许发起连接尝试时为 true，否则为 false
     */
    public boolean shouldAttemptConnect(DeviceRuntime runtime, LocalDateTime now) {
        if (runtime.isClosed() || !runtime.getPlan().hasActiveRules()) {
            return false;
        }
        if (sessionManager.isConnected(runtime.getDeviceCode())) {
            return false;
        }
        long rebuildMs = runtime.getPlan().minRebuildIntervalSeconds() * 1000L;
        long waitMs = Math.max(rebuildMs, backoffMs(runtime));
        LocalDateTime last = runtime.getLastConnectAttemptAt();
        return last == null || Duration.between(last, now).toMillis() >= waitMs;
    }

    /**
     * 【方法职责】
     * 在工作线程中为设备建立或重建视频会话，并维护连接成功/失败状态与重连计数。
     *
     * <p>【业务行为】
     * 实例已关闭或无生效规则时直接返回；已连接时清零重连计数与错误并标记运行；否则尝试占用连接锁，
     * 占用后在锁内重新检查实例与连接状态，取最密集规则作为主规则，记录本次尝试时间并标记等待连接，
     * 随后建立会话：成功则清零重连计数与错误并标记运行，失败则按失败码进入连接失败处理；最后释放连接锁。
     *
     * <p>【前置条件】
     * 由执行协调器在专用工作池中调用，保证调度线程不执行网络 IO；调用方需传入非空实例。
     *
     * <p>【后置条件】
     * 成功时设备会话已连接、实例标记运行、重连计数为 0；失败时记录上次错误并累加失败次数，
     * 达到上限会移除主规则并收口对应任务（见连接失败处理）；未取得连接锁时不做变更。
     *
     * <p>【异常语义】
     * 连接建立过程中的运行时异常在方法内捕获并转入连接失败处理，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：失败达到上限时回写任务失败状态与失败原因。
     * 状态变化：占用连接锁、标记实例状态与错误、重置或递增重连计数。
     * 外部交互：调用会话管理器取址与建立视频流连接；失败收口可能通知控制面。
     * 消息与任务：无。文件及资源：建立会话会创建读取线程并可能替换旧会话。
     *
     * <p>【能力边界】
     * 只负责单次连接尝试与失败计数，不负责决定何时尝试（调度器通过 {@link #shouldAttemptConnect} 判断），
     * 也不负责会话建立后的抽帧调度。
     *
     * @param runtime 设备运行实例，必填且非 null
     */
    public void ensureSession(DeviceRuntime runtime) {
        if (runtime.isClosed() || !runtime.getPlan().hasActiveRules()) {
            return;
        }
        if (sessionManager.isConnected(runtime.getDeviceCode())) {
            runtime.setReconnectFailures(0);
            runtime.setLastError(null);
            runtime.markRunning();
            return;
        }
        if (!runtime.tryLockConnect()) {
            return;
        }
        try {
            if (runtime.isClosed() || !runtime.getPlan().hasActiveRules()) {
                return;
            }
            if (sessionManager.isConnected(runtime.getDeviceCode())) {
                return;
            }
            SamplingRule primary = runtime.getPlan().densestActive();
            if (primary == null) {
                return;
            }
            runtime.setLastConnectAttemptAt(LocalDateTime.now());
            runtime.markWaitingConnection();
            try {
                sessionManager.connect(runtime, primary);
                runtime.setReconnectFailures(0);
                runtime.setLastError(null);
                runtime.markRunning();
            } catch (RuntimeException e) {
                int failCode = e instanceof FrameException fe ? fe.getFailCode() : FrameConstants.FAIL_GRAB_TIMEOUT;
                connectFailed(runtime, primary, failCode, brief(e));
            }
        } finally {
            runtime.unlockConnect();
        }
    }

    /**
     * 【方法职责】
     * 记录一次连接失败并累加重连次数；达到上限时只收口本次连接所依据的那条规则与任务。
     *
     * <p>【业务行为】
     * 递增设备的连续重连失败次数并记录错误详情，按配置的最大重连次数判断：未达上限仅保留状态等待下次退避重试；
     * 达到上限时从计划移除该规则并标记移除、清零重连次数、对该规则任务写失败收口，计划清空后再收口运行实例。
     *
     * <p>【前置条件】
     * 仅在 {@link #ensureSession} 建立会话失败时调用；调用方需传入失败时使用的主规则与失败码。
     *
     * <p>【后置条件】
     * 失败次数被累加、错误被记录；达到上限时规则被移除、对应任务被标记失败并通知控制面，
     * 设备其他规则不受影响继续参与后续重连。
     *
     * <p>【异常语义】
     * 不抛出业务异常；写库相关异常由失败收口方法内部处理。
     *
     * <p>【副作用】
     * 数据持久化：达到上限时把对应任务置为失败并写失败原因。
     * 状态变化：递增或清零重连计数、更新上次错误、移除并停用规则，计划为空时关闭实例。
     * 外部交互：达到上限时通知控制面任务失败。消息与任务：无。
     * 文件及资源：计划清空时关闭视频会话并释放读取线程与缓冲。
     *
     * <p>【能力边界】
     * 只负责失败计数与单条规则的任务收口，不负责重新入队或自动生成新任务。
     *
     * @param runtime  设备运行实例，必填且非 null
     * @param rule     本次连接所依据的主规则，必填且非 null；达到上限时被移除
     * @param failCode 失败码，来自连接异常携带的失败码，缺省为拉流超时码
     * @param detail   失败详情，必填且非 null，用于日志与任务失败原因
     */
    private void connectFailed(DeviceRuntime runtime, SamplingRule rule, int failCode, String detail) {
        int attempts = runtime.incrementReconnectFailures();
        runtime.setLastError(detail);
        int max = properties.getLongConnection().getReconnectMaxAttempts();
        log.warn("长连接视频会话建立失败 deviceCode={} taskNo={} attempts={}/{} reason={}",
                runtime.getDeviceCode(), rule.getTaskNo(), attempts, max, detail);
        if (attempts >= max) {
            runtime.getPlan().removeRule(rule.getRuleId());
            rule.remove();
            runtime.setReconnectFailures(0);
            failLongTask(rule.getTask(), failCode, "视频会话重建失败达到上限：" + detail);
            if (runtime.getPlan().isEmpty()) {
                retire(runtime);
            }
        }
    }

    /**
     * 【方法职责】
     * 计算重连退避时长：按失败次数做指数退避、封顶在最大退避间隔并叠加随机抖动。
     *
     * <p>【业务行为】
     * 失败次数不大于 0 时返回 0；否则取配置的退避基数（下限 1 毫秒）左移“失败次数-1”位（最多左移 30 位），
     * 超过最大退避间隔（配置大于 0 时）则封顶，再乘以 0.8 至 1.2 的随机抖动系数，结果下限 1 毫秒。
     * 抖动用于避免同一批设备在控制面重启后同刻重连形成风暴。
     *
     * <p>【前置条件】
     * 调用方需传入非空运行实例，其重连失败次数应为非负数。
     *
     * <p>【后置条件】
     * 不修改运行实例，返回非负退避毫秒数。
     *
     * <p>【异常语义】
     * 不抛出异常；入参为 null 会抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只计算退避时长，不负责等待、睡眠或决定是否重连。
     *
     * @param runtime 设备运行实例，必填且非 null，提供当前重连失败次数
     * @return 退避等待毫秒数，失败次数不大于 0 时为 0，否则至少为 1
     */
    private long backoffMs(DeviceRuntime runtime) {
        int failures = runtime.getReconnectFailures();
        if (failures <= 0) {
            return 0L;
        }
        long base = Math.max(1L, properties.getLongConnection().getReconnectBackoffMs());
        int shift = Math.min(failures - 1, 30);
        long delay = base << shift;
        long max = properties.getLongConnection().getReconnectMaxBackoffMs();
        if (max > 0 && delay > max) {
            delay = max;
        }
        double jitter = 0.8 + ThreadLocalRandom.current().nextDouble() * 0.4;
        return Math.max(1L, (long) (delay * jitter));
    }

    /**
     * 【方法职责】
     * 长连接任务失败收口：把任务置为失败并写失败原因，确认落库后再通知控制面。
     *
     * <p>【业务行为】
     * 以失败码与详情拼接失败原因，调用任务状态服务回写失败状态与完成信息；随后回读任务行确认状态已为失败，
     * 只有确认落库时才通知控制面，否则记错误日志不发送通知。最后记录收口告警日志。
     *
     * <p>【前置条件】
     * 调用方需传入已加载的任务、失败码与非空失败详情；调用方应保证任务仍处于本节点可收口的状态。
     *
     * <p>【后置条件】
     * 任务行被更新为失败状态并写入失败原因；仅在回读确认失败状态后向控制面发送失败通知。
     * 未确认落库时不发送通知，避免控制面收到失败而库里仍是执行中。
     *
     * <p>【异常语义】
     * 回写阶段运行时异常在方法内捕获并记错误日志，不向调用方抛出；回读与通知阶段异常同样在方法内处理。
     *
     * <p>【副作用】
     * 数据持久化：更新任务的失败状态与失败原因（回写列由任务状态服务决定）。
     * 状态变化：无内存状态变化。外部交互：回读任务行，并在确认落库后通过失败通知器通知控制面。
     * 消息与任务：无（通知走独立通道）。文件及资源：无。
     *
     * <p>【能力边界】
     * 只负责失败状态回写与失败通知，不负责释放运行实例与规则（由调用方在适当时机另行处理），
     * 也不负责成功结果回写。
     *
     * @param task     待收口的任务，必填且非 null；其任务号、id 与设备编码用于回写与通知
     * @param failCode 失败码，来自连接异常或处理失败分类
     * @param detail   失败详情，必填且非 null，会与失败码拼成失败原因
     */
    private void failLongTask(FrameTask task, int failCode, String detail) {
        String reason = FrameConstants.failReason(failCode, detail);
        boolean written = false;
        try {
            taskState.markFinished(task.getTaskNo(), FrameConstants.TASK_STATUS_FAILED, identity.nodeName(),
                    reason, null, null, null, null, null);
            // markFinished 不抛异常、写失败只记日志，这里回读确认落库后再发通知，避免控制面收到"失败"而库里仍是执行中
            FrameTask latest = taskState.loadByTaskNo(task.getTaskNo());
            written = latest != null && latest.getStatus() != null
                    && latest.getStatus() == FrameConstants.TASK_STATUS_FAILED;
        } catch (RuntimeException e) {
            log.error("长连接任务失败收口写库异常 taskNo={}：{}", task.getTaskNo(), e.getMessage());
        }
        if (written) {
            failureNotifier.notifyFailure(task.getId(), task.getTaskNo(), task.getDeviceCode(), failCode, detail);
        } else {
            log.error("长连接任务失败收口未确认落库，不发送失败通知 taskNo={} failCode={}", task.getTaskNo(), failCode);
        }
        log.warn("长连接任务失败收口 taskNo={} deviceCode={} failCode={} reason={}",
                task.getTaskNo(), task.getDeviceCode(), failCode, reason);
    }

    /**
     * 【方法职责】
     * 响应控制面点对点关闭设备视频会话：移除该设备全部规则并立即释放运行实例与会话。
     *
     * <p>【业务行为】
     * 设备编码为空或空白时返回 false；未找到运行实例时返回 false；否则标记实例停止中，
     * 停用并清空计划中的全部规则，随后收口实例（关闭实例、移除登记、关闭会话），记日志并返回 true。
     *
     * <p>【前置条件】
     * 由控制面点对点关闭会话指令触发；调用方需提供设备编码。
     *
     * <p>【后置条件】
     * 找到实例时全部规则被停用清空、实例关闭并移除、视频会话关闭、帧缓冲清理；
     * 未找到或编码为空时不产生任何变更。
     *
     * <p>【异常语义】
     * 不抛出业务异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：停用并清空规则、标记实例停止与关闭、移除实例登记。
     * 外部交互：无。消息与任务：无。文件及资源：关闭会话读取线程、释放解码资源与帧缓冲。
     *
     * <p>【能力边界】
     * 只关闭本节点上的会话与实例，不修改任务状态，也不通知控制面。
     *
     * @param deviceCode 设备编码，可为 null 或空白；为空时直接返回 false
     * @return 找到设备运行实例并已关闭时为 true；编码为空或不存在该实例时为 false
     */
    public boolean closeSession(String deviceCode) {
        if (deviceCode == null || deviceCode.isBlank()) {
            return false;
        }
        DeviceRuntime runtime = registry.get(deviceCode);
        if (runtime == null) {
            return false;
        }
        runtime.markStopping();
        for (SamplingRule rule : runtime.getPlan().getRules().values()) {
            rule.deactivate();
        }
        runtime.getPlan().getRules().clear();
        retire(runtime);
        log.info("控制面点对点关闭会话 deviceCode={}", deviceCode);
        return true;
    }

    /**
     * 【方法职责】
     * 返回当前在本节点登记的长连接设备数量，用于诊断与测试。
     *
     * <p>【业务行为】
     * 直接读取运行实例索引大小。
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
     * 只统计登记数量，不区分实例是否已关闭或是否已有会话连接。
     *
     * @return 当前登记的长连接设备实例数量，最小为 0
     */
    public int activeDeviceCount() {
        return registry.size();
    }

    /**
     * 【方法职责】
     * 把异常压缩为不超过 200 字符的简短原因文本，用于连接失败原因与日志。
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
