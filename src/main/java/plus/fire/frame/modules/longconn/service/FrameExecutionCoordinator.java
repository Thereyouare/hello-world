package plus.fire.frame.modules.longconn.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.longconn.domain.frame.FrameResult;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.sampling.DeviceFrameBatch;
import plus.fire.frame.modules.longconn.domain.sampling.FrameExecution;
import plus.fire.frame.modules.longconn.domain.sampling.FrameProfile;
import plus.fire.frame.modules.longconn.domain.sampling.SamplingRule;
import plus.fire.frame.modules.longconn.domain.sampling.StrategyExecutionRequest;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

/**
 * 【类职责】
 * 按需抽帧执行协调器：把同一设备的策略请求合并进设备级批次，凑齐后统一取图、统一落盘、统一分发，
 * 并保证同一设备同时只有一个批次在抽帧。
 *
 * <p>与旧「一任务一执行」模型的差异：到达/节拍不再直接创建执行，而是把请求挂到设备当前开放批次上；
 * 批次由独立线程认领后进入 取图 → 封口复核 → 算法分发 三段式流程。抽帧与算法分发使用两个独立线程池，
 * 慢算法不会拖住同一设备的下一批取图。</p>
 *
 * <p>能力边界：只负责批次合并、线程池投递与设备级互斥，不执行取帧、落盘、算法调用与连接建立本身。</p>
 */
@Slf4j
@Component
public class FrameExecutionCoordinator {

    /** 请求合并失败的最大重试次数：失败只发生在「批次刚好封口」的窗口，换批即可，超过按丢弃处理 */
    private static final int MAX_MERGE_ATTEMPTS = 3;

    private final FrameProperties properties;
    private final RuntimeRegistry registry;
    private final RuntimeManager runtimeManager;
    private final FrameProcessor frameProcessor;

    /** deviceCode → 在途批次 id：同一设备同一时刻只有一个批次在抽帧/分发 */
    private final ConcurrentHashMap<String, String> deviceInFlight = new ConcurrentHashMap<>();
    /** deviceCode → 尚未封口的批次：到达与节拍往这里合并请求 */
    private final ConcurrentHashMap<String, DeviceFrameBatch> openBatches = new ConcurrentHashMap<>();
    /** 正在工作的设备集合：连接建立去重与维护任务去重 */
    private final Set<String> connectInFlight = ConcurrentHashMap.newKeySet();
    private final Set<String> maintenanceInFlight = ConcurrentHashMap.newKeySet();

    private final AtomicBoolean started = new AtomicBoolean(false);
    private ThreadPoolExecutor capturePool;
    private ThreadPoolExecutor dispatchPool;

    /**
     * 【方法职责】
     * 注入按需抽帧协调器所需的配置、运行实例索引、运行管理与帧处理依赖。
     *
     * <p>【业务行为】
     * 仅保存依赖引用，构造阶段不创建线程池。
     *
     * <p>【前置条件】
     * 调用方必须提供非空依赖实例；本方法不校验。
     *
     * <p>【后置条件】
     * 对象尚未启动，两个工作池为 null，互斥、去重与批次合并集合为空。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只完成依赖装配，不拥有线程与调度。
     *
     * @param properties     帧服务配置，必填且非 null；提供抽帧/分发两个工作池的大小与队列容量
     * @param registry       运行实例索引，必填且非 null
     * @param runtimeManager 运行实例管理器，必填且非 null
     * @param frameProcessor 帧处理器，必填且非 null
     */
    public FrameExecutionCoordinator(FrameProperties properties,
                                     RuntimeRegistry registry,
                                     RuntimeManager runtimeManager,
                                     FrameProcessor frameProcessor) {
        this.properties = properties;
        this.registry = registry;
        this.runtimeManager = runtimeManager;
        this.frameProcessor = frameProcessor;
    }

    /**
     * 【方法职责】
     * 启动抽帧与算法分发两个有界工作池。
     *
     * <p>【业务行为】
     * 通过原子标记保证只启动一次；抽帧池按 pool-size/queue-capacity 创建，分发池按
     * dispatch-pool-size/dispatch-queue-capacity 创建（未配置时沿用抽帧池口径）；
     * 两个池均为固定大小、有界队列、队列满即拒绝，线程为带编号的守护线程。
     *
     * <p>【前置条件】
     * 由 Spring 容器在应用启动阶段调用；重复调用会被忽略。
     *
     * <p>【后置条件】
     * 首次调用后两个工作池可用，后续调用不改变已创建的线程池。
     *
     * <p>【异常语义】
     * 不抛出异常；线程池创建失败时其运行时异常向上传播。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：置启动标记并创建两个工作池。
     * 外部交互：无。消息与任务：无。文件及资源：占用线程池资源（守护线程）。
     *
     * <p>【能力边界】
     * 只负责创建工作池，不启动调度线程。
     */
    @PostConstruct
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        FrameProperties.LongConnection cfg = properties.getLongConnection();
        int poolSize = cfg.getPoolSize();
        int queueCapacity = cfg.getQueueCapacity();
        capturePool = new ThreadPoolExecutor(poolSize, poolSize, 60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(queueCapacity), namedThreadFactory("longconn-capture"),
                new ThreadPoolExecutor.AbortPolicy());
        // 分发池独立于抽帧池：算法调用慢时只阻塞分发，不影响下一批取图
        int dispatchSize = cfg.getDispatchPoolSize() != null && cfg.getDispatchPoolSize() > 0
                ? cfg.getDispatchPoolSize() : poolSize;
        int dispatchCapacity = cfg.getDispatchQueueCapacity() != null && cfg.getDispatchQueueCapacity() > 0
                ? cfg.getDispatchQueueCapacity() : queueCapacity;
        dispatchPool = new ThreadPoolExecutor(dispatchSize, dispatchSize, 60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(dispatchCapacity), namedThreadFactory("longconn-dispatch"),
                new ThreadPoolExecutor.AbortPolicy());
        log.info("长连接执行协调器启动 capturePoolSize={} captureQueue={} dispatchPoolSize={} dispatchQueue={}",
                poolSize, queueCapacity, dispatchSize, dispatchCapacity);
    }

    /**
     * 【方法职责】
     * 应用停止时关闭抽帧与分发两个工作池并等待执行中的任务收尾。
     *
     * <p>【业务行为】
     * 两个工作池存在时立即关闭并最多等待 5 秒；尚未创建时不做任何事。
     *
     * <p>【前置条件】
     * 由 Spring 容器在销毁阶段调用。
     *
     * <p>【后置条件】
     * 两个工作池均已请求关闭，已提交但未执行的任务被丢弃。
     *
     * <p>【异常语义】
     * 等待收尾被中断时恢复当前线程中断标记，不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：关闭两个工作池。外部交互：无。消息与任务：无。
     * 文件及资源：中断工作线程，最多阻塞调用线程 5 秒。
     *
     * <p>【能力边界】
     * 只关闭工作池，不负责运行实例、视频会话与调度线程的收口。
     */
    @PreDestroy
    public void shutdown() {
        shutdownPool(capturePool);
        shutdownPool(dispatchPool);
    }

    /**
     * 【方法职责】
     * 关闭单个工作池并等待收尾，供 {@link #shutdown()} 复用。
     *
     * <p>【业务行为】
     * 工作池为 null 时直接返回；否则立即关闭并最多等待 5 秒。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 工作池已请求关闭（若存在）。
     *
     * <p>【异常语义】
     * 等待被中断时恢复中断标记，不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：关闭传入工作池。外部交互：无。消息与任务：无。
     * 文件及资源：中断工作线程，最多阻塞调用线程 5 秒。
     *
     * <p>【能力边界】
     * 只负责单个池的关闭，不做业务收口。
     *
     * @param pool 待关闭的工作池，可为 null
     */
    private void shutdownPool(ThreadPoolExecutor pool) {
        if (pool == null) {
            return;
        }
        pool.shutdownNow();
        try {
            pool.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 【方法职责】
     * 创建带统一前缀与递增编号的守护线程工厂，供工作池命名线程。
     *
     * <p>【业务行为】
     * 每次调用创建独立编号序列，线程名为“前缀-序号”，并设置为守护线程。
     *
     * <p>【前置条件】
     * 调用方需提供非空前缀文本。
     *
     * <p>【后置条件】
     * 返回的工厂可被线程池复用，编号在池存续期间单调递增。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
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
     * 把一批策略请求合并进设备当前开放批次，并尝试安排一次抽帧。
     *
     * <p>【业务行为】
     * 运行实例为空、已关闭或无策略时直接返回；设备统一图片参数缺失时记告警返回（参数在运行实例登记时已强制一致，
     * 正常不会缺失）。逐条把请求合并进开放批次（按 ruleId 去重，批次封口后换新批重试），
     * 期间帧号已在请求创建时预留，合并失败的请求本轮丢弃（帧号空洞可接受）。合并结束后尝试认领批次执行。
     *
     * <p>【前置条件】
     * 调用方（调度器）需在 {@link #start()} 之后调用；规则需已通过 {@code rule.markScheduled} 推进节拍。
     *
     * <p>【后置条件】
     * 请求最终进入某个开放批次或被丢弃；若设备无在途批次且开放批次非空，则认领该批次进入抽帧流程。
     *
     * <p>【异常语义】
     * 合并与投递过程不向调用方抛出异常；队列满等拒绝场景降级为告警并由下一轮节拍重试。
     *
     * <p>【副作用】
     * 数据持久化：无（由批次执行阶段产生）。状态变化：创建/合并开放批次，登记设备在途标记。
     * 外部交互：无。消息与任务：向抽帧线程池提交批次任务。文件及资源：占用工作线程。
     *
     * <p>【能力边界】
     * 只负责合并与投递，不取图、不分发、不写库。
     *
     * @param runtime     设备运行实例，可为 null；为 null 或已关闭时忽略本次提交
     * @param rules       本轮到点的策略规则，可为 null 或空；为空时仅尝试认领已有待执行批次
     *                    （抽帧队列满退回等待的批次由调度器每 tick 借此重试）
     * @param scheduledAt 本轮节拍时刻，必填且非 null；开放批次用它对齐批次时刻
     */
    public void submitRequests(DeviceRuntime runtime, List<SamplingRule> rules, Instant scheduledAt) {
        if (runtime == null || runtime.isClosed()) {
            return;
        }
        String deviceCode = runtime.getDeviceCode();
        // 设备统一图片参数在运行实例登记时已按规则校验一致；缺失说明登记链路有缺口，直接放弃本轮
        if (runtime.getPlan().getDeviceFrameProfile() == null) {
            log.warn("长连接设备缺少统一图片参数，跳过本轮 deviceCode={}", deviceCode);
            return;
        }
        int configVersion = runtime.getPlan().getConfigVersion();
        for (SamplingRule rule : rules) {
            if (!rule.isActive()) {
                continue;
            }
            addToOpenBatch(runtime, StrategyExecutionRequest.of(rule, scheduledAt, configVersion), scheduledAt);
        }
        scheduleCaptureIfAvailable(runtime);
    }

    /**
     * 【方法职责】
     * 把单条策略请求合并进设备开放批次，批次封口时换批重试。
     *
     * <p>【业务行为】
     * 取当前开放批次尝试合并；合并失败（批次刚好封口或已终态）时重试至多 {@value #MAX_MERGE_ATTEMPTS} 次，
     * 超限记告警丢弃。帧号在请求创建时已预留，丢弃会造成帧号空洞，属于可接受的合并窗口损耗。
     *
     * <p>【前置条件】
     * 调用方需传入由 {@link StrategyExecutionRequest#of} 创建的请求。
     *
     * <p>【后置条件】
     * 请求要么进入某个开放批次，要么被丢弃并留告警；不改变设备在途标记。
     *
     * <p>【异常语义】
     * 不向调用方抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：可能创建新的开放批次。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只负责合并，不触发抽帧（由调用方统一安排）。
     *
     * @param runtime     设备运行实例，必填且非 null
     * @param request     待合并的策略请求，必填且非 null
     * @param scheduledAt 本轮节拍时刻，必填且非 null
     */
    private void addToOpenBatch(DeviceRuntime runtime, StrategyExecutionRequest request, Instant scheduledAt) {
        for (int attempt = 0; attempt < MAX_MERGE_ATTEMPTS; attempt++) {
            DeviceFrameBatch batch = getOrCreateOpenBatch(runtime, scheduledAt);
            if (batch.addRequest(request)) {
                return;
            }
            // addRequest 失败只发生在「批次刚好封口」的窗口，换下一个开放批次重试
        }
        log.warn("长连接策略请求合并失败，本轮丢弃 ruleId={} deviceCode={}",
                request.getRuleId(), runtime.getDeviceCode());
    }

    /**
     * 【方法职责】
     * 返回设备当前可合并的开放批次，没有就按设备统一图片参数新建一个。
     *
     * <p>【业务行为】
     * 以设备编码为键在开放批次表上原子计算：已有批次仍可合并时复用，否则用新的批次时刻创建并替换
     * （顺带清掉已封口/终态的旧批次）。设备统一图片参数缺失时由调用方前置拦截，此处直接抛出。
     *
     * <p>【前置条件】
     * 设备统一图片参数必须已就绪（{@code runtime.getPlan().getDeviceFrameProfile()} 非 null）。
     *
     * <p>【后置条件】
     * 返回的批次处于可合并状态；开放批次表中该设备必有批次条目。
     *
     * <p>【异常语义】
     * 图片参数缺失时抛出 {@link IllegalArgumentException}，由调用方兜底记失败。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：可能替换该设备的开放批次条目。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只管理开放批次的生命周期，不做合并与执行。
     *
     * @param runtime     设备运行实例，必填且非 null
     * @param scheduledAt 新批次的对齐时刻，必填且非 null
     * @return 可合并的开放批次，非 null
     */
    private DeviceFrameBatch getOrCreateOpenBatch(DeviceRuntime runtime, Instant scheduledAt) {
        String deviceCode = runtime.getDeviceCode();
        FrameProfile profile = runtime.getPlan().getDeviceFrameProfile();
        return openBatches.compute(deviceCode, (key, existing) ->
                existing != null && existing.acceptsMerge()
                        ? existing
                        : new DeviceFrameBatch(deviceCode, profile, scheduledAt));
    }

    /**
     * 【方法职责】
     * 在设备无在途批次时认领开放批次并投递到抽帧线程池。
     *
     * <p>【业务行为】
     * 运行实例已关闭或已被新实例替换（注册覆盖）时直接返回；开放批次内无请求时不占坑（空批次取图没有意义）。
     * 以原子操作占用设备在途标记：占用失败说明已有批次在途，直接返回。占用成功后提交抽帧任务；
     * 队列满被拒绝时释放标记并把批次退回等待态，由下一轮节拍重试。
     *
     * <p>【前置条件】
     * 调用方需在 {@link #start()} 之后调用；运行实例需来自当前注册表。
     *
     * <p>【后置条件】
     * 认领成功时批次最终进入抽帧流程；未认领、占用失败或拒绝路径下设备标记被释放、批次保持等待。
     *
     * <p>【异常语义】
     * 线程池拒绝异常在方法内捕获并降级为告警，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：登记与释放设备在途标记，批次可能在等待/退回间切换。
     * 外部交互：无。消息与任务：向抽帧池提交一个批次任务。文件及资源：占用工作线程。
     *
     * <p>【能力边界】
     * 只负责认领与投递，不取图。
     *
     * @param runtime 设备运行实例，必填且非 null
     */
    private void scheduleCaptureIfAvailable(DeviceRuntime runtime) {
        String deviceCode = runtime.getDeviceCode();
        if (runtime.isClosed() || registry.get(deviceCode) != runtime) {
            return;
        }
        DeviceFrameBatch open = getOrCreateOpenBatch(runtime, Instant.now());
        if (open.requestsSnapshot().isEmpty()) {
            // 没有请求的批次不占坑，等提交方填好请求再排，避免空跑一次取图
            return;
        }
        String batchId = open.getBatchId();
        if (deviceInFlight.putIfAbsent(deviceCode, batchId) != null) {
            return;
        }
        try {
            capturePool.execute(() -> runCapture(runtime, open));
        } catch (RuntimeException e) {
            deviceInFlight.remove(deviceCode, batchId);
            open.markAborted();
            log.warn("长连接抽帧队列已满 deviceCode={} batchId={}", deviceCode, batchId);
        }
    }

    /**
     * 【方法职责】
     * 执行一个批次的完整抽帧流程：认领 → 取图 → 封口复核 → 分发。
     *
     * <p>【业务行为】
     * 先把批次从等待态推进到抽帧态（推进失败说明批次已被处理，直接归还）。取图成功后在批次锁内复核请求快照
     * （移除已失效策略、刷新仍生效策略的参数），复核后为空则本轮作废不分发；否则创建帧执行并投递到分发池。
     * 任何异常都转为批次失败并给相关请求补失败记录，不向线程池抛出。结束后释放设备标记，
     * 若批次已终态且设备无新在途批次则接力安排下一批。
     *
     * <p>【前置条件】
     * 批次需处于等待态且已挂入设备在途标记。
     *
     * <p>【后置条件】
     * 批次最终到达 COMPLETED/FAILED；设备在途标记被释放；接力路径下可能存在新的在途批次。
     *
     * <p>【异常语义】
     * 全部运行时异常在方法内捕获并转为批次失败，不向线程池抛出。
     *
     * <p>【副作用】
     * 数据持久化：由帧处理器产生（图片落盘、帧记录与调用流水写入），失败路径补失败记录。
     * 状态变化：批次状态机推进、设备在途标记登记与释放。外部交互：向会话管理器请求取图、向算法分发池提交任务。
     * 消息与任务：无。文件及资源：占用工作线程，图片写本地盘。
     *
     * <p>【能力边界】
     * 只负责批次流程编排，不实现取图与算法调用细节。
     *
     * @param runtime 设备运行实例，必填且非 null
     * @param batch   待执行批次，必填且非 null
     */
    private void runCapture(DeviceRuntime runtime, DeviceFrameBatch batch) {
        String deviceCode = runtime.getDeviceCode();
        try {
            if (!batch.markCapturing()) {
                // 领取失败说明批次已被其他线程处理或已封口，归还占用即可
                return;
            }
            if (runtime.isClosed()) {
                batch.markFailed("设备运行实例已关闭");
                return;
            }
            FrameResult result = frameProcessor.capture(batch);
            if (result == null) {
                // capture 内部已把批次置失败并补了记录
                return;
            }
            // 封口：在批次锁内按最新规则复核请求快照（移除失效策略、刷新仍生效策略的参数）
            List<StrategyExecutionRequest> sealed = batch.seal(requests -> revalidateRequests(runtime, requests));
            if (sealed.isEmpty()) {
                log.info("长连接批次复核后无生效策略，本轮不分发 batchId={} deviceCode={}",
                        batch.getBatchId(), deviceCode);
                batch.markDistributing();
                batch.markCompleted();
                return;
            }
            FrameExecution execution = FrameExecution.fromSealedBatch(
                    batch, sealed, result, result.sessionGeneration());
            if (batch.markDistributing()) {
                submitDispatch(runtime, batch, execution, result, sealed);
            }
        } catch (RuntimeException e) {
            log.error("长连接批次抽帧异常 deviceCode={} batchId={}", deviceCode, batch.getBatchId(), e);
            frameProcessor.writeFailureRecords(batch.requestsSnapshot(), deviceCode, "抽帧任务异常：" + brief(e));
            batch.markFailed(brief(e));
        } finally {
            cleanupBatch(batch);
            // 占用释放后再接力下一批：本轮若仍在分发（标记还在），这次调用自然空转，由分发完成方接力
            scheduleCaptureIfAvailable(runtime);
        }
    }

    /**
     * 【方法职责】
     * 把已封口批次的帧执行投递到算法分发线程池。
     *
     * <p>【业务行为】
     * 执行时调用帧处理器完成算法调用与任务记录，正常结束把批次推进到完成态并释放设备标记；
     * 执行异常记错误日志并把执行标记失败；队列满被拒绝时给全部请求补失败记录、执行与批次均标记失败。
     *
     * <p>【前置条件】
     * 批次需已处于分发态；执行与结果需来自同一批次取图。
     *
     * <p>【后置条件】
     * 分发正常路径批次最终完成并释放设备标记；异常路径批次失败、请求有失败记录可查。
     *
     * <p>【异常语义】
     * 帧处理器抛出的运行时异常在工作线程内捕获并记录；线程池拒绝异常在方法内捕获并降级为失败收口。
     *
     * <p>【副作用】
     * 数据持久化：由帧处理器产生（算法调用、帧记录、任务回写），拒绝路径补失败记录。
     * 状态变化：执行与批次状态推进、设备在途标记释放。外部交互：算法网关调用。
     * 消息与任务：向分发池提交一个执行任务。文件及资源：占用工作线程。
     *
     * <p>【能力边界】
     * 只负责分发投递与收尾，不实现算法调用细节。
     *
     * @param runtime   设备运行实例，必填且非 null
     * @param batch     已封口批次，必填且非 null
     * @param execution 待分发的帧执行，必填且非 null
     * @param result    本批次取图结果，必填且非 null
     * @param sealed    封口后的策略请求列表，必填且非空；队列拒绝时按它补失败记录
     */
    private void submitDispatch(DeviceRuntime runtime, DeviceFrameBatch batch,
                                FrameExecution execution, FrameResult result,
                                List<StrategyExecutionRequest> sealed) {
        try {
            dispatchPool.execute(() -> {
                try {
                    frameProcessor.dispatch(execution, result);
                } catch (RuntimeException e) {
                    log.error("长连接执行异常 deviceCode={} executionId={}",
                            execution.getDeviceCode(), execution.getExecutionId(), e);
                    execution.markFailed(brief(e));
                } finally {
                    batch.markCompleted();
                    cleanupBatch(batch);
                    // 分发结束后接力下一批：此时设备标记已释放，等待中的开放批次可以被认领
                    scheduleCaptureIfAvailable(runtime);
                }
            });
        } catch (RuntimeException e) {
            String detail = "算法执行队列已满，本轮结果未处理";
            frameProcessor.writeFailureRecords(sealed, runtime.getDeviceCode(), detail);
            execution.markFailed(brief(e));
            batch.markFailed(brief(e));
            log.warn("长连接算法分发队列已满 deviceCode={} batchId={}", runtime.getDeviceCode(), batch.getBatchId());
        }
    }

    /**
     * 【方法职责】
     * 按最新注册规则复核请求快照：移除失效策略、刷新仍生效策略的参数。
     *
     * <p>【业务行为】
     * 规则已被删除或停用时把请求移出本轮；规则版本与提交时一致时原样保留；版本已变化时用最新规则刷新
     * 任务、信封、算法与图片参数（保持原帧号与节拍时刻）。复核不回写规则状态，规则推进仍由调度器负责。
     *
     * <p>【前置条件】
     * 调用方需在批次封口锁内调用（由 {@link DeviceFrameBatch#seal} 保证）。
     *
     * <p>【后置条件】
     * 返回列表中的请求全部对应当前生效规则；不修改开放批次与设备标记。
     *
     * <p>【异常语义】
     * 不抛出异常；个别规则刷新失败按失效处理移出本轮。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只做请求层面的复核，不做规则状态推进与参数写库。
     *
     * @param runtime  设备运行实例，必填且非 null
     * @param requests 封口前的请求快照，可为 null；为 null 时返回空列表
     * @return 复核后的请求列表，可能为空，非 null
     */
    private List<StrategyExecutionRequest> revalidateRequests(DeviceRuntime runtime,
                                                              List<StrategyExecutionRequest> requests) {
        List<StrategyExecutionRequest> result = new ArrayList<>();
        if (requests == null) {
            return result;
        }
        String deviceCode = runtime.getDeviceCode();
        int currentVersion = runtime.getPlan().getConfigVersion();
        for (StrategyExecutionRequest request : requests) {
            SamplingRule latest = registry.activeRule(deviceCode, request.getRuleId());
            if (latest == null) {
                // 规则已删除或停用：移出本轮，帧号保留空洞
                continue;
            }
            if (request.getConfigVersion() == currentVersion) {
                result.add(request);
            } else {
                result.add(request.refreshFrom(latest));
            }
        }
        return result;
    }

    /**
     * 【方法职责】
     * 批次到达终态时释放设备在途标记。
     *
     * <p>【业务行为】
     * 批次未终态时不做任何事（抽帧完成但仍在分发的批次，其标记由分发完成方释放）；
     * 已终态则按批次 id 精确移除设备标记，并清掉该设备残留的终态开放批次。
     *
     * <p>【前置条件】
     * 调用方需持有与批次对应的设备标记。
     *
     * <p>【后置条件】
     * 终态批次的设备标记与开放批次条目均被清理；非终态批次不改变任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：移除设备在途标记与终态开放批次条目。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只负责清理，不推进批次状态。
     *
     * @param batch 待清理批次，必填且非 null
     */
    private void cleanupBatch(DeviceFrameBatch batch) {
        if (!batch.isTerminal()) {
            return;
        }
        deviceInFlight.remove(batch.getDeviceCode(), batch.getBatchId());
        // 终态批次不再可合并，顺手从开放批次表移除，避免下次合并误取旧条目
        openBatches.computeIfPresent(batch.getDeviceCode(), (key, existing) ->
                existing == batch ? null : existing);
    }

    /**
     * 【方法职责】
     * 在工作池中为设备提交一次连接建立或重连任务，同一设备同时只允许一个连接任务在途。
     *
     * <p>【业务行为】
     * 设备编码为空或该设备已有连接任务在途时直接返回；否则登记连接任务，提交到抽帧池执行：
     * 重新读取设备运行实例，实例存在且未关闭时调用运行管理器建立会话，完成后释放连接任务标记。
     * 提交被线程池拒绝时释放标记并记告警。
     *
     * <p>【前置条件】
     * 调用方应已自行判断连接时机（如调度器的退避判断）；本方法不校验连接时机，仅做去重与投递。
     *
     * <p>【后置条件】
     * 投递成功时连接任务最终执行并释放去重标记；重复提交、编码为空或队列已满时不会执行连接且标记被释放。
     *
     * <p>【异常语义】
     * 连接建立过程中的运行时异常在工作线程内捕获并记录，不向外抛出；
     * 线程池拒绝异常在方法内捕获并记录告警。
     *
     * <p>【副作用】
     * 数据持久化：连接失败达到上限时可能回写任务失败状态。状态变化：登记与释放连接去重标记，
     * 执行时可能改变设备连接状态与重连计数。外部交互：执行时向会话管理器请求建立视频连接。
     * 消息与任务：向抽帧池提交一个连接任务。文件及资源：执行时可能创建读取线程与解码资源。
     *
     * <p>【能力边界】
     * 只负责去重与投递，不负责建立会话与失败收口本身。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时忽略本次提交
     */
    public void submitConnect(String deviceCode) {
        if (deviceCode == null || !connectInFlight.add(deviceCode)) {
            return;
        }
        try {
            capturePool.execute(() -> {
                try {
                    DeviceRuntime runtime = registry.get(deviceCode);
                    if (runtime != null && !runtime.isClosed()) {
                        runtimeManager.ensureSession(runtime);
                    }
                } catch (RuntimeException e) {
                    log.error("长连接会话建立任务异常 deviceCode={}", deviceCode, e);
                } finally {
                    connectInFlight.remove(deviceCode);
                }
            });
        } catch (RuntimeException e) {
            connectInFlight.remove(deviceCode);
            log.warn("长连接连接任务队列已满 deviceCode={}", deviceCode);
        }
    }

    /**
     * 【方法职责】
     * 在抽帧池中执行设备维护任务（如停止检测），不占用设备执行令牌，与批次执行互不阻塞。
     *
     * <p>【业务行为】
     * 设备编码为空或该设备已有维护任务在途时直接返回；否则登记维护任务并提交到抽帧池执行，
     * 执行完毕后释放维护标记；任务抛出运行时异常时记告警；队列满时释放标记并记告警，下一周期会再次触发。
     *
     * <p>【前置条件】
     * 调用方需传入非空的设备编码与可运行任务；本方法不校验任务内容。
     *
     * <p>【后置条件】
     * 投递成功时维护任务最终执行并释放去重标记；重复提交、编码为空或队列已满时不执行任务且标记被释放。
     *
     * <p>【异常语义】
     * 维护任务抛出的运行时异常在工作线程内捕获并记录，不向外抛出；
     * 线程池拒绝异常在方法内捕获并记录告警。
     *
     * <p>【副作用】
     * 数据持久化：由传入任务自行决定（如停止检测可能移除规则）。
     * 状态变化：登记与释放维护去重标记；任务自身执行时改变业务状态。
     * 外部交互：由传入任务自行决定。消息与任务：向抽帧池提交一个维护任务。文件及资源：占用工作线程。
     *
     * <p>【能力边界】
     * 只负责维护任务去重与投递，不关心任务语义，也不为维护任务占用设备执行令牌。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时忽略本次提交
     * @param task       待执行的维护任务，必填且非 null；由工作线程执行
     */
    public void submitMaintenance(String deviceCode, Runnable task) {
        if (deviceCode == null || !maintenanceInFlight.add(deviceCode)) {
            return;
        }
        try {
            capturePool.execute(() -> {
                try {
                    task.run();
                } catch (RuntimeException e) {
                    log.warn("长连接维护任务异常 deviceCode={}：{}", deviceCode, e.getMessage());
                } finally {
                    maintenanceInFlight.remove(deviceCode);
                }
            });
        } catch (RuntimeException e) {
            maintenanceInFlight.remove(deviceCode);
            log.warn("长连接维护队列已满 deviceCode={}", deviceCode);
        }
    }

    /**
     * 【方法职责】
     * 把异常压缩为不超过 200 字符的简短原因文本，用于执行失败原因与日志。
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
