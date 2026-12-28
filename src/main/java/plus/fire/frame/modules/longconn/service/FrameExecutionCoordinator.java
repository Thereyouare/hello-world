package plus.fire.frame.modules.longconn.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.sampling.ExecutionStatus;
import plus.fire.frame.modules.longconn.domain.sampling.FrameExecution;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 【类职责】
 * 帧执行协调器：把调度产出的帧执行、连接建立与维护任务投递到有界工作池，并保证同一设备同时只有一个帧执行。
 *
 * <p>设备互斥令牌在投递前占用，执行结束（无论成功失败）在 finally 释放；队列满或设备已有在途执行时
 * 本次执行标记 SKIPPED，不阻塞调度线程。连接建立同样走工作池，调度线程不做网络 IO。</p>
 *
 * <p>能力边界：只负责线程池投递与设备级互斥/去重，不执行取帧、落盘、算法调用与连接建立本身。</p>
 */
@Slf4j
@Component
public class FrameExecutionCoordinator {

    private final FrameProperties properties;
    private final RuntimeRegistry registry;
    private final RuntimeManager runtimeManager;
    private final FrameProcessor frameProcessor;

    /** deviceCode → 在途 executionId，保证同一设备同一时刻只有一个帧执行 */
    private final ConcurrentHashMap<String, String> deviceInFlight = new ConcurrentHashMap<>();
    /** 正在工作的设备集合：连接建立去重与维护任务去重 */
    private final Set<String> connectInFlight = ConcurrentHashMap.newKeySet();
    private final Set<String> maintenanceInFlight = ConcurrentHashMap.newKeySet();

    private final AtomicBoolean started = new AtomicBoolean(false);
    private ThreadPoolExecutor workerPool;

    /**
     * 【方法职责】
     * 注入帧执行协调器所需的配置、运行实例索引、运行管理与帧处理依赖。
     *
     * <p>【业务行为】
     * 仅保存依赖引用，构造阶段不创建线程池。
     *
     * <p>【前置条件】
     * 调用方必须提供非空依赖实例；本方法不校验。
     *
     * <p>【后置条件】
     * 对象尚未启动，工作池为 null，互斥与去重集合为空。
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
     * @param properties     帧服务配置，必填且非 null；提供工作池大小与队列容量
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
     * 启动有界工作池，供帧执行、连接建立与维护任务共用。
     *
     * <p>【业务行为】
     * 通过原子标记保证只启动一次；按配置的池大小与队列容量创建固定大小、有界队列且队列满时拒绝的线程池，
     * 线程为带编号的守护线程。
     *
     * <p>【前置条件】
     * 由 Spring 容器在应用启动阶段调用；重复调用会被忽略。
     *
     * <p>【后置条件】
     * 首次调用后工作池可用，后续调用不改变已创建的线程池。
     *
     * <p>【异常语义】
     * 不抛出异常；线程池创建失败时其运行时异常向上传播。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：置启动标记并创建工作池。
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
        workerPool = new ThreadPoolExecutor(poolSize, poolSize, 60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(queueCapacity), namedThreadFactory("longconn-exec"),
                new ThreadPoolExecutor.AbortPolicy());
        log.info("长连接执行协调器启动 poolSize={} queueCapacity={}", poolSize, queueCapacity);
    }

    /**
     * 【方法职责】
     * 应用停止时关闭工作池并等待执行中的任务收尾。
     *
     * <p>【业务行为】
     * 工作池存在时立即关闭并最多等待 5 秒；工作池尚未创建时不做任何事。
     *
     * <p>【前置条件】
     * 由 Spring 容器在销毁阶段调用。
     *
     * <p>【后置条件】
     * 工作池已请求关闭，已提交但未执行的任务被丢弃。
     *
     * <p>【异常语义】
     * 等待收尾被中断时恢复当前线程中断标记，不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：关闭工作池。外部交互：无。消息与任务：无。
     * 文件及资源：中断工作线程，最多阻塞调用线程 5 秒。
     *
     * <p>【能力边界】
     * 只关闭工作池，不负责运行实例、视频会话与调度线程的收口。
     */
    @PreDestroy
    public void shutdown() {
        if (workerPool != null) {
            workerPool.shutdownNow();
            try {
                workerPool.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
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
     * 判断指定设备当前是否有在途的帧执行。
     *
     * <p>【业务行为】
     * 设备编码为空时返回 false，否则检查设备在途令牌表是否存在该设备条目。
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
     * 只反映是否已占用执行令牌，不反映具体执行进度，也不判断连接任务是否在途。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时返回 false
     * @return 设备有在途帧执行时为 true，否则为 false
     */
    public boolean isDeviceBusy(String deviceCode) {
        return deviceCode != null && deviceInFlight.containsKey(deviceCode);
    }

    /**
     * 【方法职责】
     * 投递一次帧执行到工作池；设备已有在途执行或队列已满时标记跳过。
     *
     * <p>【业务行为】
     * 先以原子操作占用设备执行令牌：占用失败直接把执行标记为 SKIPPED 并返回。
     * 占用成功后提交到工作池：执行时调用帧处理器，出现运行时异常则记错误日志并把执行标记失败，
     * 并在 finally 中释放设备令牌。提交时被线程池拒绝（队列已满）则释放令牌并把执行标记跳过。
     *
     * <p>【前置条件】
     * 调用方需传入由调度器创建的帧执行对象，且本方法在 {@link #start()} 之后调用；同一设备的互斥由本方法保证。
     *
     * <p>【后置条件】
     * 投递成功时执行最终由工作线程完成或失败；跳过与拒绝路径下执行状态为 SKIPPED，设备令牌被释放；
     * 工作线程异常路径下执行状态为 FAILED，设备令牌仍被释放。
     *
     * <p>【异常语义】
     * 帧处理器抛出的运行时异常在工作线程内捕获并记录，不向外抛出；
     * 线程池拒绝异常在方法内捕获并降级为跳过，不向调度线程抛出。
     *
     * <p>【副作用】
     * 数据持久化：由帧处理器执行时产生（图片落盘、帧记录与调用流水写入）。
     * 状态变化：占用与释放设备执行令牌，修改执行状态与失败原因。
     * 外部交互：由帧处理器触发取帧与算法调用。消息与任务：向工作池提交一个执行任务。
     * 文件及资源：占用工作线程。
     *
     * <p>【能力边界】
     * 只负责任务投递与设备级互斥，不承担取帧、落盘与算法调用逻辑。
     *
     * @param execution 待执行的帧执行对象，必填且非 null；其设备编码用于占用设备执行令牌
     */
    public void submit(FrameExecution execution) {
        String deviceCode = execution.getDeviceCode();
        if (deviceInFlight.putIfAbsent(deviceCode, execution.getExecutionId()) != null) {
            execution.markStatus(ExecutionStatus.SKIPPED);
            return;
        }
        try {
            workerPool.execute(() -> {
                try {
                    frameProcessor.process(execution);
                } catch (RuntimeException e) {
                    log.error("长连接帧执行异常 deviceCode={} executionId={}",
                            deviceCode, execution.getExecutionId(), e);
                    execution.markFailed(brief(e));
                } finally {
                    deviceInFlight.remove(deviceCode, execution.getExecutionId());
                }
            });
        } catch (RuntimeException e) {
            deviceInFlight.remove(deviceCode, execution.getExecutionId());
            execution.markStatus(ExecutionStatus.SKIPPED);
            log.warn("长连接执行队列已满，跳过本次 deviceCode={}", deviceCode);
        }
    }

    /**
     * 【方法职责】
     * 在工作池中为设备提交一次连接建立或重连任务，同一设备同时只允许一个连接任务在途。
     *
     * <p>【业务行为】
     * 设备编码为空或该设备已有连接任务在途时直接返回；否则登记连接任务，提交到工作池执行：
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
     * 消息与任务：向工作池提交一个连接任务。文件及资源：执行时可能创建读取线程与解码资源。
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
            workerPool.execute(() -> {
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
     * 在工作池中执行设备维护任务（如停止检测），不占用设备执行令牌，与帧执行互不阻塞。
     *
     * <p>【业务行为】
     * 设备编码为空或该设备已有维护任务在途时直接返回；否则登记维护任务并提交到工作池执行，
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
     * 外部交互：由传入任务自行决定。消息与任务：向工作池提交一个维护任务。文件及资源：占用工作线程。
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
            workerPool.execute(() -> {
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
