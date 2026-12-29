package plus.fire.frame.modules.longconn.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.sampling.SamplingRule;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 【类职责】
 * 设备采样调度器：按固定 tick 扫描各设备，挑出到期规则并按需合并成一次取图批次。
 *
 * <p>调度线程只做内存判断与投递，不做网络、解码、存图与算法 IO：
 * 连接建立投递给协调器抽帧池，停止检测投递为维护任务，到期规则交给协调器按设备合并成批次。
 * 到期判定由规则自判（生效时段门控 + 节拍到点即出拍），是否立即取图由协调器按批次占用情况决定，
 * 设备已有在途批次时请求先排队等待下一批，不再像旧模型那样整轮跳过。</p>
 *
 * <p>能力边界：不直接取帧、不建立会话、不落盘、不调用算法，也不判定任务终态；这些分别委托给会话管理、
 * 运行管理、帧处理器与协调器。</p>
 */
@Slf4j
@Component
public class DeviceSamplingScheduler {

    private final FrameProperties properties;
    private final RuntimeRegistry registry;
    private final RuntimeManager runtimeManager;
    private final FrameExecutionCoordinator coordinator;
    private final VideoSessionManager sessionManager;

    private final AtomicBoolean started = new AtomicBoolean(false);
    private volatile boolean stopping;
    private Thread schedulerThread;

    /**
     * 【方法职责】
     * 注入调度器所需的配置、运行实例索引、运行管理、执行协调器与会话管理依赖。
     *
     * <p>【业务行为】
     * 仅保存依赖引用，构造阶段不启动调度线程。
     *
     * <p>【前置条件】
     * 调用方必须提供非空依赖实例；本方法不校验。
     *
     * <p>【后置条件】
     * 对象尚未启动，调度线程为 null。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只完成依赖装配，不拥有线程与调度循环。
     *
     * @param properties     帧服务配置，必填且非 null；提供 tick 与停止检测间隔
     * @param registry       运行实例索引，必填且非 null
     * @param runtimeManager 运行实例管理器，必填且非 null
     * @param coordinator    帧执行协调器，必填且非 null
     * @param sessionManager 视频会话管理器，必填且非 null
     */
    public DeviceSamplingScheduler(FrameProperties properties,
                                   RuntimeRegistry registry,
                                   RuntimeManager runtimeManager,
                                   FrameExecutionCoordinator coordinator,
                                   VideoSessionManager sessionManager) {
        this.properties = properties;
        this.registry = registry;
        this.runtimeManager = runtimeManager;
        this.coordinator = coordinator;
        this.sessionManager = sessionManager;
    }

    /**
     * 【方法职责】
     * 启动长连接调度线程，按固定 tick 驱动设备采样扫描。
     *
     * <p>【业务行为】
     * 通过原子标记保证只启动一次；创建名为“longconn-scheduler”的守护线程运行调度循环并记启动日志。
     *
     * <p>【前置条件】
     * 由 Spring 容器在应用启动阶段调用；重复调用会被忽略。
     *
     * <p>【后置条件】
     * 首次调用后调度线程运行，后续调用不改变已启动的线程。
     *
     * <p>【异常语义】
     * 不抛出业务异常；创建线程失败时运行时异常向上传播。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：置启动标记并启动调度线程。
     * 外部交互：无。消息与任务：无。文件及资源：占用一个守护线程。
     *
     * <p>【能力边界】
     * 只负责启动调度线程，不创建工作池，也不立即执行一轮扫描。
     */
    @PostConstruct
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        schedulerThread = new Thread(this::schedulerLoop, "longconn-scheduler");
        schedulerThread.setDaemon(true);
        schedulerThread.start();
        log.info("长连接调度启动 tickMs={} stopCheckIntervalMs={}",
                properties.getLongConnection().getTickMs(),
                properties.getLongConnection().getStopCheckIntervalMs());
    }

    /**
     * 【方法职责】
     * 应用停止时请求调度线程退出并等待其收尾。
     *
     * <p>【业务行为】
     * 置停止标记，中断调度线程并最多等待 2 秒；调度线程尚未创建时只置标记。
     *
     * <p>【前置条件】
     * 由 Spring 容器在销毁阶段调用；可重复调用。
     *
     * <p>【后置条件】
     * 停止标记生效，调度线程被请求退出并大概率完成收尾；等待被中断时恢复当前线程中断标记。
     *
     * <p>【异常语义】
     * 等待收尾被中断时恢复当前线程中断标记，不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：置停止标记。外部交互：无。消息与任务：无。
     * 文件及资源：中断调度线程，最多阻塞调用线程 2 秒。
     *
     * <p>【能力边界】
     * 只停止调度线程，不负责关闭工作池、运行实例与视频会话。
     */
    @PreDestroy
    public void shutdown() {
        stopping = true;
        Thread thread = schedulerThread;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("长连接调度线程停止");
    }

    /**
     * 【方法职责】
     * 调度线程主循环：按 tick 间隔休眠后执行一轮全部设备扫描。
     *
     * <p>【业务行为】
     * 读取配置的 tick 毫秒数并下限为 20 毫秒；在未收到停止标记时循环休眠与扫描。
     * 休眠被中断时恢复中断标记并退出循环；单轮扫描的运行时异常记错误日志后继续下一轮。
     *
     * <p>【前置条件】
     * 只能由 {@link #start()} 启动的调度线程执行。
     *
     * <p>【后置条件】
     * 收到停止标记或被中断后循环结束，线程退出；不再触发新的扫描轮次。
     *
     * <p>【异常语义】
     * 休眠中断通过恢复中断标记并退出处理；单轮扫描异常在循环内捕获并记录，不向线程外抛出。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：线程退出。外部交互：通过单轮扫描间接触发投递与状态判断。
     * 消息与任务：无。文件及资源：休眠占用调度线程，退出时释放。
     *
     * <p>【能力边界】
     * 只负责循环节奏与异常隔离，具体设备判断与投递由 {@link #tickAll()} 完成。
     */
    private void schedulerLoop() {
        long tickMs = Math.max(20L, properties.getLongConnection().getTickMs());
        while (!stopping) {
            try {
                Thread.sleep(tickMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            try {
                tickAll();
            } catch (RuntimeException e) {
                log.error("长连接调度轮询异常", e);
            }
        }
    }

    /**
     * 【方法职责】
     * 执行一轮全部设备的采样扫描：按间隔投递停止检测、按需投递连接建立、对到期规则合并提交按需抽帧。
     *
     * <p>【业务行为】
     * 遍历当前运行实例快照，跳过已停止、已关闭或计划为空的实例；按配置的停止检测间隔触发维护任务；
     * 未连接时仅在满足重连时机判断时提交连接任务，并继续处理下一设备；已连接时按业务时区判定到期规则：
     * 生效时段不满足的规则本轮静默跳过（不推进节拍），到点规则先推进下一触发时间，
     * 再连同设备开放批次一起交给协调器合并，由协调器决定本批是否立即取图。
     *
     * <p>【前置条件】
     * 由调度线程调用；要求运行实例索引、协调器与会话管理器处于可用状态。
     *
     * <p>【后置条件】
     * 到期规则的下一触发时间被推进到当前时间之后；到期规则已交给协调器合并；
     * 未连接或无到期规则时本轮不发生规则推进与批次提交。
     *
     * <p>【异常语义】
     * 本方法不主动捕获异常，单轮中的运行时异常由调度循环捕获并记错误日志。
     *
     * <p>【副作用】
     * 数据持久化：无直接持久化（批次执行与停止检测的持久化由下游完成）。
     * 状态变化：更新规则最后调度时间与下一触发时间，更新设备最后停止检测时间。
     * 外部交互：通过协调器提交连接、维护与批次任务。消息与任务：向工作池投递任务。
     * 文件及资源：无直接资源操作。
     *
     * <p>【能力边界】
     * 本方法只做内存判断与投递，不连接流、不取帧、不落盘、不调用算法，也不等待批次完成。
     */
    void tickAll() {
        for (DeviceRuntime runtime : registry.all()) {
            if (stopping || runtime.isClosed() || runtime.getPlan().isEmpty()) {
                continue;
            }
            // 每设备采样一次时钟：节拍推进与批次对齐用同一时刻，避免轮内漂移
            Instant now = Instant.now();
            LocalDateTime nowLocal = LocalDateTime.ofInstant(now, ZoneId.systemDefault());
            long checkMs = Math.max(1000L, properties.getLongConnection().getStopCheckIntervalMs());
            LocalDateTime lastCheck = runtime.getLastStopCheckAt();
            if (lastCheck == null || Duration.between(lastCheck, nowLocal).toMillis() >= checkMs) {
                runtime.setLastStopCheckAt(nowLocal);
                coordinator.submitMaintenance(runtime.getDeviceCode(),
                        () -> runtimeManager.removeTerminalRules(runtime));
            }
            if (runtime.isClosed() || runtime.getPlan().isEmpty()) {
                continue;
            }
            if (!sessionManager.isConnected(runtime.getDeviceCode())) {
                if (runtimeManager.shouldAttemptConnect(runtime, nowLocal)) {
                    coordinator.submitConnect(runtime.getDeviceCode());
                }
                continue;
            }
            ZonedDateTime nowBiz = now.atZone(ZoneId.systemDefault());
            List<SamplingRule> due = new ArrayList<>();
            for (SamplingRule rule : runtime.getPlan().activeRules()) {
                // canExecute 自带生效时段门控与节拍补齐：时段外静默跳过，到点即出拍
                if (rule.canExecute(nowBiz)) {
                    due.add(rule);
                }
            }
            if (due.isEmpty()) {
                // 无到期规则也要提交一次：抽帧队列满退回等待的批次由协调器借此每 tick 重试认领
                coordinator.submitRequests(runtime, List.of(), now);
                continue;
            }
            // 先推进规则的下一触发时间再提交：执行失败不补跑，由控制面决定是否重新生成任务
            for (SamplingRule rule : due) {
                rule.markScheduled(now);
            }
            coordinator.submitRequests(runtime, due, now);
        }
    }
}
