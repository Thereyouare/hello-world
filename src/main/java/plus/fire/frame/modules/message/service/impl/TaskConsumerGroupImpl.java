package plus.fire.frame.modules.message.service.impl;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.capture.service.TaskDispatchService;
import plus.fire.frame.modules.message.service.KafkaSubscriber;
import plus.fire.frame.modules.message.service.OffsetReporter;
import plus.fire.frame.modules.message.service.TaskConsumerGroup;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.ConsumerControl;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 任务消息消费线程组——数据采集面的<b>任务入口</b>。
 *
 * <h2>在整条业务链里的位置</h2>
 * <pre>
 * 控制面 决定抽谁 → 写 b_frame_task + 投 K1 frame-task
 *                                   ↓
 *   本类：poll 分工区 → 校验报文 → 交 TaskDispatchService 干 → 按分区提交位点
 *                                   ↓
 *        TaskServiceImpl：取参数 → 抽帧/复用 → 落盘 → 调算法 → 写记录 → 回写 b_frame_task
 * </pre>
 * 执行端只做「执行」，不做决策：抽哪个设备、抽几帧、调什么算法，全部来自控制面写进任务行的快照。
 *
 * <h2>线程模型</h2>
 * <p>没有订阅清单时不启动；有清单就按 {@code b_frame_node.max_concurrency} 起 N 条
 * {@code frame-task-consumer-i} 线程，每线程一个独立 {@link Consumer}
 * （同一消费组、各自 poll 自己分到的分区）。一个线程同一时刻只执行一条任务，
 * 任务做完立刻按分区提交自己的位点——慢分区只拖住它自己，不会被别的分区连坐。</p>
 *
 * <h2>位点与配额</h2>
 * <p>位点是手动提交：一条处理完才把 ({@code partition}, {@code offset+1}) 记进本批 offsets，
 * 整批处理完统一 {@code commitSync}。中途停下来时只提交已完成部分，剩下的靠 Kafka 重投，
 * 进程内不会丢消息。配额由 {@link #awaitSlot} 在拉取前拦：在途数顶到配额就先 pause，
 * 继续 poll 保心跳，降下来再 resume。</p>
 *
 * <h2>与其它三个类的关系</h2>
 * <ul>
 *   <li>{@link TaskDispatchService}：一条已解析信封的领取、执行、回写 b_mq_message 与发 K2；</li>
 *   <li>{@link OffsetReporter}：把各分区位点与积压写进 {@code b_node_topic_sub}；</li>
 *   <li>{@link SubscriptionManager}：订阅清单的唯一起源，变化时回调 {@link #refresh()}。</li>
 * </ul>
 */
@Slf4j
@Component
public class TaskConsumerGroupImpl implements TaskConsumerGroup {

    /** 停机时等消费线程退出的上限：超过就交给 Kafka 重投，不能把停机拖成卡死 */
    private static final long THREAD_JOIN_MILLIS = 5000L;

    /** 停机时等在途任务跑完的上限 */
    private static final long IN_FLIGHT_MILLIS = 60_000L;

    /** 配额满时 pause 后每轮 poll 的时长：只用来维持心跳，不指望拉到消息 */
    private static final Duration PAUSE_POLL = Duration.ofMillis(200);

    /** 脏报文日志预览长度：够定位问题，又不至于把信封内容（含密钥）整条写进日志 */
    private static final int PREVIEW_LENGTH = 32;

    /** 正常拉取的 poll 时长 */
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);

    private final NodeRuntime nodeRuntime;
    private final SubscriptionManager subscriptions;
    private final KafkaSubscriber subscriber;
    private final TaskDispatchService dispatch;
    private final OffsetReporter offsetReporter;

    /** 消费线程数取 nodeRuntime.effectiveConsumerCount()，随 b_frame_node.max_concurrency 变化 */
    private volatile int consumerCount;
    private final List<Poller> pollers = new CopyOnWriteArrayList<>();
    private volatile boolean active = false;
    private volatile String currentTopics = "";
    private volatile long lastPollAt = 0L;
    private final long startedAt = System.currentTimeMillis();
    /** 消费线程重建次数（poll 异常后重建消费者，不退出线程） */
    private final AtomicInteger reconnectAttempts = new AtomicInteger();
    private volatile String lastReconnectAt = "";
    private volatile String lastConsumerError = "";

    public TaskConsumerGroupImpl(NodeRuntime nodeRuntime,
                             SubscriptionManager subscriptions,
                             KafkaSubscriber subscriber,
                             TaskDispatchService dispatch,
                             OffsetReporter offsetReporter) {
        this.nodeRuntime = nodeRuntime;
        this.subscriptions = subscriptions;
        this.subscriber = subscriber;
        this.dispatch = dispatch;
        this.offsetReporter = offsetReporter;
        this.consumerCount = nodeRuntime.effectiveConsumerCount();
        // 清单变化即刻重拉：等下一拍心跳再重拉，新 Topic 上的任务会空转一段时间没人消费
        subscriptions.onChanged(this::refresh);
    }

    @Override
    public boolean isActive() {
        return active;
    }

    @Override
    public long consumedTotal() {
        return dispatch.consumedTotal();
    }

    @Override
    public long failedTotal() {
        // 脏报文（解析失败）不写消息行、库里无痕，不再计入失败数——failedTotal 只看库统计（node_id 归属）
        return dispatch.failedTotal();
    }

    @Override
    public long lastPollAt() {
        return lastPollAt;
    }

    /** 当前实际在跑的消费线程数，心跳据此判断要不要按库值重拉 */
    public int consumerCount() {
        return consumerCount;
    }

    public Map<String, Object> stats() {
        Map<String, Object> map = new HashMap<>();
        map.put("active", active);
        map.put("topics", currentTopics);
        map.put("consumerGroup", subscriptions.consumerGroup());
        map.put("consumerThreads", consumerCount);
        map.put("runningTasks", nodeRuntime.runningTasks());
        map.put("effectiveConcurrency", nodeRuntime.effectiveConcurrency());
        map.put("consumedTotal", consumedTotal());
        map.put("failedTotal", failedTotal());
        map.put("uptimeSeconds", (System.currentTimeMillis() - startedAt) / 1000);
        map.put("lastPollAt", lastPollAt);
        map.put("reconnectAttempts", reconnectAttempts.get());
        map.put("lastReconnectAt", lastReconnectAt);
        map.put("lastConsumerError", lastConsumerError);
        return map;
    }

    /** 过载保护触发时由运行态回调：停止订阅，在途任务跑完即退出（不阻塞心跳线程） */
    @PostConstruct
    void registerOverloadListener() {
        nodeRuntime.addOverloadListener(fused -> {
            if (fused) {
                stopSubscribing("过载保护：达到熔断阈值");
            }
        });
    }

    /**
     * 停止订阅：给所有消费线程打停止标记，不再拉新消息；正在执行的这一条会跑完再退出。
     *
     * <p>不 join、不阻塞调用方：本方法是在心跳/自保评估线程里被回调的，等线程退出会把心跳拖住。</p>
     */
    public synchronized void stopSubscribing(String reason) {
        if (!active) {
            return;
        }
        active = false;
        for (Poller poller : pollers) {
            poller.stopped = true;
        }
        log.warn("过载保护：停止订阅 {}（{}），等当前任务执行完再退出", currentTopics, reason);
    }

    /** 按当前订阅清单保证消费线程在跑；清单为空时停掉 */
    @Override
    public synchronized void refresh() {
        List<String> topics = subscriptions.topics();
        if (topics.isEmpty()) {
            if (active) {
                log.warn("订阅清单为空，停止消费");
                shutdown(true);
            }
            return;
        }
        String key = String.join(",", topics);
        // 线程数跟着 b_frame_node.max_concurrency 走；库值变化后由心跳调 refresh() 即刻生效
        int target = nodeRuntime.effectiveConsumerCount();
        if (active && key.equals(currentTopics) && target == consumerCount) {
            if (hasLiveThread()) {
                return;
            }
            // 过载保护/停机把上一批线程停了，active 还挂着：清掉死线程后重新拉起
            log.info("上一批消费线程已全部退出，重新拉起消费者");
            pollers.removeIf(poller -> poller.thread == null || !poller.thread.isAlive());
        } else if (active && target != consumerCount) {
            log.info("消费线程数变化 {} -> {}（b_frame_node.max_concurrency），重启消费者", consumerCount, target);
            shutdown(true);
        } else if (active && !key.equals(currentTopics)) {
            log.info("订阅清单变化 {} -> {}，重启消费者", currentTopics, key);
            shutdown(true);
        }
        consumerCount = target;
        start(topics, key);
    }

    /**
     * 启动/重启消费线程，数目取当前 {@code consumerCount}。
     *
     * <p>{@link #refresh()} 已经保证「清单与线程数都没变」的情况不会走到这里；
     * 每次 start 都新建 {@link Poller}（而不是复用），是因为旧线程可能还在收尾，
     * 共用一个停止标记会让旧线程在新一轮里"复活"、和新线程抢同一个分区。</p>
     */
    private void start(List<String> topics, String key) {
        currentTopics = key;
        active = true;
        for (int i = 1; i <= consumerCount; i++) {
            String threadName = "frame-task-consumer-" + i;
            Poller poller = new Poller();
            Thread thread = new Thread(() -> loop(topics, threadName, poller), threadName);
            thread.setDaemon(true);
            poller.thread = thread;
            pollers.add(poller);
            thread.start();
        }
        log.info("消费者已启动 topics={} group={} 消费者线程={}（每线程一个独立 consumer，按分区各自提交位点）",
                topics, subscriptions.consumerGroup(), consumerCount);
    }

    /** 停止消费；waitInFlight=true 时等在途任务最多 60 秒 */
    @Override
    public synchronized void shutdown(boolean waitInFlight) {
        active = false;
        // 先标记再 join：每个 Poller 有自己的停止标记，重建消费者时新建的 Poller 不会被上一代误停
        for (Poller poller : pollers) {
            poller.stopped = true;
        }
        long deadline = System.currentTimeMillis() + THREAD_JOIN_MILLIS;
        for (Poller poller : pollers) {
            long wait = deadline - System.currentTimeMillis();
            if (wait <= 0) {
                break;
            }
            try {
                poller.thread.join(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (!pollers.isEmpty()) {
            log.info("已请求停止 {} 个消费线程（仍有 {} 个未退出）", pollers.size(), aliveThreads());
        }
        pollers.clear();
        if (waitInFlight) {
            awaitIdle(IN_FLIGHT_MILLIS);
        }
    }

    /** 等在途任务跑完，最多 {@code millis} 毫秒；超时只告警，不阻塞停机 */
    public void awaitIdle(long millis) {
        long deadline = System.currentTimeMillis() + millis;
        while (nodeRuntime.runningTasks() > 0 && System.currentTimeMillis() < deadline) {
            sleep(200L);
        }
        if (nodeRuntime.runningTasks() > 0) {
            log.warn("优雅停机超时，仍有 {} 个在途任务", nodeRuntime.runningTasks());
        }
    }

    /** 统计还活着的消费线程数：用于 shutdown 日志与"过期代"判断 */
    private int aliveThreads() {
        int alive = 0;
        for (Poller poller : pollers) {
            if (poller.thread != null && poller.thread.isAlive()) {
                alive++;
            }
        }
        return alive;
    }

    /** 上一次启动的线程是否还有活着的；全死光说明被过载/停机停掉了，refresh() 要重新拉起 */
    private boolean hasLiveThread() {
        return aliveThreads() > 0;
    }

    /** 一个消费者线程的停止标记；按「代」隔离，避免旧线程在重启后被运行态的旧值复活 */
    private static final class Poller {
        private volatile boolean stopped = false;
        private volatile Thread thread;
    }

    /** 一个消费者线程：自带独立 consumer，挂了就重建；停机/控制面要求停/过载保护才退出 */
    private void loop(List<String> topics, String threadName, Poller poller) {
        while (!poller.stopped && nodeRuntime.canConsume()) {
            try (Consumer<String, String> consumer = subscriber.createConsumer(subscriptions.consumerGroup(),
                    subscriptions.bootstrapServers(), threadName)) {
                consumer.subscribe(topics);
                log.info("{} 已订阅 {}（组 {}）", threadName, topics, subscriptions.consumerGroup());
                pollUntilEnd(consumer, poller);
            } catch (WakeupException e) {
                if (!nodeRuntime.mustStopConsumer()) {
                    reconnect(topics, threadName, e.toString(), 0L);
                }
                e.printStackTrace();
            } catch (Exception e) {
                // 一次 poll 异常不能永久退出消费线程；只要不是停机/控制面全停，就重建消费者继续干
                if (!nodeRuntime.mustStopConsumer()) {
                    reconnect(topics, threadName, e.toString(), 5000L);
                } else {
                    log.warn("{} 退出：{}", threadName, e.toString());
                }
                e.printStackTrace();
            }
        }
        log.info("{} 已结束 topics={}", threadName, topics);
    }

    /** 单线程消费循环：poll 一页 → 逐条同步执行 → 按分区提交本批已完成的位点 */
    private void pollUntilEnd(Consumer<String, String> consumer, Poller poller) {
        while (!poller.stopped && nodeRuntime.canConsume()) {
            awaitSlot(consumer, poller);
            ConsumerRecords<String, String> records = consumer.poll(POLL_TIMEOUT);
            if (records.isEmpty()) {
                // 空页不回写积压报表：空闲期周期上报只会让 upsert 日志淹没真正的业务写库痕迹，
                // 排障时按日志找问题时反被干扰；代价是配额暂停/长期空闲期间 lag 停留在最后一批的旧值
                continue;
            }
            // lastPollAt 只在真正拉到消息时更新，/control/ping 据此判断消费者是不是已经空转
            lastPollAt = System.currentTimeMillis();
            boolean finished = process(consumer, records, poller);
            offsetReporter.reportIfDue(consumer, true);
            if (!finished) {
                return;
            }
        }
    }

    /**
     * 配额已满时先暂停拉取再执行：pause 后继续 poll 保持心跳与 max.poll.interval，
     * 等到在途数降到配额以下再 resume，避免线程数超过控制面配额。
     */
    private void awaitSlot(Consumer<String, String> consumer, Poller poller) {
        if (nodeRuntime.runningTasks() < nodeRuntime.effectiveConcurrency()) {
            return;
        }
        if (consumer.assignment().isEmpty()) {
            // 还没分到分区时无法 pause，直接返回；此时最多让这一条越过配额，避免 poll 出来的记录被丢弃
            return;
        }
        try {
            while (!poller.stopped && !nodeRuntime.mustStopConsumer() && nodeRuntime.canConsume()
                    && nodeRuntime.runningTasks() >= nodeRuntime.effectiveConcurrency()) {
                // 每轮重新 pause：等待期间若发生 rebalance，新分到的分区也要一起暂停
                consumer.pause(consumer.assignment());
                consumer.poll(PAUSE_POLL);
            }
        } finally {
            if (!poller.stopped && !consumer.assignment().isEmpty()) {
                consumer.resume(consumer.assignment());
            }
        }
    }

    /**
     * 逐条同步执行这一页记录，每处理完一条就累计该分区的位点，整批结束后一起提交。
     *
     * <p>返回 false 表示中途停下（停机/熔断），剩余记录不提交位点，
     * 消费者关闭后由 Kafka 从已提交位点重投——不会在进程内丢失。</p>
     */
    private boolean process(Consumer<String, String> consumer, ConsumerRecords<String, String> records,
                            Poller poller) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (ConsumerRecord<String, String> record : records) {
            if (poller.stopped || nodeRuntime.mustStopConsumer() || !nodeRuntime.canConsume()) {
                commit(consumer, offsets);
                return false;
            }
            // dispatch 的业务链异常在它内部兜底，但 claim 与兜底写库失败会向上抛
            // （见 TaskDispatchService#handle 异常语义）：当前这里没有额外保护，
            // 写库抖动时异常会打穿本循环、消费线程终止——已知风险，是否加固待业务裁定
            TaskEnvelope envelope = parse(record);
            if (envelope != null) {
                dispatch.handle(envelope);
            }
            TopicPartition partition = new TopicPartition(record.topic(), record.partition());
            OffsetAndMetadata next = new OffsetAndMetadata(record.offset() + 1);
            offsets.merge(partition, next, (a, b) -> a.offset() >= b.offset() ? a : b);
        }
        commit(consumer, offsets);
        return true;
    }

    /**
     * 校验一条报文：体积、反序列化、必填字段。
     *
     * <p>这三类脏数据重投也还是坏消息，所以记日志后放过（位点照常提交），
     * 不进入业务执行；脏报文不写消息行、库里无痕，因此不计入任何累计数。
     * 原文不打，只打前 32 字符预览——够判断是哪种脏数据，又不泄露信封里的密钥。</p>
     *
     * @return 解析成功的信封；脏数据返回 null
     */
    TaskEnvelope parse(ConsumerRecord<String, String> record) {
        String raw = record.value();
        log.debug("收到消息 partition={} offset={} size={}", record.partition(), record.offset(),
                raw == null ? 0 : raw.length());
        if (raw == null || raw.length() > FrameConstants.MAX_ENVELOPE_LENGTH) {
            log.warn("消息体积超限或为空，已跳过：partition={} offset={} size={}",
                    record.partition(), record.offset(), raw == null ? 0 : raw.length());
            return null;
        }
        TaskEnvelope envelope;
        try {
            envelope = KafkaSubscriber.parseEnvelope(raw);
        } catch (Exception e) {
            log.warn("消息反序列化失败，已跳过：partition={} offset={} 原因={} 预览={}",
                    record.partition(), record.offset(), e.getMessage(), preview(raw));
            return null;
        }
        if (envelope == null || envelope.getTaskNo() == null) {
            log.warn("信封缺 taskNo，已跳过：partition={} offset={} 预览={}",
                    record.partition(), record.offset(), preview(raw));
            return null;
        }
        return envelope;
    }

    /** 报文预览：只取前 32 个字符，够区分 JSON 还是乱码、缺哪个字段开头 */
    private static String preview(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.length() <= PREVIEW_LENGTH ? raw : raw.substring(0, PREVIEW_LENGTH) + "…";
    }

    /**
     * 只提交"已完成"的分区位点。
     *
     * <p>提交失败由 Kafka 重投，重复执行会被幂等判定挡住，所以这里只记日志、不中断消费线程。</p>
     */
    private void commit(Consumer<String, String> consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
        if (offsets.isEmpty()) {
            return;
        }
        try {
            consumer.commitSync(offsets, Duration.ofSeconds(5));
            log.debug("已提交位点 {} 个分区：{}", offsets.size(), offsets);
        } catch (Exception e) {
            log.warn("位点提交失败（本批可能被重投，由幂等判定挡住重复执行）：{}", e.getMessage());
        }
    }

    /** 重建消费者前记一笔，便于 /control/ping 与日志判断是不是 Kafka 在抖 */
    private void reconnect(List<String> topics, String threadName, String error, long backoffMs) {
        int attempt = reconnectAttempts.incrementAndGet();
        lastConsumerError = error;
        lastReconnectAt = LocalDateTime.now().toString();
        log.warn("{} Kafka 消费异常，第 {} 次重建消费者（{}ms 后）：topics={} 原因={}",
                threadName, attempt, backoffMs, topics, error);
        if (backoffMs > 0) {
            sleep(backoffMs);
        }
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
