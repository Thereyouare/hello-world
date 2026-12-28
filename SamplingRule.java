package plus.fire.frame.modules.longconn.domain.sampling;

import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

/**
 * 一条长连接抽帧任务对应的采样规则，承载单条任务的采样节拍、触发时间与帧号进度。
 *
 * <p>规则与任务一一对应，规则标识即任务号；同一设备下的多条规则以采集端启动时间为共同基准，
 * 各自按自身间隔对齐节拍，调度时把同一节拍到期的规则合并成一次取图。
 * 规则只保存任务、信封、算法清单、图片参数与调度进度，不持有视频会话，不负责线程管理与取图执行。</p>
 */
public class SamplingRule {

    private final String ruleId;
    private final String strategyId;
    private final FrameTask task;
    private final TaskEnvelope envelope;
    private final List<AlgorithmSpec> algorithms;
    private final FrameProfile frameProfile;
    private final int intervalSeconds;
    private final int rebuildIntervalSeconds;
    private final LocalDateTime createdAt;
    private LocalDateTime nextTriggerAt;
    private LocalDateTime lastScheduledAt;
    private int frameNo;
    private volatile RuleStatus status = RuleStatus.ACTIVE;

    /**
     * 【方法职责】
     * 根据任务快照与采样间隔创建一条采样规则，计算首次触发时间并初始化帧号与状态。
     *
     * <p>【业务行为】
     * 以任务号作为规则标识，策略标识缺失时保持 null，算法清单缺失时归一为空清单；
     * 从任务构造图片参数快照，记录创建时刻，并按采集端启动时间基准计算严格晚于创建时刻的首次触发时间。
     *
     * <p>【前置条件】
     * 任务对象必须非空且已带任务号；调用方须保证抽帧间隔与重建间隔为正数，
     * 首次触发计算依赖间隔为正数；本方法不校验间隔、任务号与设备编码。
     *
     * <p>【后置条件】
     * 规则状态为 ACTIVE、帧号为 0、上次调度时间为 null，首次触发时间落在启动基准加整数倍间隔的节拍上；
     * 算法清单非空时保存调用方传入的列表引用，不做防御性复制。
     *
     * <p>【异常语义】
     * 任务对象为 null 时读取任务号抛出 NullPointerException；
     * 间隔为 0 且当前时间晚于启动基准时，首次触发计算抛出 ArithmeticException；无受检异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：仅初始化新建规则对象自身的字段；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只构造规则数据，不登记到采样计划、不建立视频会话、不派发取图。
     *
     * @param task                    规则对应的任务快照，必填且任务号不能为空
     * @param envelope                任务信封，可为 null，原样保存
     * @param algorithms              算法清单，可为 null；为 null 时使用空清单，非 null 时按传入引用保存
     * @param intervalSeconds         抽帧间隔（秒），调用方须保证为正数，本方法不校验
     * @param rebuildIntervalSeconds  会话重建间隔（秒），调用方须保证为正数，本方法不校验
     * @param startupBaseMillis       采集端启动时刻的毫秒时间戳，作为同一设备所有规则的共同节拍基准
     */
    public SamplingRule(FrameTask task, TaskEnvelope envelope, List<AlgorithmSpec> algorithms,
                        int intervalSeconds, int rebuildIntervalSeconds, long startupBaseMillis) {
        this.ruleId = task.getTaskNo();
        // 策略标识仅用于展示与排查，任务未携带策略时保持 null，不拼空字符串。
        this.strategyId = task.getStrategyId() == null ? null : String.valueOf(task.getStrategyId());
        this.task = task;
        this.envelope = envelope;
        // 算法清单缺失时归一为空清单，避免后续识别阶段反复判空。
        this.algorithms = algorithms == null ? List.of() : algorithms;
        this.frameProfile = FrameProfile.from(task);
        this.intervalSeconds = intervalSeconds;
        this.rebuildIntervalSeconds = rebuildIntervalSeconds;
        this.createdAt = LocalDateTime.now();
        this.nextTriggerAt = firstTriggerAfter(startupBaseMillis, this.createdAt, intervalSeconds);
    }

    /**
     * 【方法职责】
     * 计算落在采集端启动基准网格上且严格晚于给定当前时刻的第一个触发时间。
     *
     * <p>【业务行为】
     * 以启动基准为原点、抽帧间隔为步长，取「基准 + k×间隔」中第一个晚于当前时刻的时间点；
     * 当前时刻不晚于基准时取第 1 个间隔点，否则按已过间隔数取下一点。
     * 统一使用 JVM 默认时区把毫秒时间戳转换为本地时间。
     *
     * <p>【前置条件】
     * 调用方须保证抽帧间隔为正数，当前时刻非空；本方法不校验这些条件。
     *
     * <p>【后置条件】
     * 返回的触发时间严格晚于当前时刻，且位于启动基准的整数倍间隔网格上；
     * 不修改任何外部状态。
     *
     * <p>【异常语义】
     * 当前时刻为 null 时访问时区转换抛出 NullPointerException；
     * 间隔为 0 且当前时刻晚于基准时整数除法抛出 ArithmeticException；无受检异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只做时间对齐计算，不写回规则触发时间，也不判断任务是否应当执行。
     *
     * @param startupBaseMillis 采集端启动时刻的毫秒时间戳，必须非负且与当前时刻处于同一时间坐标
     * @param now               用于求下一个触发点的当前本地时间，必填且不能为 null
     * @param intervalSeconds   抽帧间隔（秒），必须为正数
     * @return 严格晚于 now 的第一个对齐触发时间
     */
    private static LocalDateTime firstTriggerAfter(long startupBaseMillis, LocalDateTime now, int intervalSeconds) {
        long base = startupBaseMillis;
        long nowMs = now.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        long step = intervalSeconds * 1000L;
        // 基准时刻本身不作为触发点，从基准后的第一个间隔起算，保证首次触发晚于当前。
        long k = nowMs <= base ? 1 : ((nowMs - base) / step + 1);
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(base + k * step), ZoneId.systemDefault());
    }

    /**
     * 【方法职责】
     * 在触发时间已过期时按抽帧间隔把下次触发时间推进到严格晚于当前的第一个节拍点。
     *
     * <p>【业务行为】
     * 只要下次触发时间不晚于当前时刻，就按固定间隔逐周期向后推进，
     * 直到得到严格晚于当前时刻的时间；过期节拍直接跳过，不做补跑。
     *
     * <p>【前置条件】
     * 调用方须保证抽帧间隔为正数，当前时刻非空；本方法不校验这些条件，
     * 间隔非正且触发时间已过期时循环无法结束。
     *
     * <p>【后置条件】
     * 下次触发时间严格晚于传入时刻，且相对原触发时间推进了整数倍间隔；
     * 上次调度时间与规则状态保持不变。
     *
     * <p>【异常语义】
     * 当前时刻为 null 时时间比较抛出 NullPointerException；无受检异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：规则的下次触发时间发生变化；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只推进触发时间，不记录上次调度时间，也不触发执行派发或失败补偿。
     *
     * @param now 当前时刻，必填且不能为 null；推进结果保证严格晚于该时刻
     */
    public void advancePast(LocalDateTime now) {
        long stepMs = intervalSeconds * 1000L;
        // 过期节拍直接跳过、只对齐到下一个节拍点，避免设备阻塞后集中补跑造成取图风暴。
        while (!nextTriggerAt.isAfter(now)) {
            nextTriggerAt = nextTriggerAt.plusNanos(stepMs * 1_000_000L);
        }
    }

    /**
     * 【方法职责】
     * 读取规则标识。
     *
     * <p>【业务行为】
     * 直接返回创建时取自任务号的值。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 规则标识，等于任务号，永不为 null
     */
    public String getRuleId() {
        return ruleId;
    }

    /**
     * 【方法职责】
     * 读取规则对应任务的任务号。
     *
     * <p>【业务行为】
     * 直接从所持有的任务快照读取任务号。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 任务号，永不为 null
     */
    public String getTaskNo() {
        return task.getTaskNo();
    }

    /**
     * 【方法职责】
     * 读取规则对应任务的策略标识。
     *
     * <p>【业务行为】
     * 返回任务策略标识的字符串形式；任务未携带策略时返回 null。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问，策略标识不参与本类调度计算。
     *
     * @return 策略标识字符串；任务未携带策略时为 null
     */
    public String getStrategyId() {
        return strategyId;
    }

    /**
     * 【方法职责】
     * 读取规则对应任务的任务主键。
     *
     * <p>【业务行为】
     * 直接从所持有的任务快照读取主键。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 任务主键，任务未落库时可能为 null
     */
    public Long getTaskId() {
        return task.getId();
    }

    /**
     * 【方法职责】
     * 读取规则对应任务的设备编码。
     *
     * <p>【业务行为】
     * 直接从所持有的任务快照读取设备编码。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 设备编码，永不为 null
     */
    public String getDeviceCode() {
        return task.getDeviceCode();
    }

    /**
     * 【方法职责】
     * 读取规则持有的任务快照。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的任务对象引用，不做复制。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问；调用方修改返回的任务对象会影响本规则与同源执行快照，
     * 本方法不保证返回对象不可变。
     *
     * @return 任务快照引用，永不为 null
     */
    public FrameTask getTask() {
        return task;
    }

    /**
     * 【方法职责】
     * 读取规则持有的任务信封。
     *
     * <p>【业务行为】
     * 直接返回构造时传入的信封引用，可能为 null。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 任务信封；创建时未传入则为 null
     */
    public TaskEnvelope getEnvelope() {
        return envelope;
    }

    /**
     * 【方法职责】
     * 读取规则的算法清单。
     *
     * <p>【业务行为】
     * 返回构造时归一后的清单引用：入参为 null 时是空清单，否则为调用方传入的列表本身。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问；本类不复制清单，调用方修改底层列表会影响本规则。
     *
     * @return 算法清单引用，永不为 null；空清单表示只抽帧不识别
     */
    public List<AlgorithmSpec> getAlgorithms() {
        return algorithms;
    }

    /**
     * 【方法职责】
     * 读取规则创建时固化的图片参数快照。
     *
     * <p>【业务行为】
     * 直接返回构造时由任务生成的图片参数记录。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问，不反映任务对象创建后的图片参数变化。
     *
     * @return 图片参数快照，永不为 null
     */
    public FrameProfile getFrameProfile() {
        return frameProfile;
    }

    /**
     * 【方法职责】
     * 读取规则的抽帧间隔。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的间隔秒数。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 抽帧间隔（秒），由构造时入参决定
     */
    public int getIntervalSeconds() {
        return intervalSeconds;
    }

    /**
     * 【方法职责】
     * 读取规则要求的会话重建间隔。
     *
     * <p>【业务行为】
     * 直接返回构造时保存的重建间隔秒数。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问，不触发重建。
     *
     * @return 会话重建间隔（秒），由构造时入参决定
     */
    public int getRebuildIntervalSeconds() {
        return rebuildIntervalSeconds;
    }

    /**
     * 【方法职责】
     * 读取规则创建时间。
     *
     * <p>【业务行为】
     * 直接返回构造时记录的本地时间。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 规则创建时刻，永不为 null
     */
    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    /**
     * 【方法职责】
     * 读取规则的下次触发时间。
     *
     * <p>【业务行为】
     * 直接返回当前保存的下次触发本地时间。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问，不判断是否已到期。
     *
     * @return 下次触发时间，永不为 null
     */
    public LocalDateTime getNextTriggerAt() {
        return nextTriggerAt;
    }

    /**
     * 【方法职责】
     * 直接设置规则的下次触发时间。
     *
     * <p>【业务行为】
     * 以传入时间覆盖当前下次触发时间，不做节拍对齐或时间先后校验。
     *
     * <p>【前置条件】
     * 调用方须传入非空的合法时间；本方法不校验。
     *
     * <p>【后置条件】
     * 下次触发时间变为传入值，其余字段保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常；传入 null 时下次触发时间被置为 null，后续时间比较会失败。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：规则的下次触发时间发生变化；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只写字段，不推进节拍、不修改上次调度时间与规则状态。
     *
     * @param nextTriggerAt 新的下次触发时间，必填且不能为 null
     */
    public void setNextTriggerAt(LocalDateTime nextTriggerAt) {
        this.nextTriggerAt = nextTriggerAt;
    }

    /**
     * 【方法职责】
     * 读取规则上次被调度的时刻。
     *
     * <p>【业务行为】
     * 直接返回上次调度时间，尚未调度过时为 null。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 上次调度时刻；尚未调度过时为 null
     */
    public LocalDateTime getLastScheduledAt() {
        return lastScheduledAt;
    }

    /**
     * 【方法职责】
     * 记录规则最近一次被调度的时刻。
     *
     * <p>【业务行为】
     * 以传入时间覆盖上次调度时间，不做合法性校验。
     *
     * <p>【前置条件】
     * 调用方传入非空调度时间；本方法不校验。
     *
     * <p>【后置条件】
     * 上次调度时间变为传入值，其余字段保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常；传入 null 时上次调度时间被置为 null。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：规则的上次调度时间发生变化；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只记录时间，不推进下次触发时间，也不修改规则状态。
     *
     * @param lastScheduledAt 最近一次调度时刻，必填且不能为 null
     */
    public void setLastScheduledAt(LocalDateTime lastScheduledAt) {
        this.lastScheduledAt = lastScheduledAt;
    }

    /**
     * 【方法职责】
     * 读取规则已成功产出的帧号。
     *
     * <p>【业务行为】
     * 直接返回当前帧号整数，初始为 0。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 当前帧号，初始为 0，每成功产出一帧后加 1
     */
    public int getFrameNo() {
        return frameNo;
    }

    /**
     * 【方法职责】
     * 在成功产出并交付一帧后递增该任务的帧号，并返回递增后的值。
     *
     * <p>【业务行为】
     * 对帧号做前置自增；帧号按任务独立计数，初始为 0，每成功一帧加 1。
     * 字段不是原子变量，本方法不提供并发保护。
     *
     * <p>【前置条件】
     * 调用方应仅在帧记录成功写入后调用，并保证对同一规则的调用串行执行；
     * 本方法不校验调用时机，也不处理写入失败的回退。
     *
     * <p>【后置条件】
     * 帧号变为原值加 1，方法返回新值。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：规则的帧号发生变化；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只推进内存帧号，不生成文件名、不写记录、不调用算法。
     *
     * @return 自增后的帧号，从 1 开始
     */
    public int incrementFrameNo() {
        return ++frameNo;
    }

    /**
     * 【方法职责】
     * 判断规则当前是否处于生效状态。
     *
     * <p>【业务行为】
     * 以状态是否等于 ACTIVE 作为判断结果。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只判断状态，不判断是否已到期。
     *
     * @return 状态为 ACTIVE 时返回 true，否则返回 false
     */
    public boolean isActive() {
        return status == RuleStatus.ACTIVE;
    }

    /**
     * 【方法职责】
     * 读取规则当前状态。
     *
     * <p>【业务行为】
     * 直接返回 volatile 状态的当前值。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问。
     *
     * @return 规则状态，初值为 ACTIVE，永不为 null
     */
    public RuleStatus getStatus() {
        return status;
    }

    /**
     * 【方法职责】
     * 将被替换的规则置为禁用态，使其不再参与到期调度。
     *
     * <p>【业务行为】
     * 直接把状态置为 DISABLED；不清除触发时间与帧号，也不从采样计划中移除该规则。
     *
     * <p>【前置条件】
     * 调用方通常在计划写入同标识新规则后对返回的旧规则调用本方法；本方法不校验调用方。
     *
     * <p>【后置条件】
     * 规则状态为 DISABLED，其余字段保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：规则状态变为 DISABLED；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只改状态，不摘除计划表项、不停止在途执行、不关闭会话。
     */
    public void deactivate() {
        this.status = RuleStatus.DISABLED;
    }

    /**
     * 【方法职责】
     * 将规则置为已移除态，表示其不再属于采样计划。
     *
     * <p>【业务行为】
     * 直接把状态置为 REMOVED；不清除触发时间与帧号，也不再参与调度。
     *
     * <p>【前置条件】
     * 调用方通常在计划摘除规则后调用本方法；本方法不校验调用方，也不要求规则仍在计划中。
     *
     * <p>【后置条件】
     * 规则状态为 REMOVED，其余字段保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：规则状态变为 REMOVED；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只改状态，不从采样计划摘除表项，也不负责回收设备运行实例或关闭视频会话。
     */
    public void remove() {
        this.status = RuleStatus.REMOVED;
    }
}
