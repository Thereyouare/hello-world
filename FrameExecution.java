package plus.fire.frame.modules.longconn.domain.sampling;

import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

/**
 * 一次帧执行：同一设备、同一节拍到期的多条规则合并成一次取图，并记录该次执行的版本与结果状态。
 *
 * <p>执行在创建时捕获计划配置版本与各条规则的快照，执行过程中的规则增删不会改变该次执行的入参；
 * 实际写记录前仍按规则当前状态过滤，已被移除或替换的规则不再产出记录。
 * 本类只承载执行数据与状态，不执行取图、编码、落盘与写库，这些动作由执行处理侧完成。</p>
 */
public class FrameExecution {

    private final String executionId;
    private final String deviceCode;
    private final String planId;
    private final int configVersion;
    private final LocalDateTime scheduledAt;
    /** 按抽帧间隔升序、同间隔按规则号排序；第一条为最密集规则，决定图片参数 */
    private final List<RuleSnapshot> rules;
    private volatile int sessionGeneration;
    private volatile ExecutionStatus status = ExecutionStatus.CREATED;
    private volatile long beganAtNanos;
    private volatile String failReason;

    /**
     * 【方法职责】
     * 创建一次帧执行的内部对象，生成唯一执行标识并保存设备、计划版本、调度时刻与规则快照。
     *
     * <p>【业务行为】
     * 生成随机执行标识，拷贝设备编码、计划标识、配置版本与计划调度时刻，
     * 规则列表通过不可变拷贝保存，避免调用方后续修改列表影响该次执行。
     *
     * <p>【前置条件】
     * 调用方须保证设备编码、计划标识与调度时刻非空，规则列表非空且不含 null 元素；
     * 本方法不校验这些条件，也不校验规则是否已按间隔排序。
     *
     * <p>【后置条件】
     * 创建成功时执行状态为 CREATED、失败原因为 null、会话代次为 0、开始计时为 0；
     * 规则列表为传入列表的不可变副本。
     *
     * <p>【异常语义】
     * 规则列表为 null 或含 null 元素时，不可变拷贝抛出 NullPointerException；无受检异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：仅初始化新建对象自身的字段；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法是内部构造入口，不登记执行、不派发任务、不写库，也不建立视频会话。
     *
     * @param deviceCode  设备编码，必填
     * @param planId      采样计划标识，必填
     * @param configVersion 创建执行时计划配置版本，用于后续比对是否已过期
     * @param scheduledAt 计划调度时刻，必填，用于记录本批节拍的触发时间
     * @param rules       本批到期规则的快照列表，必填且元素不能为 null；调用方需保证已按间隔排序
     */
    private FrameExecution(String deviceCode, String planId, int configVersion, LocalDateTime scheduledAt,
                           List<RuleSnapshot> rules) {
        this.executionId = UUID.randomUUID().toString();
        this.deviceCode = deviceCode;
        this.planId = planId;
        this.configVersion = configVersion;
        this.scheduledAt = scheduledAt;
        this.rules = List.copyOf(rules);
    }

    /**
     * 【方法职责】
     * 根据采样计划与一批到期规则构造帧执行对象，并固化规则快照。
     *
     * <p>【业务行为】
     * 把每条到期规则转为不可变快照（规则标识、任务、信封、算法清单与图片参数），
     * 同时记录计划当前的设备编码、计划标识与配置版本；不改变规则自身状态，也不排序入参。
     *
     * <p>【前置条件】
     * 调用方必须传入非空计划与非空的到期规则列表，且列表已按抽帧间隔升序排列
     * （后续 {@link #primaryFrameProfile()} 依赖首条规则为最密集规则）；本方法不校验。
     *
     * <p>【后置条件】
     * 返回状态为 CREATED 的执行对象，配置版本为调用时刻计划的版本；
     * 规则快照列表不可变，与传入规则对象后续变化解耦。
     *
     * <p>【异常语义】
     * 计划或规则列表为 null、或列表含 null 元素时抛出 NullPointerException；无受检异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只负责构造执行与快照，不提交执行队列、不设置会话代次、不派发取图，
     * 会话代次需由调用方另行设置。
     *
     * @param plan        提供设备编码、计划标识与当前配置版本的采样计划，必填且不能为 null
     * @param dueRules    本批到期的规则列表，必填且不能为 null，元素不能为 null；需已按间隔升序排列
     * @param scheduledAt 该次调度的时刻，必填，原样保存到执行对象
     * @return 新建的帧执行对象，状态为 CREATED，规则为快照的不可变副本
     */
    public static FrameExecution create(DeviceSamplingPlan plan, List<SamplingRule> dueRules, LocalDateTime scheduledAt) {
        List<RuleSnapshot> snapshots = dueRules.stream()
                .map(rule -> new RuleSnapshot(rule.getRuleId(), rule.getTask(), rule.getEnvelope(),
                        rule.getAlgorithms(), rule.getFrameProfile()))
                .toList();
        // 固化创建时刻的计划版本，后续执行侧据此判断配置是否已变更。
        return new FrameExecution(plan.getDeviceCode(), plan.getPlanId(), plan.getConfigVersion(),
                scheduledAt, snapshots);
    }

    /**
     * 【方法职责】
     * 取该次执行的首条规则（最密集规则）的图片参数作为统一取图参数。
     *
     * <p>【业务行为】
     * 读取规则快照列表第一条的图片参数快照并返回；该参数用于该次合并取图的编码。
     *
     * <p>【前置条件】
     * 执行必须由已排序且非空的到期规则列表创建；本方法不校验列表非空。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 规则快照列表为空时访问首条元素抛出 IndexOutOfBoundsException；无受检异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只返回参数快照，不校验参数取值，也不执行编码。
     *
     * @return 首条规则对应的图片参数快照，永不为 null
     */
    public FrameProfile primaryFrameProfile() {
        // 规则快照在创建时已按抽帧间隔升序排列，首条即最密集规则，其图片参数作为统一取图参数。
        return rules.get(0).frameProfile();
    }

    /**
     * 【方法职责】
     * 写入该次执行的状态，并在首次进入处理中时记录开始计时。
     *
     * <p>【业务行为】
     * 直接覆盖当前状态；当新状态为 PROCESSING 且尚未记录过开始计时时，
     * 以单调时钟记录开始纳秒时间，重复标记 PROCESSING 不覆盖首次计时。
     *
     * <p>【前置条件】
     * 调用方须保证状态迁移符合执行流程；本方法不校验迁移合法性，也不校验入参非空。
     *
     * <p>【后置条件】
     * 执行状态变为传入值；新状态为 PROCESSING 且此前未计时时开始计时被写入，
     * 其余情况下开始计时保持不变。
     *
     * <p>【异常语义】
     * 不主动抛出异常；传入 null 时状态会被置为 null，由调用方承担后果。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：执行状态、首次处理开始计时发生变化；
     * 外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只维护执行对象状态与计时，不触发取图、写库或失败原因记录。
     *
     * @param next 目标执行状态，必填且不能为 null；本方法不校验状态迁移顺序
     */
    public void markStatus(ExecutionStatus next) {
        this.status = next;
        // 仅在首次进入处理中时记录开始计时，重复标记不覆盖，保证耗时从真正开始处理算起。
        if (next == ExecutionStatus.PROCESSING && beganAtNanos == 0L) {
            beganAtNanos = System.nanoTime();
        }
    }

    /**
     * 【方法职责】
     * 读取该次执行的唯一标识。
     *
     * <p>【业务行为】
     * 直接返回创建时生成的随机标识。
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
     * @return 执行标识，UUID 字符串，永不为 null
     */
    public String getExecutionId() {
        return executionId;
    }

    /**
     * 【方法职责】
     * 读取该次执行所属的设备编码。
     *
     * <p>【业务行为】
     * 直接返回创建时从计划取得的设备编码。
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
        return deviceCode;
    }

    /**
     * 【方法职责】
     * 读取该次执行所属的采样计划标识。
     *
     * <p>【业务行为】
     * 直接返回创建时从计划取得的计划标识。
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
     * @return 计划标识，永不为 null
     */
    public String getPlanId() {
        return planId;
    }

    /**
     * 【方法职责】
     * 读取创建该次执行时捕获的计划配置版本。
     *
     * <p>【业务行为】
     * 直接返回构造时固化的版本号，用于执行侧比对计划当前版本。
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
     * 仅提供只读访问，不执行版本比对。
     *
     * @return 创建执行时的计划配置版本号
     */
    public int getConfigVersion() {
        return configVersion;
    }

    /**
     * 【方法职责】
     * 读取该次执行的计划调度时刻。
     *
     * <p>【业务行为】
     * 直接返回创建时传入的调度时刻。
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
     * @return 调度时刻，永不为 null
     */
    public LocalDateTime getScheduledAt() {
        return scheduledAt;
    }

    /**
     * 【方法职责】
     * 读取该次执行的规则快照列表。
     *
     * <p>【业务行为】
     * 返回创建时固化的不可变规则快照列表，顺序保持创建时传入的顺序。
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
     * 返回的列表不可增删，元素为创建时快照；本方法不校验规则当前是否仍生效。
     *
     * @return 不可变的规则快照列表，按创建时顺序排列，永不为 null
     */
    public List<RuleSnapshot> getRules() {
        return rules;
    }

    /**
     * 【方法职责】
     * 读取该次执行捕获的视频会话代次。
     *
     * <p>【业务行为】
     * 直接返回 volatile 字段的当前值；0 表示未设置代次。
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
     * 仅提供只读访问，不判断代次是否已过期。
     *
     * @return 会话代次，初值为 0
     */
    public int getSessionGeneration() {
        return sessionGeneration;
    }

    /**
     * 【方法职责】
     * 设置该次执行依据的视频会话代次。
     *
     * <p>【业务行为】
     * 直接写入 volatile 字段，用于执行前比对会话是否仍为同一代次。
     *
     * <p>【前置条件】
     * 调用方应在派发取图前通过会话管理取得当前代次并设置；本方法不校验取值范围。
     *
     * <p>【后置条件】
     * 会话代次变为传入值，其余执行字段保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：执行对象的会话代次发生变化；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只记录代次，不检查会话是否可用，也不触发重连。
     *
     * @param sessionGeneration 视频会话代次，0 表示未设置，正整数由会话管理分配
     */
    public void setSessionGeneration(int sessionGeneration) {
        this.sessionGeneration = sessionGeneration;
    }

    /**
     * 【方法职责】
     * 读取该次执行当前的状态。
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
     * @return 执行状态，初值为 CREATED；若曾被 markStatus 写入 null 则可能为 null
     */
    public ExecutionStatus getStatus() {
        return status;
    }

    /**
     * 【方法职责】
     * 读取该次执行首次进入处理中状态时的单调时钟纳秒时间。
     *
     * <p>【业务行为】
     * 直接返回计时字段；尚未进入 PROCESSING 时返回 0。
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
     * 仅提供只读访问，返回值为相对时间的纳秒计时基准，不是墙钟时间戳。
     *
     * @return 开始处理的纳秒时间；尚未开始处理时为 0
     */
    public long getBeganAtNanos() {
        return beganAtNanos;
    }

    /**
     * 【方法职责】
     * 读取该次执行的失败原因。
     *
     * <p>【业务行为】
     * 直接返回失败原因字段；未失败时为 null。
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
     * @return 失败原因文本，未记录失败时为 null
     */
    public String getFailReason() {
        return failReason;
    }

    /**
     * 【方法职责】
     * 将该次执行标记为失败并记录失败原因。
     *
     * <p>【业务行为】
     * 直接把状态置为 FAILED 并写入失败原因；不校验当前是否已是终态，
     * 也不补记开始处理时间，失败前已记录的状态与计时保持不变。
     *
     * <p>【前置条件】
     * 调用方须保证失败原因文本符合失败原因约定；本方法不校验其非空与长度。
     *
     * <p>【后置条件】
     * 执行状态为 FAILED，失败原因为传入文本；其余字段保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常；传入 null 时失败原因会被置为 null。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：执行状态与失败原因发生变化；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只记录失败结果，不负责把失败结果写库、写记录或通知外部。
     *
     * @param reason 失败原因文本，可为 null；本方法不校验格式与长度
     */
    public void markFailed(String reason) {
        this.status = ExecutionStatus.FAILED;
        this.failReason = reason;
    }

    /**
     * 执行时固化的单条规则快照：一次合并取图会按这些快照为各规则产出记录并调用算法。
     *
     * <p>快照在创建执行时抽取，之后规则对象自身的停用或移除不会改变快照内容；
     * 执行侧在写记录前仍会按规则当前状态做过滤。各组件对应的访问器由记录类型自动生成。</p>
     *
     * @param ruleId       规则标识（任务号），用于执行侧回查规则当前状态
     * @param task         任务快照，提供任务号、设备、任务类型等记录写入所需参数
     * @param envelope     任务信封，提供消息标识等回写链路所需信息
     * @param algorithms   该规则对应的算法清单，空清单表示只抽帧不识别
     * @param frameProfile 该规则创建时的图片参数快照
     */
    public record RuleSnapshot(String ruleId, FrameTask task, TaskEnvelope envelope,
                               List<AlgorithmSpec> algorithms, FrameProfile frameProfile) {
    }
}
