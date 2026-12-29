package plus.fire.frame.modules.longconn.domain.sampling;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 设备采样计划：一台设备在某一时刻的全部采样规则及其配置版本。
 *
 * <p>规则以任务号为键存放在并发映射中，每次规则增删都会递增 {@code configVersion}，
 * 调度产出的执行携带该版本，执行侧据此识别并丢弃落后于最新配置的执行。
 * 计划只负责规则集合、版本号与启停状态的管理，不执行取图，也不持有视频会话；
 * 规则的增删、停用与执行结果的记录分别由运行时管理与执行处理侧负责。</p>
 */
public class DeviceSamplingPlan {

    private final String planId;
    private final String deviceCode;
    /** 规则表，key 为规则标识（即任务号）；并发映射用于支撑调度遍历与配置增删并行 */
    private final Map<String, SamplingRule> rules = new ConcurrentHashMap<>();
    private final AtomicInteger configVersion = new AtomicInteger(0);
    private volatile PlanStatus status = PlanStatus.ACTIVE;
    private volatile LocalDateTime updatedAt = LocalDateTime.now();
    /**
     * 设备统一图片参数：同一设备的所有策略必须用同一份图片口径（宽高/质量/格式/旋转/时间戳），
     * 批次抽帧一次产出一张图服务所有策略；首条规则登记时确定，最后一条规则摘除时清空。
     */
    private volatile FrameProfile deviceFrameProfile;

    /**
     * 【方法职责】
     * 以设备编码创建一份空的采样计划，计划标识与设备编码取同一值。
     *
     * <p>【业务行为】
     * 初始化规则表、配置版本 0、时间戳与默认 {@link PlanStatus#ACTIVE} 状态；
     * 计划标识与设备编码保持一致，便于按设备定位计划。
     *
     * <p>【前置条件】
     * 调用方必须传入非空的设备编码；本方法不校验入参，不检查该设备是否已存在计划。
     *
     * <p>【后置条件】
     * 创建成功后计划内无规则、状态为 ACTIVE、配置版本为 0、更新时间取创建时刻；
     * 失败时无部分状态可言，仅构造对象未被发布。
     *
     * <p>【异常语义】
     * 无受检异常；入参为空时按普通字段赋值，不主动抛出异常。
     *
     * <p>【副作用】
     * 1. 数据持久化：无。
     * 2. 状态变化：仅初始化新建对象自身的字段。
     * 3. 外部交互：无。
     * 4. 消息与任务：无。
     * 5. 文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只负责计划对象初始化，不登记到设备运行时注册表，也不建立视频会话或启动调度。
     *
     * @param deviceCode 设备编码，必填；同时作为计划标识，不校验格式与空值
     */
    public DeviceSamplingPlan(String deviceCode) {
        this.planId = deviceCode;
        this.deviceCode = deviceCode;
    }

    /**
     * 【方法职责】
     * 向计划写入或替换一条采样规则，并推进配置版本、刷新更新时间与计划状态。
     *
     * <p>【业务行为】
     * 以规则标识为键写入规则：不存在则加入，已存在则覆盖并返回旧规则；
     * 无论写入还是替换都递增配置版本，使执行侧能够识别配置已变化。
     * 若计划当前处于 INACTIVE 或 STOPPED，写入规则后恢复为 ACTIVE，表示该设备需要重新参与调度。
     *
     * <p>【前置条件】
     * 调用方必须传入非空规则，且规则标识（任务号）非空；本方法不校验这些条件，
     * 入参缺失时由底层映射或规则本身的取值行为决定结果。
     *
     * <p>【后置条件】
     * 规则表包含该规则标识对应的新规则；配置版本递增 1；更新时间刷新为当前时刻；
     * 计划状态在写入前为 INACTIVE/STOPPED 时变为 ACTIVE，其余状态保持不变。
     *
     * <p>【异常语义】
     * 不主动抛出业务异常；入参为 null 时底层并发映射抛出 NullPointerException。
     *
     * <p>【副作用】
     * 1. 数据持久化：无，仅内存计划状态，落库由外部持久化能力负责。
     * 2. 状态变化：规则表、配置版本、更新时间与计划启停状态发生变化。
     * 3. 外部交互：无。
     * 4. 消息与任务：无。
     * 5. 文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只负责规则写入与计划状态维护，不负责将旧规则置为停用，
     * 也不负责创建或关闭视频会话；旧规则的停用需由调用方处理。
     *
     * @param rule 待写入的采样规则，必填；以其规则标识作为映射键，不能为 null
     * @return 被该次写入替换掉的旧规则；此前不存在同一规则标识时返回 null
     */
    public SamplingRule putRule(SamplingRule rule) {
        // 设备级图片参数一致性校验：批次抽帧一次只产一张图，参数不一致时批次无法同时满足两份口径。
        // 首条规则登记时确定设备口径；后续规则不一致直接拒绝，由到达链路把任务置为失败收口。
        FrameProfile profile = rule.getFrameProfile();
        if (deviceFrameProfile == null) {
            deviceFrameProfile = profile;
        } else if (!deviceFrameProfile.equals(profile)) {
            throw new IllegalArgumentException("同一设备下的策略必须使用统一图片参数");
        }
        // 以规则标识写入并在覆盖时取回旧规则，调用方据此停用被替换的规则。
        SamplingRule old = rules.put(rule.getRuleId(), rule);
        // 无论写入还是替换都递增版本，保证在途执行能感知配置变化并按需丢弃。
        configVersion.incrementAndGet();
        updatedAt = LocalDateTime.now();
        // 规则写入意味着设备需要重新参与调度，因此把暂不生效或已停止的计划恢复为生效。
        if (status == PlanStatus.INACTIVE || status == PlanStatus.STOPPED) {
            status = PlanStatus.ACTIVE;
        }
        return old;
    }

    /**
     * 【方法职责】
     * 从计划中按规则标识摘除一条规则，并在确实摘除时推进配置版本与更新时间。
     *
     * <p>【业务行为】
     * 以规则标识从规则表移除规则并返回被移除对象；未命中时不改变版本与更新时间，
     * 避免不存在的移除操作产生伪配置变更。
     *
     * <p>【前置条件】
     * 调用方必须提供规则标识；本方法允许规则不存在，不要求计划处于特定状态。
     *
     * <p>【后置条件】
     * 命中时规则表中不再包含该规则标识，且配置版本递增 1、更新时间刷新为当前时刻；
     * 未命中时规则表、配置版本与更新时间均保持不变。
     *
     * <p>【异常语义】
     * 不主动抛出异常；传入 null 时并发映射的按 key 查询按无匹配处理。
     *
     * <p>【副作用】
     * 1. 数据持久化：无。
     * 2. 状态变化：命中时修改内存规则表、配置版本与更新时间。
     * 3. 外部交互：无。
     * 4. 消息与任务：无。
     * 5. 文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只做摘除与版本推进，不把被移除规则置为移除态，也不在计划清空时回收设备运行实例，
     * 这些收口动作由调用方完成。
     *
     * @param ruleId 待移除规则的标识（任务号），必填；不存在时返回 null
     * @return 被摘除的规则；规则不存在时返回 null
     */
    public SamplingRule removeRule(String ruleId) {
        SamplingRule removed = rules.remove(ruleId);
        // 仅在真正摘除成功时推进版本与更新时间，避免空操作污染配置变更信号。
        if (removed != null) {
            configVersion.incrementAndGet();
            updatedAt = LocalDateTime.now();
            // 最后一条规则摘除后同步清空设备口径：下一批规则可能换一套图片参数
            if (rules.isEmpty()) {
                deviceFrameProfile = null;
            }
        }
        return removed;
    }

    /**
     * 热更指定规则的抽帧间隔：从生效时刻起按新间隔重排节拍，并推进配置版本。
     *
     * <p>【业务行为】规则不存在或已失效（非 ACTIVE）时静默返回、不推进版本，
     * 避免对失效规则的热更制造伪配置变更；热更成功时递增版本并刷新更新时间，
     * 在途批次按提交时版本判定新旧。</p>
     *
     * @param ruleId 规则标识（任务号）
     * @param intervalSeconds 新的抽帧间隔（秒），必须为正数
     * @param effectiveAt 热更生效时刻，通常为调用时的当前时刻
     * @throws IllegalArgumentException 间隔不是正数
     */
    public void updateRuleInterval(String ruleId, int intervalSeconds, Instant effectiveAt) {
        SamplingRule rule = rules.get(ruleId);
        if (rule == null || !rule.isActive()) {
            return;
        }
        rule.updateInterval(intervalSeconds, effectiveAt);
        configVersion.incrementAndGet();
        updatedAt = LocalDateTime.now();
    }

    /**
     * 热更指定规则的生效时段：下一个判定轮即按新窗口执行，并推进配置版本。
     *
     * <p>【业务行为】与 {@link #updateRuleInterval} 同口径：规则不存在或已失效时静默返回；
     * 时段窗口对象由调用方解析与校验（非法格式在解析处拒绝）。</p>
     *
     * @param ruleId 规则标识（任务号）
     * @param window 新的生效时间窗，不能为 null
     */
    public void updateExecutionWindow(String ruleId, ExecutionWindow window) {
        SamplingRule rule = rules.get(ruleId);
        if (rule == null || !rule.isActive()) {
            return;
        }
        rule.updateExecutionWindow(window);
        configVersion.incrementAndGet();
        updatedAt = LocalDateTime.now();
    }

    /** 设备统一图片参数；尚无规则登记时为 null */
    public FrameProfile getDeviceFrameProfile() {
        return deviceFrameProfile;
    }

    /**
     * 【方法职责】
     * 按规则标识读取计划中的规则。
     *
     * <p>【业务行为】
     * 直接从规则表取对应规则，不做状态过滤与转换。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常；规则标识为 null 时按无匹配返回 null。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只返回规则引用，不判断规则是否生效、已停用或已移除。
     *
     * @param ruleId 规则标识（任务号），允许传 null
     * @return 对应规则引用；不存在时返回 null
     */
    public SamplingRule getRule(String ruleId) {
        return rules.get(ruleId);
    }

    /**
     * 【方法职责】
     * 汇总计划内当前生效的规则，并按抽帧间隔升序、同间隔按规则号升序排列。
     *
     * <p>【业务行为】
     * 过滤出状态为生效的规则，按间隔秒数升序排序，间隔相同时按规则标识升序做稳定排序，
     * 返回新列表；遍历基于并发映射的弱一致性视图，不阻塞其他线程的并发增删。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 返回由当前生效规则组成的新列表，修改返回列表不影响计划内部规则表；
     * 不修改计划状态与规则状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只做筛选与排序，不推进规则触发时间，也不判断规则是否到期。
     *
     * @return 生效规则列表，按间隔与规则标识升序；无生效规则时返回空列表
     */
    public List<SamplingRule> activeRules() {
        List<SamplingRule> active = new ArrayList<>();
        for (SamplingRule rule : rules.values()) {
            if (rule.isActive()) {
                active.add(rule);
            }
        }
        // 统一按间隔升序、同间隔按规则号升序排列，保证合并取图时最密集规则的位置确定。
        active.sort(Comparator.comparingInt(SamplingRule::getIntervalSeconds)
                .thenComparing(SamplingRule::getRuleId));
        return active;
    }

    /**
     * 【方法职责】
     * 选取计划内当前生效且抽帧间隔最小的规则。
     *
     * <p>【业务行为】
     * 复用生效规则的排序结果，取第一条作为最密集规则；同间隔时按规则号升序取靠前者。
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
     * 本方法只负责选取规则，不建立会话、不派发执行；无生效规则时由调用方决定如何处理。
     *
     * @return 生效且最密集的规则；无生效规则时返回 null
     */
    public SamplingRule densestActive() {
        List<SamplingRule> active = activeRules();
        // activeRules 已按间隔升序且同间隔按规则号排序，首条即最密集规则。
        return active.isEmpty() ? null : active.get(0);
    }

    /**
     * 【方法职责】
     * 计算计划内生效规则共同要求的最小会话重建间隔（秒）。
     *
     * <p>【业务行为】
     * 遍历所有生效规则取重建间隔最小值；没有生效规则时返回 1，
     * 最小值为 0 或负数时按 1 兜底，保证调用方计算退避时长不会得到非正值。
     *
     * <p>【前置条件】
     * 无额外调用前置条件；规则的重建间隔由任务配置提供，本方法不做合法性校验以外的修正。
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
     * 本方法只做内存计算，不触发重连，也不消费调度器的退避上限配置。
     *
     * @return 生效规则的最小重建间隔秒数，至少为 1；无生效规则时返回 1
     */
    public int minRebuildIntervalSeconds() {
        int min = Integer.MAX_VALUE;
        for (SamplingRule rule : rules.values()) {
            if (rule.isActive() && rule.getRebuildIntervalSeconds() < min) {
                min = rule.getRebuildIntervalSeconds();
            }
        }
        // 无生效规则时没有最小值可用，统一按 1 秒兜底，避免下游退避计算出现非正值。
        return min == Integer.MAX_VALUE ? 1 : Math.max(1, min);
    }

    /**
     * 【方法职责】
     * 判断计划内是否存在当前生效的规则。
     *
     * <p>【业务行为】
     * 遍历规则表，只要发现任一生效规则即返回 true，否则返回 false。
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
     * 本方法只判断规则状态，不判断计划启停状态，也不判断是否有规则到期。
     *
     * @return 存在至少一条生效规则时返回 true，否则返回 false
     */
    public boolean hasActiveRules() {
        for (SamplingRule rule : rules.values()) {
            if (rule.isActive()) {
                return true;
            }
        }
        return false;
    }

    /**
     * 【方法职责】
     * 判断计划是否不含任何规则。
     *
     * <p>【业务行为】
     * 以规则表是否为空作为判断依据，与规则是否生效无关。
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
     * 本方法只检查规则表是否为空，不负责回收计划或关闭设备运行实例。
     *
     * @return 规则表为空时返回 true，否则返回 false
     */
    public boolean isEmpty() {
        return rules.isEmpty();
    }

    /**
     * 【方法职责】
     * 读取计划标识。
     *
     * <p>【业务行为】
     * 直接返回构造时确定的计划标识。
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
     * @return 计划标识，与设备编码同值，永不为 null
     */
    public String getPlanId() {
        return planId;
    }

    /**
     * 【方法职责】
     * 读取计划所属设备编码。
     *
     * <p>【业务行为】
     * 直接返回构造时确定的设备编码。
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
     * 读取计划内部的规则映射。
     *
     * <p>【业务行为】
     * 返回内部并发映射的实时引用，调用方遍历时可看到并发发生的规则增删。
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
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无；
     * 返回的是内部可变映射，调用方对其写入会绕过版本推进与状态维护。
     *
     * <p>【能力边界】
     * 本方法只暴露只读视图用途的引用，不复制映射；调用方不应直接修改返回的映射，
     * 规则变更应通过 {@link #putRule(SamplingRule)} 与 {@link #removeRule(String)} 完成。
     *
     * @return 内部规则映射，key 为规则标识，value 为规则对象，永不为 null
     */
    public Map<String, SamplingRule> getRules() {
        return rules;
    }

    /**
     * 【方法职责】
     * 读取计划当前的配置版本号。
     *
     * <p>【业务行为】
     * 返回原子计数器的当前值，用于执行创建时记录版本、执行前比对版本。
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
     * 仅提供只读访问，不判断版本是否过期。
     *
     * @return 配置版本号，初值为 0，每次规则增删后递增
     */
    public int getConfigVersion() {
        return configVersion.get();
    }

    /**
     * 【方法职责】
     * 读取计划当前的启停状态。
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
     * @return 计划状态，初值为 ACTIVE，永不为 null
     */
    public PlanStatus getStatus() {
        return status;
    }

    /**
     * 【方法职责】
     * 判断计划当前是否处于生效状态。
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
     * 本方法只判断计划状态，不检查规则是否生效或是否存在。
     *
     * @return 计划状态为 ACTIVE 时返回 true，否则返回 false
     */
    public boolean isActive() {
        return status == PlanStatus.ACTIVE;
    }

    /**
     * 【方法职责】
     * 读取计划最近一次变更时间。
     *
     * <p>【业务行为】
     * 直接返回 volatile 时间戳的当前值。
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
     * 仅提供只读访问，不反映规则自身状态变化之外的外部事件。
     *
     * @return 最近一次规则增删或状态标记的时间，初值为计划创建时刻，永不为 null
     */
    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }

    /**
     * 【方法职责】
     * 将计划标记为暂不生效（INACTIVE）并刷新更新时间。
     *
     * <p>【业务行为】
     * 直接把状态置为 INACTIVE 并记录当前时间；规则集合保持不变，
     * 之后写入新规则时计划会恢复为 ACTIVE。
     *
     * <p>【前置条件】
     * 无额外调用前置条件；允许对任意当前状态重复标记。
     *
     * <p>【后置条件】
     * 计划状态为 INACTIVE，更新时间刷新为当前时刻，规则表与配置版本保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 1. 数据持久化：无。
     * 2. 状态变化：计划启停状态与更新时间发生变化。
     * 3. 外部交互：无。
     * 4. 消息与任务：无。
     * 5. 文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只标记状态，不停止在途执行，也不关闭设备运行实例或视频会话。
     */
    public void markInactive() {
        status = PlanStatus.INACTIVE;
        updatedAt = LocalDateTime.now();
    }

    /**
     * 【方法职责】
     * 将计划标记为已停止（STOPPED）并刷新更新时间。
     *
     * <p>【业务行为】
     * 直接把状态置为 STOPPED 并记录当前时间，表示该设备运行实例已退场，
     * 之后若再有规则写入，计划会恢复为 ACTIVE。
     *
     * <p>【前置条件】
     * 无额外调用前置条件；允许对任意当前状态重复标记。
     *
     * <p>【后置条件】
     * 计划状态为 STOPPED，更新时间刷新为当前时刻，规则表与配置版本保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 1. 数据持久化：无。
     * 2. 状态变化：计划启停状态与更新时间发生变化。
     * 3. 外部交互：无。
     * 4. 消息与任务：无。
     * 5. 文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只标记停止状态，不负责清理规则、关闭会话或从注册表移除设备实例。
     */
    public void markStopped() {
        status = PlanStatus.STOPPED;
        updatedAt = LocalDateTime.now();
    }
}
