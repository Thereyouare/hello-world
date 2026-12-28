package plus.fire.frame.modules.longconn.service;

import org.springframework.stereotype.Component;
import plus.fire.frame.modules.longconn.domain.runtime.DeviceRuntime;
import plus.fire.frame.modules.longconn.domain.sampling.SamplingRule;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 【类职责】
 * 设备长连接运行实例的只读索引：按设备编码保存本节点当前的 {@link DeviceRuntime}，
 * 并向调度器、协调器、帧处理器提供按设备查实例、按规则查生效规则的读取入口。
 *
 * <p>运行实例的创建、变更与退场由 {@link RuntimeManager} 负责，本类只承担登记表的存取与查询，
 * 让下游组件读取运行态时不必反向依赖 RuntimeManager，避免形成依赖环。</p>
 *
 * <p>能力边界：不建立会话、不调度、不判断规则是否到期，也不决策实例生命周期；
 * 实例是否已关闭、规则是否仍生效由调用方依据本类返回对象的状态自行判断。</p>
 */
@Component
public class RuntimeRegistry {

    private final ConcurrentHashMap<String, DeviceRuntime> runtimes = new ConcurrentHashMap<>();

    /**
     * 【方法职责】
     * 按设备编码读取本节点当前的运行实例。
     *
     * <p>【业务行为】
     * 设备编码为空时直接返回 null；否则返回登记表中的实例，未登记同样返回 null。不判断实例是否已关闭。
     *
     * <p>【前置条件】
     * 无额外调用前置条件；本方法自行处理空设备编码。
     *
     * <p>【后置条件】
     * 登记表保持不变；未命中或空参数时不产生任何修改。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只做登记表查询，不负责关闭实例，也不保证返回实例的会话可用。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时返回 null
     * @return 该设备的运行实例；设备未登记时为 null
     */
    public DeviceRuntime get(String deviceCode) {
        return deviceCode == null ? null : runtimes.get(deviceCode);
    }

    /**
     * 【方法职责】
     * 把运行实例登记到索引中，同一设备编码重复登记时覆盖旧实例。
     *
     * <p>【业务行为】
     * 以 {@code runtime.getDeviceCode()} 为键写入登记表，覆盖该键原有实例，不校验旧实例状态。
     *
     * <p>【前置条件】
     * 调用方必须保证 runtime 非空且其设备编码非空；本方法不校验入参。
     *
     * <p>【后置条件】
     * 登记表中该设备编码指向新实例；被覆盖的旧实例不会在本方法内被关闭，由调用方负责收尾。
     *
     * <p>【异常语义】
     * runtime 为 null 时调用其方法会抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：修改本类登记表。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只负责登记，不创建实例、不建立会话，也不清理被替换的旧实例。
     *
     * @param runtime 待登记的运行实例，必填且非 null，其设备编码作为索引键，不得为空
     */
    public void put(DeviceRuntime runtime) {
        runtimes.put(runtime.getDeviceCode(), runtime);
    }

    /**
     * 【方法职责】
     * 按条件从索引中移除设备运行实例，用于实例退出时避免误删后来登记的新实例。
     *
     * <p>【业务行为】
     * expected 为 null 时按设备编码无条件移除；expected 非 null 时仅当登记表中当前实例与 expected
     * 是同一对象才移除，否则不做任何修改。移除成功返回 expected，未移除返回 null。
     *
     * <p>【前置条件】
     * 调用方必须提供设备编码；expected 可空，为 null 表示不校验实例身份。
     *
     * <p>【后置条件】
     * 实际移除时登记表不再包含该设备编码；未移除时登记表保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：可能修改本类登记表。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只负责条件移除登记项，不关闭实例、不关闭会话，也不清理帧缓冲。
     *
     * @param deviceCode 设备编码，必填且非 null 才有实际移除语义
     * @param expected   期望移除的实例，可为 null；非 null 时必须与登记表当前实例为同一对象
     * @return 实际被移除的实例（即 expected）；未移除时为 null
     */
    public DeviceRuntime remove(String deviceCode, DeviceRuntime expected) {
        return expected == null ? runtimes.remove(deviceCode) : (runtimes.remove(deviceCode, expected) ? expected : null);
    }

    /**
     * 【方法职责】
     * 返回当前全部运行实例的列表快照，供调度器轮询与诊断遍历使用。
     *
     * <p>【业务行为】
     * 复制登记表中的全部实例值生成新列表，返回后与登记表解耦。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 登记表保持不变；返回的集合可被调用方安全遍历与修改。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 返回的是某一时刻的快照，不反映之后的新增或移除，也不保证实例未被关闭。
     *
     * @return 运行实例快照集合，无实例时为空集合，不为 null
     */
    public Collection<DeviceRuntime> all() {
        return new ArrayList<>(runtimes.values());
    }

    /**
     * 【方法职责】
     * 返回当前登记在册的设备运行实例数量。
     *
     * <p>【业务行为】
     * 直接读取登记表大小。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 登记表保持不变。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 仅统计登记数量，不区分实例是否已关闭或是否有生效规则。
     *
     * @return 当前登记的实例数量，最小为 0
     */
    public int size() {
        return runtimes.size();
    }

    /**
     * 【方法职责】
     * 清空全部运行实例登记，用于节点停止时的整体清理。
     *
     * <p>【业务行为】
     * 直接清空登记表，不逐个关闭实例、会话或缓冲。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 登记表为空；被清空的实例对象本身状态不变，由调用方先行标记停止与关闭。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：清空本类登记表。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法不负责资源释放，调用方必须先收口各实例与视频会话。
     */
    public void clear() {
        runtimes.clear();
    }

    /**
     * 【方法职责】
     * 暴露底层登记表，供 RuntimeManager 以设备编码为键做原子的“检查并登记”操作。
     *
     * <p>【业务行为】
     * 直接返回内部 ConcurrentHashMap 引用，不复制。
     *
     * <p>【前置条件】
     * 调用方必须遵守并发容器约定，且仅用于登记表的原子更新；不得依赖返回表做持久化或跨设备批量删除。
     *
     * <p>【后置条件】
     * 返回引用与内部登记表为同一对象，调用方后续修改会直接改变登记状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无（返回引用本身不修改）。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 本方法只提供引用，不封装 compute 等逻辑；对表的所有写入语义由调用方负责。
     *
     * @return 内部登记表引用，非 null 且可变，键为设备编码
     */
    public Map<String, DeviceRuntime> asMap() {
        return runtimes;
    }

    /**
     * 【方法职责】
     * 查询某设备下仍处于生效状态的采样规则，供帧处理器在写记录前确认规则是否仍有效。
     *
     * <p>【业务行为】
     * 设备未登记、实例已关闭、规则不存在或规则已非生效态时均返回 null；否则返回规则对象。
     *
     * <p>【前置条件】
     * 调用方需提供设备编码与规则标识；本方法自行判断实例关闭与规则生效状态。
     *
     * <p>【后置条件】
     * 不修改实例、规则或登记表状态。
     *
     * <p>【异常语义】
     * 不抛出异常；若 deviceCode 或 ruleId 为空，按查不到处理返回 null。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只做状态判断，不负责将规则置为停用或从计划中移除，也不检查设备视频会话是否已连接。
     *
     * @param deviceCode 设备编码，可为 null；为 null 时视为设备不存在
     * @param ruleId     规则标识（即任务号），可为 null；为 null 时视为规则不存在
     * @return 仍生效的规则；设备已退场、规则已移除或已停用时为 null
     */
    public SamplingRule activeRule(String deviceCode, String ruleId) {
        DeviceRuntime runtime = get(deviceCode);
        if (runtime == null || runtime.isClosed()) {
            return null;
        }
        SamplingRule rule = runtime.getPlan().getRule(ruleId);
        return rule != null && rule.isActive() ? rule : null;
    }
}
