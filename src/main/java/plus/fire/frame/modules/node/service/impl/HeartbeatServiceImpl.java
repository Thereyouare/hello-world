package plus.fire.frame.modules.node.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.domain.entity.FrameNode;
import plus.fire.frame.modules.node.domain.entity.NodeGuardPolicy;
import plus.fire.frame.modules.node.domain.entity.NodeMetric;
import plus.fire.frame.modules.node.service.HeartbeatService;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.node.service.ResourceProbe;
import plus.fire.frame.modules.node.service.SelfProtection;

import plus.fire.frame.modules.device.mapper.FrameNodeHeartbeatMapper;
import plus.fire.frame.modules.device.mapper.FrameNodeMapper;
import plus.fire.frame.modules.device.mapper.NodeGuardPolicyMapper;
import plus.fire.frame.modules.device.mapper.NodeMetricMapper;

import java.time.LocalDateTime;

/**
 * 节点心跳——<b>执行端向控制面证明"我活着、我还剩多少产能"的唯一通道</b>。
 *
 * <h2>为什么是心跳而不是上行回调</h2>
 * <p>frame-task-report 回调只在算法识别成功时才有；一个节点整天没有识别结果，控制面就不知道它是闲着还是死了。
 * 所以心跳独立于任务存在，按固定间隔跑，控制面靠 {@code b_frame_node.last_heartbeat_time} 判断节点存活。
 * 心跳<b>不进 Kafka</b>，直接写库：Kafka 不可用时节点仍应能证明自己活着。</p>
 *
 * <h2>一次心跳做四件事（顺序不能换）</h2>
 * <ol>
 *   <li><b>建档</b>：{@link #register()} 首次运行时往 b_frame_node 插一行（节点名/IP/端口/并发等 9 列），
 *       之后只 update {@code last_heartbeat_time}——执行端不会去改节点的启用状态、运行状态、订阅主题，
 *       那些是控制面的地盘。</li>
 *   <li><b>采样</b>：{@link ResourceProbe#sample()} 读本机 CPU/内存/磁盘（磁盘失败沿用上轮值，
 *       首次失败按不保护处理，避免采样异常把所有节点熔断）。</li>
 *   <li><b>过载判定</b>：先把控制面配的磁盘水位同步给 {@link NodeRuntime}，再读 {@code b_node_guard_policy}
 *       （单节点策略优先、其次分组策略），用策略里的阈值判断要不要熔断/恢复；
 *       <b>没有生效中的策略时一律不熔断</b>——阈值是控制面配的，执行端不自己编。</li>
 *   <li><b>上报</b>：按 {@code metric_items} 选择性插 b_node_metric（历史曲线），再 update b_frame_node
 *       的快照列（当前值，控制面列表页直接读）。<b>先插历史、后写快照</b>：万一快照写失败，
 *       历史里还有数据可查；反过来则会丢采样点。</li>
 * </ol>
 *
 * <h2>心跳周期为什么不是这里定</h2>
 * <p>心跳频率由 {@code HeartbeatScheduler} 决定（它按 {@code b_frame_node.metric_interval} 的库值节流，
 * H7 可即时下发内存覆盖）——采集间隔与心跳节拍本就是同一个值，本类只管"跑一次心跳该做什么"。</p>
 */
@Slf4j
@Component
public class HeartbeatServiceImpl implements HeartbeatService {

    /** 采集项编码，与控制面 b_frame_node.metric_items 的 1~5 一一对应 */
    private static final String ITEM_CPU = "1";
    private static final String ITEM_MEM = "2";
    private static final String ITEM_DISK = "3";
    private static final String ITEM_NET = "4";
    private static final String ITEM_TASK = "5";

    private final FrameNodeMapper frameNodeMapper;
    private final FrameNodeHeartbeatMapper heartbeatMapper;
    private final NodeMetricMapper nodeMetricMapper;
    private final ResourceProbe resourceProbe;
    private final NodeRuntime nodeRuntime;
    private final FrameProperties properties;
    private final NodeIdentityHolder identityHolder;
    private final SelfProtection selfProtection;
    private final NodeGuardPolicyMapper guardPolicyMapper;

    /** 当前生效的过载保护策略签名；空串 = 没有绑定任何启用中的策略 */
    private volatile String guardPolicyKey = "";

    private volatile Long nodeId;
    private volatile String nodeCode;

    public HeartbeatServiceImpl(FrameNodeMapper frameNodeMapper,
                            FrameNodeHeartbeatMapper heartbeatMapper,
                            NodeMetricMapper nodeMetricMapper,
                            ResourceProbe resourceProbe,
                            NodeRuntime nodeRuntime,
                            FrameProperties properties,
                            NodeIdentityHolder identityHolder,
                            SelfProtection selfProtection,
                            NodeGuardPolicyMapper guardPolicyMapper) {
        this.frameNodeMapper = frameNodeMapper;
        this.heartbeatMapper = heartbeatMapper;
        this.nodeMetricMapper = nodeMetricMapper;
        this.resourceProbe = resourceProbe;
        this.nodeRuntime = nodeRuntime;
        this.properties = properties;
        this.identityHolder = identityHolder;
        this.selfProtection = selfProtection;
        this.guardPolicyMapper = guardPolicyMapper;
    }

    public Long nodeId() {
        return nodeId;
    }

    public String nodeCode() {
        return nodeCode == null ? identityHolder.nodeCode() : nodeCode;
    }

    /**
     * 确认本节点有没有绑定过载保护策略，并据此决定这次心跳要不要评估 CPU/内存自保。
     *
     * <p>策略在 {@code b_node_guard_policy}：单节点（{@code scope_type=2, node_id}）优先，
     * 其次节点所属分组（{@code scope_type=1, group_id}），且 {@code status='1'}。
     * **没有命中任何策略时不做 CPU/内存过载自保**；如果之前已经熔断，立即解除并恢复配额。
     * 磁盘水位保护与策略无关，调用方照旧执行。</p>
     *
     * @return {@code true} 表示有启用中的策略，按策略阈值评估；{@code false} 表示没有策略，跳过评估
     */
    private boolean syncGuardPolicy(FrameNode node) {
        Long policyNodeId = node.getId() == null ? nodeId : node.getId();
        NodeGuardPolicy policy;
        policy = guardPolicyMapper.selectEffective(policyNodeId, node.getGroupId());
        String key = policy == null ? "" : policy.signature();
        if (key.equals(guardPolicyKey)) {
            return !key.isEmpty();
        }
        guardPolicyKey = key;
        if (policy == null) {
            log.warn("本节点未绑定过载保护策略（b_node_guard_policy 无启用记录）：不做 CPU/内存过载自保");
            selfProtection.releaseThrottle("未绑定过载保护策略：解除本地自保并恢复配额");
            return false;
        }
        // 阈值一律取策略行（列在库里都是 NOT NULL），不再回落到 frame.self-protection.*
        int continuousCount = requirePositive(policy.getContinuousCount(), "continuous_count");
        log.info("读取到过载保护策略 id={} name={} scope={}：cpu {}/{} mem {}/{} 连续 {}，熔断动作={}",
                policy.getId(), policy.getPolicyName(), policy.getScopeType(),
                policy.getCpuFuse(), policy.getCpuRecover(), policy.getMemFuse(), policy.getMemRecover(),
                continuousCount, policy.getFuseAction());
        selfProtection.applyPolicyThresholds(
                requirePositive(policy.getCpuFuse(), "cpu_fuse"),
                requirePositive(policy.getCpuRecover(), "cpu_recover"),
                requirePositive(policy.getMemFuse(), "mem_fuse"),
                requirePositive(policy.getMemRecover(), "mem_recover"),
                continuousCount);
        return true;
    }

    /** 策略列是 NOT NULL；万一读到脏值（0/负/null）按 1 处理，绝不是「套用 yml 默认值」 */
    private int requirePositive(Integer value, String column) {
        if (value != null && value > 0) {
            return value;
        }
        log.warn("b_node_guard_policy.{} 读到非法值 {}，按 1 处理", column, value);
        return 1;
    }

    /**
     * 一次完整心跳（类注释里的四件事，按 1→2→3→4 顺序）。
     *
     * <p>细节上的三个顺序理由：</p>
     * <ul>
     *   <li>磁盘水位与并发上限<b>先同步</b>再评估：它们来自节点表，控制面改了之后要在一个心跳内生效，
     *       不能等到下次重启；</li>
     *   <li>磁盘保护与过载策略<b>分开走</b>：磁盘是节点级强制保护（阈值在 b_frame_node），
     *       绑不绑策略都生效；CPU/内存则必须先有 {@code b_node_guard_policy} 才评估；
     *       没有策略时要显式把磁盘水位写进 {@link NodeRuntime}，否则上一轮的熔断状态会一直挂着；</li>
     *   <li>采集项按 H7 下发选择性填值：没下发的项留 NULL，控制面看板据此区分
     *       「这一项没开」和「节点没数据」，比全填 0 更诚实。</li>
     * </ul>
     *
     * <p>返回 false 只有一个原因：本节点还没建档（启动时 DB 不通）。上层据此打「db=-」自检日志，
     * 并且不会因此停掉消费——消费能不能起来取决于订阅清单，与建档成败解耦。</p>
     */
    public boolean beat() {
        FrameNode node = currentNode();
        if (node == null) {
            return false;
        }
        ResourceProbe.Sample sample = resourceProbe.sample();
        LocalDateTime now = LocalDateTime.now();

        // 磁盘水位是节点级强制保护：阈值取 b_frame_node.disk_warn_percent，与是否绑过载策略无关
        resourceProbe.applyDiskWarnPercent(node.getDiskWarnPercent());
        // 把阈值交给运行态，停领任务时能在日志与 fail_reason 里写出「可用 x%，阈值 y%」
        nodeRuntime.setDiskWarnPercent(resourceProbe.warnPercent());
        // 消费线程数与并发上限统一取 b_frame_node.max_concurrency，一处配置两处生效
        if (node.getMaxConcurrency() != null && node.getMaxConcurrency() > 0) {
            nodeRuntime.setNodeMaxConcurrency(node.getMaxConcurrency());
        }
        // 本地自保评估，顺带刷新磁盘水位（低于告警水位就不再领新任务）
        // 先确认本节点有没有绑定过载保护策略：没有就完全不做 CPU/内存自保，
        // 但磁盘水位保护与策略无关，照旧生效
        if (syncGuardPolicy(node)) {
            selfProtection.evaluate(sample, resourceProbe.warnPercent());
        } else {
            nodeRuntime.setDiskExhausted(sample.diskFreePercent < resourceProbe.warnPercent(),
                    sample.diskFreePercent);
        }

        // 第一层：插性能采集。采集项由 H7 下发控制，未下发的项留空，
        // 控制面看板据此判断「这一项没开」而不是「节点没数据」
        NodeMetric metric = new NodeMetric();
        metric.setNodeId(node.getId());
        metric.setNodeCode(node.getNodeCode());
        if (nodeRuntime.collects(ITEM_CPU)) {
            metric.setCpuUsage(sample.cpuUsage);
        }
        if (nodeRuntime.collects(ITEM_MEM)) {
            metric.setMemUsage(sample.memUsage);
        }
        if (nodeRuntime.collects(ITEM_DISK)) {
            metric.setDiskUsage(sample.diskUsage);
            metric.setDiskFree(sample.diskFreeGb);
        }
        if (nodeRuntime.collects(ITEM_NET)) {
            metric.setNetInKbps(sample.netInKbps);
            metric.setNetOutKbps(sample.netOutKbps);
        }
        if (nodeRuntime.collects(ITEM_TASK)) {
            metric.setRunningTasks(nodeRuntime.runningTasks());
        }
        metric.setCollectTime(now);
        nodeMetricMapper.insert(metric);

        // 第二层：写节点快照
        heartbeatMapper.updateSnapshot(
                identityHolder.nodeName(),
                identityHolder.hostIp(),
                identityHolder.hostPort(),
                sample.cpuCores,
                sample.memTotalMb,
                sample.diskFreeGb,
                properties.getVersion(),
                resourceProbe.imageRootDir(),
                nodeRuntime.runningTasks(),
                sample.cpuUsage,
                sample.memUsage,
                sample.diskUsage);
        return true;
    }

    /** 异常的可读描述：NPE 这类没有 message 的异常不能只剩一个 null */
    private static String describe(Exception e) {
        String message = e.getMessage();
        StringBuilder sb = new StringBuilder(e.getClass().getSimpleName());
        if (message != null && !message.isBlank()) {
            sb.append(": ").append(message);
        } else {
            sb.append("（无 message）");
            StackTraceElement[] trace = e.getStackTrace();
            if (trace != null && trace.length > 0) {
                sb.append(" at ").append(trace[0]);
            }
        }
        Throwable cause = e.getCause();
        if (cause != null) {
            sb.append(" ← ").append(cause.getClass().getSimpleName());
            if (cause.getMessage() != null) {
                sb.append(": ").append(cause.getMessage());
            }
        }
        return sb.toString();
    }

    /**
     * 启动时把自己的身份与寻址信息登记到 b_frame_node，全生命周期只执行一次。
     * <p>
     * 只写建档允许的 9 列（node_name、host_ip、host_port、cpu_cores、mem_total、disk_free、
     * agent_version、image_root_dir、last_heartbeat_time），外加建档必需的非空列 node_code。
     * run_status / enable_status / subscribe_topics 与控制面维护的快照列一律不碰。
     * <p>
     * node_code 在建档时先取本机配置值（frame.node.code），H3 下发后由 refreshNodeCode 覆盖。
     * 该列 NOT NULL 且无默认值，控制面未预先建档时必须自带，否则 INSERT 直接被库拒绝，
     * 节点永远注册不上、拿不到任务。
     * <p>
     * 靠 node_name 去重：重启时查到同一行就直接用，不会重复建档，id 保持不变。
     *
     * @return 已登记的节点；写库失败返回 null（此时不领任务，等下一拍重试）
     */
    public FrameNode register() {
        if (nodeId != null) {
            return currentNode();
        }
        synchronized (this) {
            if (nodeId != null) {
                return currentNode();
            }
            String name = identityHolder.nodeName();
            try {
                FrameNode node = frameNodeMapper.selectByNodeName(name);
                if (node == null) {
                    node = buildIdentity(name);
                    frameNodeMapper.insert(node);
                    log.info("节点注册完成：nodeName={}, nodeId={}, hostIp={}:{}",
                            name, node.getId(), node.getHostIp(), node.getHostPort());
                } else {
                    log.info("节点已存在，沿用原记录：nodeName={}, nodeId={}, nodeCode={}",
                            name, node.getId(), node.getNodeCode());
                }
                this.nodeId = node.getId();
                this.nodeCode = node.getNodeCode();
                return node;
            } catch (DataAccessException e) {
                log.warn("节点注册失败：{}", e.getMostSpecificCause().getMessage());
                return null;
            }
        }
    }

    /**
     * 自身信息：身份 + 寻址 + 机器规格，全部来自本机实测与配置，不从别处猜。
     *
     * <p>写的是「节点是什么」而不是「节点现在怎么样」：并发上限、订阅主题、启用状态一律不填，
     * 留给控制面。所以节点刚上线时库里这些列是空的，直到运维在控制面配好——这是有意的，
     * 避免执行端用自己的猜测覆盖配置。</p>
     */
    private FrameNode buildIdentity(String name) {
        ResourceProbe.Sample sample = resourceProbe.sample();
        LocalDateTime now = LocalDateTime.now();
        FrameNode node = new FrameNode();
        node.setTenantId(properties.getTenantId());
        node.setNodeCode(identityHolder.nodeCode());
        node.setNodeName(name);
        node.setHostIp(identityHolder.hostIp());
        node.setHostPort(identityHolder.hostPort());
        node.setCpuCores(sample.cpuCores);
        node.setMemTotal(sample.memTotalMb);
        node.setDiskFree(sample.diskFreeGb);
        node.setAgentVersion(properties.getVersion());
        node.setImageRootDir(resourceProbe.imageRootDir());
        node.setLastHeartbeatTime(now);
        node.setIsDeleted("0");
        node.setRegisterTime(now);
        return node;
    }

    /**
     * 取当前节点在 {@code b_frame_node} 里的完整行。
     *
     * <p>每次心跳都按 node_name 回库读一次：{@code disk_warn_percent}、{@code group_id}、
     * {@code max_concurrency}、{@code subscribe_topics} 都是控制面随时会改的运行参数，
     * 缓存下来就会读到旧值——磁盘阈值读成 null 会直接抛 NPE，过载策略按旧分组匹配会漏绑。
     * 一次主键等值查询的代价远小于参数不生效的代价。</p>
     *
     * @return 完整节点行；库里没有（或库暂时不可用）返回 null
     */
    public FrameNode currentNode() {
        if (nodeId == null && register() == null) {
            return null;
        }
        FrameNode node = frameNodeMapper.selectByNodeName(identityHolder.nodeName());
        if (node != null) {
            nodeId = node.getId();
            nodeCode = node.getNodeCode();
        }
        return node;
    }

    /** H3 下发后回填节点编码 */
    public void refreshNodeCode(String code) {
        if (code == null || code.isBlank() || code.equals(nodeCode)) {
            return;
        }
        this.nodeCode = code;
        if (nodeId != null) {
            refreshNodeCodeInDb(nodeId, code);
        }
    }

    /** 回填节点编码；失败不影响心跳，但必须留痕 */
    private void refreshNodeCodeInDb(Long id, String code) {
        try {
            heartbeatMapper.fillNodeCode(id, code, LocalDateTime.now());
        } catch (Exception e) {
            log.warn("回填节点编码失败 nodeId={} code={}：{}", id, code, e.getMessage());
        }
    }
}
