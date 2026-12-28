package plus.fire.frame.modules.web.controller;

import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.R;
import plus.fire.frame.common.contract.ControlCommand;
import plus.fire.frame.modules.image.service.ImageConfigService;
import plus.fire.frame.modules.longconn.service.RuntimeManager;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.NodeStatusService;
import plus.fire.frame.modules.node.service.OverloadCommandService;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;
import plus.fire.frame.modules.image.storage.LocalImageStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 控制面指令入口：节点运行参数的唯一一条下行通道。
 *
 * <p>本类只做三件事——接报文字段、把业务动作交给对应的服务、把结果包成返回体。
 * 所有判定（档位范围、清单是否为空、水位区间、清单落盘顺序）都在服务层，
 * 这样同一套规则不会在 HTTP 层和调度层各写一份。</p>
 *
 * <table border="1">
 *   <caption>七条指令</caption>
 *   <tr><th>指令</th><th>路径</th><th>作用</th></tr>
 *   <tr><td>H1</td><td>POST /overload</td><td>熔断档位 + 并发配额 + 自保阈值</td></tr>
 *   <tr><td>H2</td><td>POST /stopSubscribe</td><td>从当前清单里移除指定 topic（差集）</td></tr>
 *   <tr><td>H3</td><td>POST /switchTopic</td><td>完整替换订阅清单 + 消费组 + 集群地址</td></tr>
 *   <tr><td>H4</td><td>POST /imageConfig</td><td>磁盘告警水位（其余图片参数已废弃）</td></tr>
 *   <tr><td>H5</td><td>GET /ping</td><td>健康快照</td></tr>
 *   <tr><td>H6</td><td>GET /image</td><td>本节点图片访问</td></tr>
 *   <tr><td>H7</td><td>POST /metricConfig</td><td>采集项 / 采集间隔 / 指标保留天数</td></tr>
 * </table>
 */
@Slf4j
@RestController
@RequestMapping("/control")
public class ControlController {

    private final NodeRuntime nodeRuntime;
    private final SubscriptionManager subscriptions;
    private final OverloadCommandService overloadService;
    private final ImageConfigService imageConfigService;
    private final NodeStatusService statusService;
    private final LocalImageStore imageStore;
    private final RuntimeManager runtimeManager;

    public ControlController(NodeRuntime nodeRuntime,
                             SubscriptionManager subscriptions,
                             OverloadCommandService overloadService,
                             ImageConfigService imageConfigService,
                             NodeStatusService statusService,
                             LocalImageStore imageStore,
                             RuntimeManager runtimeManager) {
        this.nodeRuntime = nodeRuntime;
        this.subscriptions = subscriptions;
        this.overloadService = overloadService;
        this.imageConfigService = imageConfigService;
        this.statusService = statusService;
        this.imageStore = imageStore;
        this.runtimeManager = runtimeManager;
    }

    /** 过载指令：档位、配额、自保阈值一次下发，返回当前生效值 */
    @PostMapping("/overload")
    public R<Map<String, Object>> overload(@RequestBody ControlCommand.Overload command) {
        OverloadCommandService.Snapshot snapshot = overloadService.apply(command);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("fuseAction", snapshot.fuseAction());
        data.put("quota", snapshot.quota());
        data.put("runningTasks", snapshot.runningTasks());
        return R.ok(data);
    }

    /**
     * 停止订阅（差集语义）：从当前清单里移除指定 topic，不传则清空。
     *
     * <p>与切换订阅的区别是「减法 vs 替换」：这里用于单个 topic 不要了，
     * 而 {@link #switchTopic} 用于整套清单重发。</p>
     */
    @PostMapping("/stopSubscribe")
    public R<Map<String, Object>> stopSubscribe(@RequestBody(required = false) ControlCommand.StopSubscribe command) {
        List<String> requested = command == null ? null : command.getTopics();
        List<String> removed = subscriptions.stopTopics(requested);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("removed", removed);
        data.put("remaining", subscriptions.topics());
        log.info("停止订阅已应用 removed={} remaining={}", data.get("removed"), data.get("remaining"));
        return R.ok(data);
    }

    /**
     * 切换订阅（替换语义）：下发完整清单，顺带可改消费组与集群地址。
     *
     * <p>空清单直接拒绝而不是当作「清空」：清空有专门的停止订阅指令，
     * 带着空清单来通常是报文组装出错，照做会静默停掉整条业务线。</p>
     *
     * <p>改消费组等于位点重置、从头消费，调用方应只在明确要重置时下发该字段。</p>
     */
    @PostMapping("/switchTopic")
    public R<Map<String, Object>> switchTopic(@RequestBody ControlCommand.SwitchTopic command) {
        List<String> topics = command.getTopics() == null ? List.of() : command.getTopics();
        if (topics.isEmpty()) {
            return R.fail(FrameConstants.CODE_BAD_REQUEST, "topics 不能为空，完整清单必须带上");
        }
        subscriptions.setConsumerGroup(command.getConsumerGroup());
        subscriptions.setBootstrapServers(command.getBootstrapServers());
        subscriptions.switchTopics(topics);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("topics", subscriptions.topics());
        data.put("consumerGroup", subscriptions.consumerGroup());
        data.put("bootstrapServers", subscriptions.bootstrapServers());
        log.info("切换订阅已应用 topics={} group={} reason={}", topics, subscriptions.consumerGroup(), command.getReason());
        return R.ok(data);
    }

    /** 图片参数：只接受磁盘告警水位，其余字段整条拒绝 */
    @PostMapping("/imageConfig")
    public R<Map<String, Object>> imageConfig(@RequestBody ControlCommand.ImageConfig command) {
        return imageConfigService.apply(command);
    }

    /**
     * 采集设置：采集项、采集间隔、指标保留天数。
     *
     * <p>只执行不判断：合法区间由下发方校验，这里字段为 null 表示这次不改这一项。</p>
     */
    @PostMapping("/metricConfig")
    public R<Map<String, Object>> metricConfig(@RequestBody ControlCommand.MetricConfig command) {
        nodeRuntime.applyMetricConfig(command.getMetricItems(), command.getMetricInterval(), command.getMetricKeepDays());
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("metricItems", nodeRuntime.metricItems());
        data.put("metricInterval", nodeRuntime.metricIntervalSeconds());
        data.put("metricKeepDays", nodeRuntime.metricKeepDays());
        log.info("采集设置已应用 {}", data);
        return R.ok(data);
    }

    /**
     * 点对点关闭指定设备的视频会话（H8）。
     *
     * <p>只关目标设备的运行实例与会话，不影响同节点其他设备；重复关闭返回未找到。</p>
     */
    @PostMapping("/closeSession")
    public R<Integer> closeSession(@RequestBody ControlCommand.CloseSession command) {
        boolean closed = runtimeManager.closeSession(command.getDeviceCode());
        int result = closed ? FrameConstants.CLOSE_SESSION_INTERRUPTED : FrameConstants.CLOSE_SESSION_NOT_FOUND;
        log.info("点对点关闭会话 deviceCode={} result={}", command.getDeviceCode(), result);
        return R.ok(result);
    }

    /** 存活与状态快照 */
    @GetMapping("/ping")
    public R<NodeStatusService.Snapshot> ping() {
        // 直接返回 record：字段名就是 JSON 键名，23 个字段与契约一一对应，不再手拼 Map 漏字段
        return R.ok(statusService.snapshot());
    }

    @GetMapping("/image")
    public ResponseEntity<byte[]> image(@RequestParam("path") String path) {
        Path resolved = imageStore.resolve(path);
        if (resolved == null) {
            log.warn("图片访问越界已拒绝 path={}", path);
            return ResponseEntity.status(HttpServletResponse.SC_FORBIDDEN).build();
        }
        String name = resolved.getFileName().toString().toLowerCase();
        if (!name.endsWith(".jpg") && !name.endsWith(".jpeg")) {
            return ResponseEntity.status(HttpServletResponse.SC_FORBIDDEN).build();
        }
        if (!Files.isRegularFile(resolved)) {
            return ResponseEntity.status(HttpServletResponse.SC_NOT_FOUND).build();
        }
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(resolved);
        } catch (IOException e) {
            log.warn("读取本地图片失败 path={}：{}", path, e.getMessage());
            return ResponseEntity.status(HttpServletResponse.SC_NOT_FOUND).build();
        }
        return ResponseEntity.ok().contentType(MediaType.IMAGE_JPEG).body(bytes);
    }
}
