package plus.fire.frame.modules.web.controller;

import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.R;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.TestFrameProperties;
import plus.fire.frame.support.TestSubscriptions;
import plus.fire.frame.common.contract.ControlCommand;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.node.service.impl.NodeIdentityHolderImpl;
import plus.fire.frame.modules.device.mapper.FrameNodeMapper;
import plus.fire.frame.modules.image.service.ImageConfigService;
import plus.fire.frame.modules.image.service.impl.ImageConfigServiceImpl;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.ConsumerControl;
import plus.fire.frame.modules.node.service.NodeStatusService;
import plus.fire.frame.modules.node.service.impl.NodeStatusServiceImpl;
import plus.fire.frame.modules.node.service.OverloadCommandService;
import plus.fire.frame.modules.node.service.impl.OverloadCommandServiceImpl;
import plus.fire.frame.modules.node.service.ResourceProbe;
import plus.fire.frame.modules.node.service.impl.ResourceProbeImpl;
import plus.fire.frame.modules.node.service.SelfProtection;
import plus.fire.frame.modules.subscription.service.SubscriptionManager;
import plus.fire.frame.modules.image.storage.LocalImageStore;
import plus.fire.frame.modules.longconn.service.RuntimeManager;

import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import plus.fire.frame.modules.web.controller.ControlController;

/**
 * 图片参数指令只接受「磁盘告警水位」，另外三个字段带了就整条拒绝。
 *
 * <p>要防的是「返回 200、日志说一句不生效」的假成功：调用方看到 {@code code=0}
 * 会以为节点已经按它改了，实际一点没变，等发现磁盘没按预期清理时已经过去很久。</p>
 *
 * <p>被测逻辑是纯计算，直接 {@code new} 服务与控制器即可，不起 Spring 容器；
 * 只有 {@link ResourceProbe} 与 {@link LocalImageStore} 需要真对象（无外部依赖），
 * 其余协作者都用 mock——这里断言的是「调没调、返回码是不是 400」。</p>
 */
class ControlControllerImageConfigTest {

    private final FrameProperties properties = TestFrameProperties.create();
    private final NodeRuntime nodeRuntime = new NodeRuntime(properties, TestSubscriptions.create(properties));
    private final LocalImageStore imageStore = new LocalImageStore(Path.of("build-tmp-frame-root"));
    private final ResourceProbe resourceProbe = new ResourceProbeImpl(imageStore.rootPath());
    private final FrameNodeMapper frameNodeMapper = mock(FrameNodeMapper.class);
    private final NodeIdentityHolder identityHolder = new NodeIdentityHolderImpl(properties);
    private final SubscriptionManager subscriptions = TestSubscriptions.create(properties);

    private ControlController newController() {
        return newControllerWith(resourceProbe);
    }

    private ControlController newControllerWith(ResourceProbe probe) {
        ImageConfigService imageConfigService =
                new ImageConfigServiceImpl(probe, frameNodeMapper, identityHolder);
        NodeStatusService statusService = new NodeStatusServiceImpl(nodeRuntime, identityHolder, subscriptions, mock(ConsumerControl.class),
                        probe, properties);
        OverloadCommandService overloadService =
                new OverloadCommandServiceImpl(nodeRuntime, mock(SelfProtection.class));
        return new ControlController(nodeRuntime, subscriptions, overloadService,
                imageConfigService, statusService, imageStore, mock(RuntimeManager.class));
    }

    private ControlCommand.ImageConfig command(String rootDir, Integer keepDays, String baseUrl, Integer diskWarn) {
        ControlCommand.ImageConfig command = new ControlCommand.ImageConfig();
        command.setRootDir(rootDir);
        command.setKeepDays(keepDays);
        command.setAccessBaseUrl(baseUrl);
        command.setDiskWarnPercent(diskWarn);
        return command;
    }

    @Test
    void 只带磁盘水位时正常生效() {
        R<Map<String, Object>> result = newController().imageConfig(command(null, null, null, 20));

        assertThat(result.code()).isEqualTo(FrameConstants.CODE_OK);
        assertThat(result.data()).containsEntry("diskWarnPercent", 20);
        verify(frameNodeMapper).updateDiskWarnPercent(anyString(), anyInt());
        assertThat(resourceProbe.warnPercent()).isEqualTo(20);
    }



    @Test
    void 带keepDays时整条拒绝() {
        R<Map<String, Object>> result = newController().imageConfig(command(null, 3, null, null));

        assertThat(result.code()).isEqualTo(FrameConstants.CODE_BAD_REQUEST);
        assertThat(String.valueOf(result.msg())).contains("keepDays");
        assertThat(String.valueOf(result.msg())).contains("b_frame_task.image_keep_days");
    }

    @Test
    void 带accessBaseUrl时整条拒绝() {
        R<Map<String, Object>> result =
                newController().imageConfig(command(null, null, "http://img.example.com", null));

        assertThat(result.code()).isEqualTo(FrameConstants.CODE_BAD_REQUEST);
        assertThat(String.valueOf(result.msg())).contains("accessBaseUrl");
    }

    @Test
    void 三个废弃字段同时出现时一次说清() {
        R<Map<String, Object>> result = newController().imageConfig(command("/x", 9, "http://y", 10));

        assertThat(result.code()).isEqualTo(FrameConstants.CODE_BAD_REQUEST);
        String message = String.valueOf(result.msg());
        assertThat(message).contains("rootDir").contains("keepDays").contains("accessBaseUrl");
    }

    @Test
    void 空白字符串不算下发() {
        R<Map<String, Object>> result = newController().imageConfig(command("   ", null, "", 25));

        assertThat(result.code()).isEqualTo(FrameConstants.CODE_OK);
        assertThat(result.data()).containsEntry("diskWarnPercent", 25);
    }

    @Test
    void 水位越界时拒绝而不是静默忽略() {
        assertThat(newController().imageConfig(command(null, null, null, 0)).code())
                .isEqualTo(FrameConstants.CODE_BAD_REQUEST);
        assertThat(newController().imageConfig(command(null, null, null, 100)).code())
                .isEqualTo(FrameConstants.CODE_BAD_REQUEST);
        assertThat(newController().imageConfig(command(null, null, null, -5)).code())
                .isEqualTo(FrameConstants.CODE_BAD_REQUEST);
    }

    @Test
    void 一个字段都不带时返回当前值且不回显废弃项() {
        R<Map<String, Object>> result = newController().imageConfig(command(null, null, null, null));

        assertThat(result.code()).isEqualTo(FrameConstants.CODE_OK);
        assertThat(result.data()).containsKeys("rootDir", "diskWarnPercent");
        assertThat(result.data())
                .as("成功响应里不该再出现 keepDays/accessBaseUrl 这种「像已生效」的回显")
                .doesNotContainKeys("keepDays", "accessBaseUrl");
    }
}
