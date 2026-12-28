package plus.fire.frame.modules.image.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.R;
import plus.fire.frame.common.contract.ControlCommand;
import plus.fire.frame.modules.device.mapper.FrameNodeMapper;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.image.service.ImageConfigService;
import plus.fire.frame.modules.node.service.ResourceProbe;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 图片参数指令的执行者：只接「磁盘告警水位」一项，其余三项一律拒绝。
 *
 * <p>三处落点都已固定：图片目录跟着 jar 走、保留天数随任务行
 * （{@code b_frame_task.image_keep_days}）、访问地址由前端拼。收下这些字段却无处生效，
 * 会让下发方以为改成功了，所以宁可整条拒绝并要求改掉调用方。</p>
 */
@Slf4j
@Component
public class ImageConfigServiceImpl implements ImageConfigService {

    private final ResourceProbe resourceProbe;
    private final FrameNodeMapper frameNodeMapper;
    private final NodeIdentityHolder identityHolder;
    private final String rootPath;

    public ImageConfigServiceImpl(ResourceProbe resourceProbe,
                              FrameNodeMapper frameNodeMapper,
                              NodeIdentityHolder identityHolder) {
        this.resourceProbe = resourceProbe;
        this.frameNodeMapper = frameNodeMapper;
        this.identityHolder = identityHolder;
        this.rootPath = resourceProbe.imageRootDir();
    }

    /**
     * 应用或读取图片参数。
     *
     * @param command 下发报文；三个废弃字段任一出现即整条拒绝
     * @return 成功时 {@code data} 为当前生效值，失败时 {@code code=400} 并带回原因
     */
    public R<Map<String, Object>> apply(ControlCommand.ImageConfig command) {
        List<String> rejected = rejectedFields(command);
        if (!rejected.isEmpty()) {
            String message = "不支持下发 " + String.join("/", rejected)
                    + "：图片目录固定为 " + rootPath
                    + "，保留天数取任务 b_frame_task.image_keep_days，访问地址由前端拼接";
            log.warn("拒绝图片参数下发：{}", message);
            return R.fail(FrameConstants.CODE_BAD_REQUEST, message);
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("rootDir", rootPath);
        if (command.getDiskWarnPercent() == null) {
            // 一个字段都没带：不当作错误，回当前值让调用方对账
            data.put("diskWarnPercent", resourceProbe.warnPercent());
            log.info("图片参数未变更，返回当前值 {}", data);
            return R.ok(data);
        }
        int percent = command.getDiskWarnPercent();
        if (percent <= 0 || percent >= 100) {
            String message = "diskWarnPercent 必须在 1~99 之间，收到 " + percent;
            log.warn("拒绝图片参数下发：{}", message);
            return R.fail(FrameConstants.CODE_BAD_REQUEST, message);
        }
        resourceProbe.applyDiskWarnPercent(percent);
        frameNodeMapper.updateDiskWarnPercent(identityHolder.nodeName(), percent);
        data.put("diskWarnPercent", resourceProbe.warnPercent());
        log.info("图片参数已应用 diskWarnPercent={}", percent);
        return R.ok(data);
    }

    private static List<String> rejectedFields(ControlCommand.ImageConfig command) {
        List<String> rejected = new ArrayList<>();
        if (command.getRootDir() != null && !command.getRootDir().isBlank()) {
            rejected.add("rootDir");
        }
        if (command.getKeepDays() != null) {
            rejected.add("keepDays");
        }
        if (command.getAccessBaseUrl() != null && !command.getAccessBaseUrl().isBlank()) {
            rejected.add("accessBaseUrl");
        }
        return rejected;
    }
}
