package plus.fire.frame.modules.image.service;

import plus.fire.frame.common.contract.ControlCommand;
import plus.fire.frame.common.contract.R;

import java.util.Map;

/**
 * 图片参数指令执行契约：只接受磁盘告警水位一项，废弃字段一律整条拒绝。
 */
public interface ImageConfigService {

    /**
     * 应用或读取图片参数。
     *
     * @param command 下发报文；三个废弃字段任一出现即整条拒绝
     * @return 成功时 {@code data} 为当前生效值，失败时 {@code code=400} 并带回原因
     */
    R<Map<String, Object>> apply(ControlCommand.ImageConfig command);
}
