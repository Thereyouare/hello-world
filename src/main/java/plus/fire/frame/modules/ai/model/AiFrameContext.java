package plus.fire.frame.modules.ai.model;

import java.time.LocalDateTime;

/**
 * 算法调用所需的帧级现场：由任务执行链路组装后传入，算法模块不反向依赖帧载体。
 *
 * @param frameNo      帧号
 * @param imageBytes   图片原始字节
 * @param relativePath 图片落盘相对路径
 * @param grabTime     图片抓取时间
 */
public record AiFrameContext(int frameNo,
                             byte[] imageBytes,
                             String relativePath,
                             LocalDateTime grabTime) {
}
