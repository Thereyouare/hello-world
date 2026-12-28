package plus.fire.frame.modules.capture.entity;

import lombok.Builder;
import lombok.Data;

/**
 * @author dongwei
 * @version Request.java, v0.1 2026年 12月 18日 10:41 dongwei Exp $ 
 */
@Data
@Builder
public class Request {

    private String url;
    private String streamType;
    private int grabCount;
    private int imageWidth;
    private int imageHeight;
    private int imageQuality;
    private int connectTimeoutSeconds;
    private int readTimeoutSeconds;
    /** 同一任务内多帧之间的间隔（秒），0 表示连拍 */
    private int intervalSeconds;

}
