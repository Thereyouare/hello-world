package plus.fire.frame.modules.image.service;

/**
 * 图片清理契约：按每条抽帧记录自己的保留天数清理磁盘图片文件，不删库记录。
 */
public interface ImageCleanupService {

    /** 定时任务入口：按配置决定是否执行，并自行处理异常 */
    void scheduledClean();

    /**
     * 删除已到期的图片文件。
     *
     * @return 删除张数
     */
    int cleanExpired() throws Exception;
}
