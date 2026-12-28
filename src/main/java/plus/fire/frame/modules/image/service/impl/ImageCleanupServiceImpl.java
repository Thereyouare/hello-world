package plus.fire.frame.modules.image.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import plus.fire.frame.modules.image.service.ImageCleanupService;
import plus.fire.frame.modules.image.storage.LocalImageStore;

/**
 * 图片清理：按每条记录自己的保留天数清理，不再读全局 keep-days。
 *
 * <p>落盘时把任务快照的 {@code image_keep_days} 一起写进 {@code b_frame_grab_record}，
 * 清理时逐行比较 {@code create_time + image_keep_days < now()}，到期就删磁盘文件；
 * 记录未声明保留天数（为空）时按默认保留天数兜底，默认值由本类常量经查询参数传入，不写死在 SQL 文本中；
 * 0/负数保留天数按本行值直接判定为立即到期。库里的记录不删（保留审计与统计口径）。
 * 每天凌晨跑一次，单次最多处理一批，循环到没有到期行。</p>
 */
@Slf4j
@Component
public class ImageCleanupServiceImpl implements ImageCleanupService {

    private static final int BATCH = 500;
    /**
     * 图片记录未声明保留天数（image_keep_days 为空）时的默认保留天数。
     *
     * <p>保留天数为空的记录仍需兜底过期判断，默认 7 天；默认值放在本常量并经查询参数传入 SQL，
     * 避免默认业务规则以字面量散落在 SQL 文本中。</p>
     */
    private static final int DEFAULT_IMAGE_KEEP_DAYS = 7;

    private final LocalImageStore imageStore;
    private final FrameGrabRecordMapper grabRecordMapper;
    private final FrameProperties properties;

    public ImageCleanupServiceImpl(LocalImageStore imageStore, FrameGrabRecordMapper grabRecordMapper,
                               FrameProperties properties) {
        this.imageStore = imageStore;
        this.grabRecordMapper = grabRecordMapper;
        this.properties = properties;
    }

    @Scheduled(cron = "${frame.clean.cron}")
    public void scheduledClean() {
        if (!Boolean.TRUE.equals(properties.getClean().getEnabled())) {
            return;
        }
        // cleanExpired() 显式 throws Exception，就地处理：定时任务不能因一次清理失败停掉后续调度
        try {
            int removed = cleanExpired();
            log.info("过期图片清理完成，删除图片 {} 张", removed);
        } catch (Exception e) {
            log.error("过期图片清理失败：{}", e.getMessage(), e);
        }
    }

    /** 删除已到期的图片文件，返回删除张数 */
    public int cleanExpired() throws Exception {
        int removed = 0;
        while (true) {
            List<String> urls = grabRecordMapper.selectExpiredImageUrls(BATCH, DEFAULT_IMAGE_KEEP_DAYS);
            if (urls.isEmpty()) {
                return removed;
            }
            for (String relative : urls) {
                if (relative == null || relative.isBlank()) {
                    continue;
                }
                if (imageStore.delete(relative)) {
                    removed++;
                    pruneEmptyParents(relative);
                }
            }
            // 整批都删不动（文件已不存在）时避免死循环：下一次查询会把同样的行再取出来
            if (urls.size() < BATCH) {
                return removed;
            }
        }
    }

    /** 图片删掉后把空的 设备/日/月/年 目录一路收掉，避免目录树无限膨胀 */
    private void pruneEmptyParents(String relative) {
        Path file = imageStore.absolute(relative);
        if (file == null) {
            return;
        }
        Path dir = file.getParent();
        Path root = imageStore.rootPath();
        while (dir != null && dir.startsWith(root) && !dir.equals(root)) {
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir)) {
                if (stream.iterator().hasNext()) {
                    return;
                }
            } catch (Exception e) {
                log.debug("判断目录是否为空失败 dir={}：{}", dir, e.getMessage());
                return;
            }
            // deleteIfExists 显式抛 IOException，就地处理：删不掉就停在这里，留待明天再试
            try {
                Files.deleteIfExists(dir);
            } catch (IOException e) {
                log.debug("删除空目录失败 dir={}：{}", dir, e.getMessage());
                return;
            }
            dir = dir.getParent();
        }
    }
}
