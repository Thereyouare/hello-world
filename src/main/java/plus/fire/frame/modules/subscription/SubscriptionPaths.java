package plus.fire.frame.modules.subscription;

import plus.fire.frame.common.utils.FramePaths;
import plus.fire.frame.config.properties.FrameProperties;

import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * 订阅清单的路径规则——「清单文件放哪」只在这里定义一次。
 *
 * <p>规则：{@code frame.control.topic-dir} 有值就用它；留空表示"落在 jar 旁边"，
 * 回落到 {@link FramePaths#nodeDir()}。规则集中在订阅域，存放在读写两端都引用同一方法，
 * 避免落盘与读取各自拼一次路径后出现"写得进去读不出来"。</p>
 */
public final class SubscriptionPaths {

    private SubscriptionPaths() {
    }

    /** topics.json 的绝对路径（父目录不保证存在，由 Store 负责创建） */
    public static Path topicsFile(FrameProperties properties) {
        String dir = properties.getControl().getTopicDir();
        if (dir == null || dir.isBlank()) {
            // topic-dir 留空即约定落在 jar 旁边（{jar 目录}/node）
            dir = FramePaths.nodeDir().toString();
        }
        return Paths.get(dir).toAbsolutePath().normalize().resolve("topics.json");
    }
}
