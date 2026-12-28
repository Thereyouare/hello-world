package plus.fire.frame;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;
import plus.fire.frame.config.properties.FrameProperties;

/**
 * 数据采集面执行端启动类。
 *
 * <p>一条任务的生命周期：Kafka 信件封叫醒 → 回 b_frame_task 取参数 → 拉流抽帧 → 图片落本地磁盘
 * → 调算法 → 写抽帧记录与调用记录 → 回写任务状态与消息状态 → 再发一通结果信封。</p>
 */
@Slf4j
@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(FrameProperties.class)
public class FrameExtractApplication {

    public static void main(String[] args) {
        SpringApplication.run(FrameExtractApplication.class, args);
        log.info("========== 数据采集面执行端启动完成 ==========");
    }
}
