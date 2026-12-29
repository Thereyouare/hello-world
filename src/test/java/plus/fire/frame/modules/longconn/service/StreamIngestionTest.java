package plus.fire.frame.modules.longconn.service;

import org.bytedeco.javacv.FFmpegFrameRecorder;
import org.bytedeco.javacv.Java2DFrameConverter;
import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.longconn.domain.frame.BufferedFrame;
import plus.fire.frame.modules.longconn.domain.stream.StreamInfo;
import plus.fire.frame.modules.longconn.domain.stream.VideoSession;

import java.awt.Color;
import java.awt.Graphics2D;
import java.awt.image.BufferedImage;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * StreamIngestion 请求式取帧测试。
 *
 * <p>测试在临时目录用 javacv 生成一段本地 MP4 视频，再以文件流方式打开采集端读取线程，
 * 验证请求式取帧的关键行为：有请求时返回新生成的独立 RGB 图片且序号递增、
 * 流读取结束后请求快速失败、关闭后请求被拒绝、连接不存在的流时启动失败。</p>
 */
class StreamIngestionTest {

    private static final long FRAME_INTERVAL_MILLIS = 40L;

    @Test
    void 有请求时返回独立RGB图片且序号递增() throws Exception {
        TestVideo video = TestVideo.create(120);
        StreamIngestion ingestion = openIngestion(video);
        try {
            BufferedFrame first = ingestion.captureFrame(3_000L);
            BufferedFrame second = ingestion.captureFrame(3_000L);

            assertThat(first.image()).isNotNull();
            assertThat(first.image().getType()).isEqualTo(BufferedImage.TYPE_INT_RGB);
            assertThat(first.image().getWidth()).isEqualTo(video.width());
            assertThat(first.image().getHeight()).isEqualTo(video.height());
            assertThat(first.receiveTimeMillis()).isPositive();
            assertThat(first.captureTimeMillis()).isGreaterThanOrEqualTo(first.receiveTimeMillis());
            assertThat(second.sequence()).isGreaterThan(first.sequence());
            // 每次请求生成独立图片，第二次不会覆盖第一次已交付的图片
            assertThat(first.image()).isNotSameAs(second.image());
        } finally {
            ingestion.close();
            video.close();
        }
    }

    @Test
    void 没有并发请求时连续取图都成功() throws Exception {
        TestVideo video = TestVideo.create(200);
        StreamIngestion ingestion = openIngestion(video);
        try {
            // 连续三次请求：每次请求等待当前帧生成后返回，读取线程保持运行
            BufferedFrame prev = ingestion.captureFrame(3_000L);
            for (int i = 0; i < 2; i++) {
                BufferedFrame next = ingestion.captureFrame(3_000L);
                assertThat(next.sequence()).isGreaterThan(prev.sequence());
                assertThat(next.image()).isNotNull();
                prev = next;
            }
            assertThat(ingestion.isRunning()).isTrue();
        } finally {
            ingestion.close();
            video.close();
        }
    }

    @Test
    void 读取线程结束后取帧请求快速失败() throws Exception {
        TestVideo video = TestVideo.create(3);
        StreamIngestion ingestion = openIngestion(video);
        try {
            long deadline = System.currentTimeMillis() + 5_000L;
            while (ingestion.isRunning() && System.currentTimeMillis() < deadline) {
                Thread.sleep(50L);
            }
            assertThat(ingestion.isRunning()).isFalse();
            assertThatThrownBy(() -> ingestion.captureFrame(1_000L))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("流读取中断");
        } finally {
            ingestion.close();
            video.close();
        }
    }

    @Test
    void 关闭后再取帧抛出会话已关闭() throws Exception {
        TestVideo video = TestVideo.create(100);
        StreamIngestion ingestion = openIngestion(video);
        ingestion.close();
        try {
            assertThatThrownBy(() -> ingestion.captureFrame(500L))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("视频会话已关闭");
        } finally {
            video.close();
        }
    }

    @Test
    void 连接不存在的流时启动失败并抛出连接异常() {
        String url = "rtsp://127.0.0.1:1/not-exists";
        StreamInfo info = new StreamInfo(url, "rtsp", 1, 1);
        VideoSession session = new VideoSession("s-bad", "DEV-BAD", info, 1);
        StreamIngestion ingestion = new StreamIngestion(session);
        long begin = System.nanoTime();
        assertThatThrownBy(ingestion::open)
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("视频会话建立");
        long elapsedSeconds = (System.nanoTime() - begin) / 1_000_000_000L;
        assertThat(elapsedSeconds).isLessThan(10L);
    }

    /**
     * 用临时文件 MP4 打开读取线程并等待建连成功。
     */
    private static StreamIngestion openIngestion(TestVideo video) {
        // Windows 盘符路径直接交给 ffmpeg，file:/// 形式会被 ffmpeg 拒绝
        StreamInfo info = new StreamInfo(video.file().toAbsolutePath().toString(), "mp4", 5, 5);
        VideoSession session = new VideoSession("s-1", "DEV-1", info, 1);
        StreamIngestion ingestion = new StreamIngestion(session);
        ingestion.open();
        return ingestion;
    }

    /**
     * 测试视频夹具：用 javacv 录制一段本地 MP4，并在测试结束后清理临时目录。
     */
    private static final class TestVideo {

        private static final int WIDTH = 64;
        private static final int HEIGHT = 48;

        private final Path dir;
        private final Path file;

        private TestVideo(Path dir, Path file) {
            this.dir = dir;
            this.file = file;
        }

        static TestVideo create(int frameCount) throws Exception {
            Path dir = Files.createTempDirectory("longconn-ingestion-test-");
            Path file = dir.resolve("sample.mp4");
            FFmpegFrameRecorder recorder = new FFmpegFrameRecorder(file.toFile(), WIDTH, HEIGHT);
            recorder.setFormat("mp4");
            recorder.setFrameRate(25.0);
            recorder.setVideoCodecName("mpeg4");
            Java2DFrameConverter converter = new Java2DFrameConverter();
            recorder.start();
            try {
                for (int i = 0; i < frameCount; i++) {
                    BufferedImage image = new BufferedImage(WIDTH, HEIGHT, BufferedImage.TYPE_INT_RGB);
                    Graphics2D g = image.createGraphics();
                    try {
                        g.setColor(Color.getHSBColor((i % 20) / 20.0f, 0.7f, 0.8f));
                        g.fillRect(0, 0, WIDTH, HEIGHT);
                        g.setColor(Color.WHITE);
                        g.drawString(String.valueOf(i), 4, 16);
                    } finally {
                        g.dispose();
                    }
                    recorder.record(converter.convert(image));
                    Thread.sleep(FRAME_INTERVAL_MILLIS);
                }
            } finally {
                recorder.stop();
                recorder.release();
                converter.close();
            }
            return new TestVideo(dir, file);
        }

        Path file() {
            return file;
        }

        int width() {
            return WIDTH;
        }

        int height() {
            return HEIGHT;
        }

        void close() throws Exception {
            try (Stream<Path> walk = Files.walk(dir)) {
                walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (Exception ignored) {
                        // 临时目录清理失败不影响测试结论
                    }
                });
            }
        }
    }
}
