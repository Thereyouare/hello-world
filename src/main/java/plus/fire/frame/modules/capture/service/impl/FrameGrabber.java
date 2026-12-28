package plus.fire.frame.modules.capture.service.impl;

import lombok.Builder;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.bytedeco.javacv.FFmpegFrameGrabber;
import org.bytedeco.javacv.Frame;
import org.bytedeco.javacv.Java2DFrameConverter;

import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.modules.capture.entity.Request;

import javax.imageio.IIOImage;
import javax.imageio.ImageIO;
import javax.imageio.ImageWriteParam;
import javax.imageio.ImageWriter;
import javax.imageio.stream.ImageOutputStream;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * 拉流抽帧——<b>把一路视频流变成 N 张 JPEG</b>，执行端最消耗 CPU 与网络的一段。
 *
 * <h2>在整条链路上的位置</h2>
 * <pre>
 *   TaskServiceImpl#grab → FrameGrabber.grab(request) → N 个 GrabbedFrame（字节+宽高）
 *                      ↓ 由 TaskServiceImpl 落盘并写 b_frame_grab_record
 * </pre>
 * <p>本类<b>不碰数据库、不碰文件系统</b>：只负责"连上流、抓帧、缩放、编码成 jpg 字节"。
 * 落盘与记录由调用方做，这样压测时可以单独驱它，也便于单元测试。</p>
 *
 * <h2>为什么不用 FFmpegFrameGrabber 的常规 API（压测验证过）</h2>
 * <ul>
 *   <li>{@code start()} 会持有 avcodec 的<b>类级全局锁</b>：多线程并发拉流会互相排队，
 *       几百路并发时启动阶段能堵成串行。必须走 {@code startUnsafe()}。</li>
 *   <li>{@code release()} 同理，单次关流最坏能拖到几百秒（等 FFmpeg 内部超时）。
 *       必须走 {@code releaseUnsafe()}。</li>
 * </ul>
 * <p>代价是要自己保证同一时刻不会有别的线程在用 unsafe 的方法操作同一个 grabber——
 * 本类的每个 grabber 都是方法内局部变量，用完即弃，天然满足。</p>
 *
 * <h2>失败语义</h2>
 * <p>抽帧失败<b>不重投</b>（重投会让控制面以为节点在反复失败），失败原因由调用方写进
 * {@code b_frame_call_log}。FFmpeg 的原始报错（如 {@code avformat_open_input() error -34}）
 * 会被尽量保留下来——排查"为什么拉流失败"全靠这句话。</p>
 */
@Slf4j
public final class FrameGrabber {

    private FrameGrabber() {
    }


    @Data
    @Builder
    public static class GrabbedFrame {
        private int frameNo;
        private byte[] bytes;
        private int width;
        private int height;
        private int grabCostMs;
        private int decodeCostMs;
        private int encodeCostMs;
    }

    /**
     * 一次拉流连拍多帧（流程：连接 → 循环「取帧 → 解码缩放 → 编码」→ 关流）。
     *
     * <p>每一帧记三个耗时（grab/decode/encode），落进 {@code b_frame_grab_record}，
     * 用来定位"慢在等流、慢在解码还是慢在编码"——三者的优化手段完全不同。</p>
     *
     * <p>任何一帧失败都抛 {@link FrameException}，<b>已经拿到的帧一并丢弃</b>：
     * 一个任务要么完整产出 N 帧，要么整体判失败，避免控制面看到"缺帧但成功"的任务。</p>
     *
     * <p>帧间隔由任务快照的 {@code interval_seconds} 决定；间隔期间用 {@link #dropBacklog}
     * 把积压的帧丢掉，否则再取帧时会瞬间追上刚才睡过去的那段时间，抓到一串同一时刻的画面。</p>
     *
     * <p>finally 里一定要关流：不关会泄漏 FFmpeg 连接与本地端口，几百路跑下来就耗尽句柄。</p>
     *
     * <p>【前置条件】调用方保证 request 非 null 且已按任务快照填好地址/张数/宽高/超时；
     * 本方法自校验流地址非空（createGrabber）。</p>
     *
     * <p>【后置条件】成功返回后帧字节与耗时已在内存清单中；不写任何库、不落任何文件，
     * 落盘与登记由调用方完成；失败抛异常时无任何残留状态（grabber 已在 finally 关闭）。</p>
     *
     * <p>【异常语义】连接/取帧/解码失败转 FAIL_GRAB_TIMEOUT，编码失败与中断转 FAIL_PROCESS_ERROR，
     * 地址为空转 FAIL_STREAM_INVALID；FFmpeg 原话截 200 拼进文案；不吞、不重试、不重投。</p>
     *
     * <p>【副作用】无：不写库、不写文件、不发消息；唯一的外部交互是按地址连接视频流。</p>
     *
     * <p>【能力边界】只负责"流 → JPEG 字节清单"；落盘、b_frame_grab_record 登记、
     * 失败留痕、重试与换址决策全部归调用方 TaskServiceImpl。</p>
     *
     * @param request 拉流参数（地址/协议/张数/宽高/质量/超时/帧间隔），必填
     * @return 完整产出的 N 帧（字节 + 宽高 + 三阶段耗时）；任何一帧失败即整体抛异常、不返回残缺清单
     * @throws FrameException 连接失败/取帧为空/解码失败/图片编码失败/被中断，
     *                        失败码见 FAIL_GRAB_TIMEOUT / FAIL_PROCESS_ERROR / FAIL_STREAM_INVALID
     */
    public static List<GrabbedFrame> grab(Request request) {
        List<GrabbedFrame> frames = new ArrayList<>();
        int grabCount = request.getGrabCount();
        // 宽高 ≤0 视为"不缩放"，直接透传给 convert 判断；负数无需归零，convert 只判 ≤0
        int width = request.getImageWidth();
        int height = request.getImageHeight();
        int quality = normalizeQuality(request.getImageQuality());

        FFmpegFrameGrabber grabber = createGrabber(request);
        Java2DFrameConverter converter = new Java2DFrameConverter();
        boolean started = false;
        try {
            try {
                grabber.startUnsafe();
            } catch (FFmpegFrameGrabber.Exception e) {
                throw new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT, "拉流连接失败：" + brief(e), e);
            }
            started = true;
            for (int i = 0; i < grabCount; i++) {
                long grabStart = System.currentTimeMillis();
                Frame frame;
                try {
                    frame = grabber.grabImage();
                } catch (FFmpegFrameGrabber.Exception e) {
                    throw new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT, "取帧失败：" + brief(e), e);
                }
                int grabCost = (int) (System.currentTimeMillis() - grabStart);
                if (frame == null) {
                    throw new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT, "取帧为空（流无图像或被对端关闭）");
                }
                long decodeStart = System.currentTimeMillis();
                BufferedImage image = convert(converter, frame, width, height);
                int decodeCost = (int) (System.currentTimeMillis() - decodeStart);
                if (image == null) {
                    throw new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT, "解码失败（帧格式不支持）");
                }
                long encodeStart = System.currentTimeMillis();
                byte[] bytes = encode(image, quality);
                int encodeCost = (int) (System.currentTimeMillis() - encodeStart);
                frames.add(GrabbedFrame.builder()
                        .frameNo(i + 1)
                        .bytes(bytes)
                        .width(image.getWidth())
                        .height(image.getHeight())
                        .grabCostMs(grabCost)
                        .decodeCostMs(decodeCost)
                        .encodeCostMs(encodeCost)
                        .build());
                if (i < grabCount - 1 && request.getIntervalSeconds() > 0) {
                    sleep(request.getIntervalSeconds() * 1000L);
                    dropBacklog(grabber, request.getIntervalSeconds());
                }
            }
            return frames;
        } finally {
            close(grabber, started, converter);
        }
    }

    /**
     * 按请求参数构造 FFmpeg 拉流器：设置缓冲、协议参数与超时，不连接。
     *
     * <p>协议参数按流类型分支：rtsp 走 tcp 并关掉一切自动重连（重连会在后台悄悄换地址，
     * 让"这条流坏了"的判断失真）；rtmp/flv 设 live 模式；本地文件/mp4 不设网络参数。</p>
     *
     * @param request 拉流参数，流地址必填（空抛 FAIL_STREAM_INVALID）
     * @return 已配置好选项的 grabber，尚未 start
     * @throws FrameException 流地址为空（FAIL_STREAM_INVALID）
     */
    private static FFmpegFrameGrabber createGrabber(Request request) {
        String url = request.getUrl();
        if (url == null || url.isBlank()) {
            throw new FrameException(FrameConstants.FAIL_STREAM_INVALID, "流地址为空");
        }
        FFmpegFrameGrabber grabber = new FFmpegFrameGrabber(url.trim());
        // 只留 1 个缓冲帧，避免积压导致取到旧画面
        grabber.setNumBuffers(1);
        int connectMs = Math.max(1, request.getConnectTimeoutSeconds()) * 1000;
        int readMs = Math.max(1, request.getReadTimeoutSeconds()) * 1000;
        String type = request.getStreamType() == null ? detectType(url) : request.getStreamType().trim().toLowerCase();
        switch (type) {
            case "rtsp" -> {
                grabber.setOption("rtsp_transport", "tcp");
                // FFmpeg 的 timeout/stimeout/rw_timeout 单位是微秒：connectMs 已是毫秒（秒×1000），
                // 再 ×1000 才到微秒，别把两处 1000 合并成一个 ×1000 当成毫秒写
                grabber.setOption("timeout", String.valueOf(connectMs * 1000L));
                grabber.setOption("stimeout", String.valueOf(connectMs * 1000L));
                grabber.setOption("rw_timeout", String.valueOf(readMs * 1000L));
                // 自动重连会在后台悄悄换地址，让「这条流坏了」的判断失真，所以全部关掉
                grabber.setOption("reconnect", "0");
                grabber.setOption("reconnect_at_eof", "0");
                grabber.setOption("reconnect_streamed", "0");
                grabber.setOption("reconnect_on_network_error", "0");
            }
            case "rtmp", "flv" -> {
                // 同上：timeout/rw_timeout 单位是微秒
                grabber.setOption("timeout", String.valueOf(connectMs * 1000L));
                grabber.setOption("rw_timeout", String.valueOf(readMs * 1000L));
                grabber.setOption("live", "1");
            }
            default -> {
                // 本地文件或 mp4 不设网络参数
            }
        }
        return grabber;
    }

    /** 按 URL 前缀/后缀嗅探流协议，未知按 mp4 处理（本地文件路径） */
    private static String detectType(String url) {
        String lower = url.toLowerCase();
        if (lower.startsWith("rtsp://")) {
            return "rtsp";
        }
        if (lower.startsWith("rtmp://")) {
            return "rtmp";
        }
        if (lower.contains(".flv")) {
            return "flv";
        }
        return "mp4";
    }

    /**
     * 转成 BufferedImage 并按目标宽高等比缩放；宽高都 ≤0 时原样返回（不缩放）。
     *
     * @return 缩放后的图像；源帧无法转换返回 null（调用方判解码失败）
     */
    private static BufferedImage convert(Java2DFrameConverter converter, Frame frame, int width, int height) {
        BufferedImage source = converter.convert(frame);
        if (source == null) {
            return null;
        }
        if (width <= 0 && height <= 0) {
            return source;
        }
        // 只给一边时按源宽高比推另一边，避免拉伸变形
        int targetW = width > 0 ? width : source.getWidth() * height / source.getHeight();
        int targetH = height > 0 ? height : source.getHeight() * width / source.getWidth();
        BufferedImage scaled = new BufferedImage(targetW, targetH, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = scaled.createGraphics();
        try {
            g.setRenderingHint(RenderingHints.KEY_INTERPOLATION, RenderingHints.VALUE_INTERPOLATION_BILINEAR);
            g.setRenderingHint(RenderingHints.KEY_RENDERING, RenderingHints.VALUE_RENDER_QUALITY);
            g.drawImage(source, 0, 0, targetW, targetH, null);
        } finally {
            g.dispose();
        }
        return scaled;
    }

    /**
     * 编码成 JPEG 字节，质量 1~100；取不到 writer 时退 ImageIO 默认写法（极少数环境）。
     *
     * @return JPEG 字节
     * @throws FrameException 编码失败（FAIL_PROCESS_ERROR），原异常文案截断进错误信息
     */
    private static byte[] encode(BufferedImage image, int quality) {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream(256 * 1024)) {
            Iterator<ImageWriter> writers = ImageIO.getImageWritersByFormatName("jpeg");
            if (!writers.hasNext()) {
                ImageIO.write(image, "jpg", out);
                return out.toByteArray();
            }
            ImageWriter writer = writers.next();
            try (ImageOutputStream ios = ImageIO.createImageOutputStream(out)) {
                writer.setOutput(ios);
                ImageWriteParam param = writer.getDefaultWriteParam();
                if (param.canWriteCompressed()) {
                    param.setCompressionMode(ImageWriteParam.MODE_EXPLICIT);
                    param.setCompressionQuality(quality / 100f);
                }
                writer.write(null, new IIOImage(image, null, null), param);
            } finally {
                writer.dispose();
            }
            return out.toByteArray();
        } catch (Exception e) {
            throw new FrameException(FrameConstants.FAIL_PROCESS_ERROR, "图片编码失败：" + brief(e), e);
        }
    }

    /** 质量钳到 1~99，越界（含 0 与 100）兜底 80；见 FrameConstants.FALLBACK_IMAGE_QUALITY 的取值说明 */
    private static int normalizeQuality(int quality) {
        return quality >= 1 && quality <= 99 ? quality : 80;
    }

    /** 按 25fps 估算积压帧数并丢弃，让睡完间隔后的下一帧是新鲜画面；丢弃失败不影响取图 */
    private static void dropBacklog(FFmpegFrameGrabber grabber, int intervalSeconds) {
        int frames = intervalSeconds * 25 + 10;
        try {
            for (int i = 0; i < frames; i++) {
                grabber.grab();
            }
        } catch (FFmpegFrameGrabber.Exception e) {
            // 丢历史帧失败不影响本帧取图，顶多下一帧拿到旧画面
            log.debug("丢弃积压帧失败：{}", e.getMessage());
        }
    }

    /** 关流：start 过走 releaseUnsafe、没 start 走 stop；关闭失败只记日志，不盖住主流程的抽帧异常 */
    private static void close(FFmpegFrameGrabber grabber, boolean started, Java2DFrameConverter converter) {
        converter.close();
        try {
            if (started) {
                grabber.releaseUnsafe();
            } else {
                grabber.stop();
            }
        } catch (FFmpegFrameGrabber.Exception e) {
            // 关闭失败不能盖住真正的抽帧异常
            log.warn("关闭拉流器失败：{}", e.getMessage());
        }
    }

    /** 睡帧间隔毫秒数；被中断恢复中断标记并转 FAIL_PROCESS_ERROR，不吞中断 */
    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FrameException(FrameConstants.FAIL_PROCESS_ERROR, "抽帧被中断", e);
        }
    }

    /** 错误文案截 200 用于失败码拼装，不带整段 FFmpeg 栈 */
    private static String brief(Throwable e) {
        String msg = e.getMessage();
        if (msg == null) {
            return e.getClass().getSimpleName();
        }
        return msg.length() > 200 ? msg.substring(0, 200) : msg;
    }
}
