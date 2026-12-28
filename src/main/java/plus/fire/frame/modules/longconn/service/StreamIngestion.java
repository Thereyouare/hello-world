package plus.fire.frame.modules.longconn.service;

import lombok.extern.slf4j.Slf4j;
import org.bytedeco.javacv.FFmpegFrameGrabber;
import org.bytedeco.javacv.Frame;
import org.bytedeco.javacv.Java2DFrameConverter;
import plus.fire.frame.modules.longconn.domain.exception.BufferUnavailableException;
import plus.fire.frame.modules.longconn.domain.exception.StreamConnectException;
import plus.fire.frame.modules.longconn.domain.exception.StreamReadException;
import plus.fire.frame.modules.longconn.domain.frame.BufferedFrame;
import plus.fire.frame.modules.longconn.domain.stream.StreamInfo;
import plus.fire.frame.modules.longconn.domain.stream.VideoSession;

import java.awt.Graphics2D;
import java.awt.image.BufferedImage;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 【类职责】
 * 视频会话的流读取者：一个会话有且只有一个逻辑读取者线程，FFmpeg 抓帧器的创建、启动、读取与释放都约束在该线程内完成。
 *
 * <p>线程模型：读取线程持续调用 {@code grabImage()} 维持连接并解码最新帧，写入
 * {@link StreamBufferManager}；帧处理器不直接碰抓帧器，只通过缓冲取帧。
 * 这样断流由读取线程自己发现、自己释放资源，不存在跨线程去 close 正在使用的解码器。</p>
 *
 * <p>关闭路径：{@link #close()} 只置停止标记并中断读取线程，抓帧器由读取线程在 finally 里释放；
 * 受流读取超时选项约束，阻塞读取会在超时后退出。</p>
 */
@Slf4j
public class StreamIngestion {

    private final VideoSession session;
    private final StreamBufferManager bufferManager;
    private final CountDownLatch startLatch = new CountDownLatch(1);

    private volatile boolean closed;
    private volatile boolean running;
    private volatile boolean startOk;
    private volatile String lastError;
    private volatile StreamConnectException startFailure;
    private volatile Thread readerThread;

    /** 以下两个对象仅由读取线程访问 */
    private FFmpegFrameGrabber grabber;
    private Java2DFrameConverter converter;

    /**
     * 【方法职责】
     * 绑定一个视频会话与其解码帧缓冲，构造流读取者；此时不启动线程、不创建抓帧器。
     *
     * <p>【业务行为】
     * 仅保存会话与缓冲引用，供后续 {@link #open()} 启动读取线程使用。
     *
     * <p>【前置条件】
     * 调用方必须提供非空的会话与缓冲管理器；本方法不校验。
     *
     * <p>【后置条件】
     * 会话状态未被修改，读取线程与抓帧器尚未创建。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只做关联，不负责连接建立与资源释放。
     *
     * @param session       所属视频会话，必填且非 null
     * @param bufferManager 解码帧缓冲管理器，必填且非 null
     */
    public StreamIngestion(VideoSession session, StreamBufferManager bufferManager) {
        this.session = session;
        this.bufferManager = bufferManager;
    }

    /**
     * 【方法职责】
     * 启动读取线程并等待流连接建立，让会话进入可读取状态。
     *
     * <p>【业务行为】
     * 会话先标记 CONNECTING，再以守护线程启动读取循环；随后在连接超时（配置的连接超时秒数 + 2 秒缓冲）内
     * 等待读取线程完成抓帧器启动并置成功标记。等待超时、被中断或启动失败都会关闭会话并抛出连接异常。
     *
     * <p>【前置条件】
     * 调用方必须已经为该会话换取到流地址并构造好 {@link StreamInfo}；同一实例只应调用一次。
     *
     * <p>【后置条件】
     * 成功时读取线程持续解码写入缓冲，会话状态已置为连接中/已连接、读取中；
     * 失败时读取线程被请求关闭，会话保留失败原因，缓冲被清理。
     *
     * <p>【异常语义】
     * 等待超时抛出“视频会话建立超时”，等待被中断时恢复中断标记并抛出“视频会话建立被中断”，
     * 读取线程启动失败时抛出该线程记录的连接失败原因；以上均为 {@link StreamConnectException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：修改会话连接/读取状态、启动后台读取线程。
     * 外部交互：通过 javacv 建立视频流连接。消息与任务：无。文件及资源：创建一个守护线程；失败时触发读取线程释放抓帧器。
     *
     * <p>【能力边界】
     * 本方法负责建连与启动读取线程，不负责取帧、算法调用与断流重连；重连决策由上层 RuntimeManager 完成。
     *
     * @throws StreamConnectException 连接建立超时、被中断或读取线程启动失败时抛出
     */
    public void open() {
        session.markConnecting();
        Thread thread = new Thread(this::readLoop, "longconn-reader-" + safeName(session.getDeviceCode()));
        thread.setDaemon(true);
        this.readerThread = thread;
        thread.start();
        StreamInfo info = session.getStreamInfo();
        long waitSeconds = Math.max(1, info.connectTimeoutSeconds()) + 2L;
        try {
            if (!startLatch.await(waitSeconds, TimeUnit.SECONDS)) {
                close();
                throw new StreamConnectException("视频会话建立超时");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            close();
            throw new StreamConnectException("视频会话建立被中断");
        }
        if (!startOk) {
            StreamConnectException failure = startFailure;
            throw failure != null ? failure : new StreamConnectException(lastError == null ? "视频会话建立失败" : lastError);
        }
    }

    /**
     * 【方法职责】
     * 读取线程主循环：建立抓帧器并持续解码最新帧写入设备缓冲，直至被关闭或流中断。
     *
     * <p>【业务行为】
     * 先创建帧转换器与 FFmpeg 抓帧器、按流类型配置超时选项并启动；启动成功后把会话标记为已连接、读取中，
     * 置成功标记并释放等待中的 {@link #open()}。随后循环读取图片帧，跳过无图像或转换失败的帧，
     * 把每帧复制成独立 RGB 图片写入缓冲并刷新最近读取时间。读取结束或异常时记录错误原因，
     * 在 finally 中释放抓帧器、更新会话读取状态并唤醒启动等待。
     *
     * <p>【前置条件】
     * 只能由 {@link #open()} 启动的读取线程执行；会话必须已带有可用的流地址与超时配置。
     *
     * <p>【后置条件】
     * 无论正常结束还是异常退出，抓帧器与转换器都会被释放，读取线程标记停止，启动等待被唤醒；
     * 启动失败时会话标记失败，非主动关闭的读取中断会话标记重连/断连。
     *
     * <p>【异常语义】
     * 读取过程中的异常在本方法内捕获并记录为上次错误，不向线程外抛出；启动失败时记录为启动异常，
     * 由 {@link #open()} 读取后转换为 {@link StreamConnectException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：修改会话连接状态、读取者状态与最近读取时间。
     * 外部交互：读取视频流并调用 javacv 解码。消息与任务：无。文件及资源：创建并最终释放帧转换器与抓帧器。
     *
     * <p>【能力边界】
     * 本方法只负责维持读取连接并按帧写入缓冲，不做抽帧节拍、规则判断、落盘、算法调用与重连。
     */
    private void readLoop() {
        StreamInfo info = session.getStreamInfo();
        converter = new Java2DFrameConverter();
        try {
            grabber = new FFmpegFrameGrabber(info.url());
            configure(grabber, info);
            grabber.start();
            session.markConnected();
            session.markReaderReading();
            startOk = true;
            running = true;
            startLatch.countDown();
            while (!closed) {
                Frame frame = grabber.grabImage();
                if (frame == null) {
                    if (!closed) {
                        lastError = "流读取结束";
                    }
                    break;
                }
                if (frame.image == null) {
                    continue;
                }
                BufferedImage decoded = converter.convert(frame);
                if (decoded == null) {
                    continue;
                }
                bufferManager.offer(session.getDeviceCode(), copyToRgb(decoded), System.currentTimeMillis());
                session.touchRead();
            }
        } catch (Exception e) {
            lastError = brief(e);
            if (!startOk) {
                startFailure = new StreamConnectException("流连接失败：" + lastError, e);
            }
        } finally {
            running = false;
            releaseGrabber();
            session.markReaderStopped();
            if (!startOk) {
                session.markFailed(lastError == null ? "流连接失败" : lastError);
            } else if (!closed) {
                session.markReaderFailed(lastError == null ? "流读取结束" : lastError);
                session.markDisconnected(lastError == null ? "流读取结束" : lastError);
            }
            startLatch.countDown();
        }
    }

    /**
     * 【方法职责】
     * 按流类型为 FFmpeg 抓帧器设置缓冲数量与连接/读取超时等参数。
     *
     * <p>【业务行为】
     * 统一设置单缓冲；流类型包含 rtsp 时启用 TCP 传输并设置连接与读写超时；
     * 包含 rtmp/flv 时设置读写超时、连接超时并开启 live 模式，避免按文件方式探测时长；
     * 其他类型只设置超时选项。超时秒数小于 1 时按 1 秒计算。
     *
     * <p>【前置条件】
     * 调用方需传入尚未启动的抓帧器与含流地址及超时配置的流信息。
     *
     * <p>【后置条件】
     * 抓帧器选项被写入，尚未启动连接。
     *
     * <p>【异常语义】
     * 不主动抛出异常；入参异常时由抓帧器自身抛出的运行时异常向上传播。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：修改抓帧器配置选项。外部交互：无（未启动连接）。
     * 消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只设置选项，不启动、不停止抓帧器，也不校验流地址合法性。
     *
     * @param grabber 待配置的抓帧器，必填且非 null，尚未 start
     * @param info    流信息，必填且非 null；其流类型与超时秒数可为空，空类型按通用分支处理
     */
    private static void configure(FFmpegFrameGrabber grabber, StreamInfo info) {
        grabber.setNumBuffers(1);
        String type = info.streamType() == null ? "" : info.streamType().toLowerCase(Locale.ROOT);
        String connectMicros = String.valueOf(Math.max(1, info.connectTimeoutSeconds()) * 1_000_000L);
        String readMicros = String.valueOf(Math.max(1, info.readTimeoutSeconds()) * 1_000_000L);
        if (type.contains("rtsp")) {
            // RTSP 强制 TCP，避免 UDP 丢包导致画面花屏/卡死
            grabber.setOption("rtsp_transport", "tcp");
            grabber.setOption("stimeout", connectMicros);
            grabber.setOption("rw_timeout", readMicros);
        } else if (type.contains("rtmp") || type.contains("flv")) {
            grabber.setOption("rw_timeout", readMicros);
            grabber.setOption("timeout", connectMicros);
            // 直播流禁止按文件方式做时长探测
            grabber.setOption("live", "1");
        } else {
            grabber.setOption("timeout", connectMicros);
            grabber.setOption("rw_timeout", readMicros);
        }
    }

    /**
     * 【方法职责】
     * 释放读取线程持有的帧转换器与抓帧器资源。
     *
     * <p>【业务行为】
     * 转换器与抓帧器存在时分别释放并把字段置空，先关转换器再停抓帧器；
     * 释放过程中的异常只记调试日志，不向上传播。
     *
     * <p>【前置条件】
     * 应在读取线程的 finally 中调用，保证不与正在使用的解码器并发。
     *
     * <p>【后置条件】
     * 两个字段均置为 null；释放失败时资源可能未完全关闭，但不会遗留可误用的字段引用。
     *
     * <p>【异常语义】
     * 内部捕获释放异常并记录 debug 日志，不向调用方抛出。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：清空本对象的转换器与抓帧器引用。
     * 外部交互：调用 javacv 关闭抓帧器与转换器。消息与任务：无。
     * 文件及资源：释放 native 解码资源与文件/网络句柄。
     *
     * <p>【能力边界】
     * 只负责释放本读取者持有的解码资源，不修改会话状态、不清理缓冲、不停止线程。
     */
    private void releaseGrabber() {
        if (converter != null) {
            try {
                converter.close();
            } catch (RuntimeException e) {
                log.debug("关闭帧转换器异常 deviceCode={} reason={}", session.getDeviceCode(), brief(e));
            }
            converter = null;
        }
        if (grabber != null) {
            try {
                grabber.stop();
                grabber.release();
            } catch (Exception e) {
                log.debug("释放抓帧器异常 deviceCode={} reason={}", session.getDeviceCode(), brief(e));
            }
            grabber = null;
        }
    }

    /**
     * 【方法职责】
     * 从设备解码缓冲取最近一帧，供帧处理器执行一次抽帧。
     *
     * <p>【业务行为】
     * 会话已关闭时直接抛出读取异常；否则等待缓冲返回最新帧。取帧为 null 时按读取线程是否已退出或存在错误原因
     * 区分断流异常与等待超时异常。
     *
     * <p>【前置条件】
     * 调用方需保证会话已通过 {@link #open()} 建立且未关闭；本方法自行检查关闭标记。
     *
     * <p>【后置条件】
     * 成功时返回缓冲中的独立帧引用，缓冲内容不变；失败时无状态修改。
     *
     * <p>【异常语义】
     * 会话已关闭时抛出 {@link StreamReadException}；
     * 取帧超时且读取线程仍在正常运行时抛出 {@link BufferUnavailableException}；
     * 读取线程已退出或记录过错误时抛出带原因的 {@link StreamReadException}。以上均为运行时异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：等待期间阻塞调用线程（超时由参数约束）。
     * 外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只负责取帧与失败分类，不负责失效会话、触发重连，也不执行落盘与算法调用。
     *
     * @param timeoutMs 等待解码帧的最长毫秒数，透传给缓冲；非正值由缓冲收敛为 1 毫秒
     * @return 缓冲中的最新解码帧，非 null
     * @throws StreamReadException     会话已关闭或读取线程已中断/出错时抛出
     * @throws BufferUnavailableException 等待超时且读取线程仍在运行时抛出
     */
    public BufferedFrame grabFrame(long timeoutMs) {
        if (closed) {
            throw new StreamReadException("视频会话已关闭");
        }
        BufferedFrame frame = bufferManager.awaitLatest(session.getDeviceCode(), timeoutMs);
        if (frame == null) {
            if (!running || lastError != null) {
                throw new StreamReadException("流读取中断：" + (lastError == null ? "读取线程已退出" : lastError));
            }
            throw new BufferUnavailableException("等待解码帧超时");
        }
        return frame;
    }

    /**
     * 【方法职责】
     * 判断读取者当前是否处于可持续取帧状态。
     *
     * <p>【业务行为】
     * 仅当读取线程正在运行且本对象未被请求关闭时返回 true。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只反映线程与关闭标记，不检查会话连接状态，也不保证缓冲中已有帧。
     *
     * @return 读取线程在运行且未关闭时为 true，否则为 false
     */
    public boolean isRunning() {
        return running && !closed;
    }

    /**
     * 【方法职责】
     * 返回读取线程最近一次记录的失败原因。
     *
     * <p>【业务行为】
     * 直接返回上次错误文本；从未出错时为 null。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只返回读取层错误摘要，不包含会话连接状态与上层重连信息。
     *
     * @return 读取错误摘要，可能为 null
     */
    public String getLastError() {
        return lastError;
    }

    /**
     * 【方法职责】
     * 返回本读取者绑定的视频会话。
     *
     * <p>【业务行为】
     * 直接返回构造时传入的会话引用。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只返回引用，不对会话做存活或连接校验。
     *
     * @return 所属会话，非 null
     */
    public VideoSession getSession() {
        return session;
    }

    /**
     * 【方法职责】
     * 请求关闭读取者：置停止标记、中断读取线程并清理该设备缓冲。
     *
     * <p>【业务行为】
     * 置关闭与停止运行标记；读取线程存在且不是当前线程时中断它并最多等待 2 秒收尾，
     * 不直接操作抓帧器（抓帧器由读取线程在 finally 释放）；最后清理设备解码缓冲。
     *
     * <p>【前置条件】
     * 任意线程可调用，且可重复调用；若在读取线程内部调用，则只置标记不自我中断与等待。
     *
     * <p>【后置条件】
     * 关闭标记生效，读取线程被请求退出并大概率已完成收尾；设备缓冲被清空；
     * 抓帧器是否已释放取决于读取线程能否在 2 秒内完成收尾。
     *
     * <p>【异常语义】
     * 等待收尾被中断时恢复当前线程中断标记，不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：设置关闭标记与运行标记、清空设备缓冲。
     * 外部交互：无（不直接操作抓帧器）。消息与任务：无。
     * 文件及资源：中断读取线程，可能触发读取线程释放解码资源；最多阻塞调用线程 2 秒。
     *
     * <p>【能力边界】
     * 只负责请求关闭与等待收尾，不负责会话状态标记（由调用方完成），也不负责重连。
     */
    public void close() {
        closed = true;
        running = false;
        Thread thread = readerThread;
        if (thread != null && thread != Thread.currentThread()) {
            thread.interrupt();
            try {
                thread.join(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        bufferManager.clear(session.getDeviceCode());
    }

    /**
     * 【方法职责】
     * 把解码得到的图片复制为独立的 RGB 图片，避免与转换器复用缓冲发生覆盖。
     *
     * <p>【业务行为】
     * 新建同尺寸的 TYPE_INT_RGB 图片并用 Graphics2D 绘制源图，绘制后释放绘图上下文并返回副本；
     * 源图本身类型是否为 RGB 不影响结果格式。
     *
     * <p>【前置条件】
     * 调用方需传入非空源图片；源图尺寸应大于 0。
     *
     * <p>【后置条件】
     * 返回一张与源图内容一致、与其像素缓冲不共享的新图片；源图保持不变。
     *
     * <p>【异常语义】
     * 不主动抛出异常；源图为 null 时调用其方法会抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。
     * 文件及资源：分配一张新的图片缓冲并在绘制后释放绘图上下文。
     *
     * <p>【能力边界】
     * 只做复制与格式统一，不做缩放、编码与质量压缩。
     *
     * @param source 转换器产出的源图片，必填且非 null
     * @return 独立的 RGB 图片副本，非 null
     */
    private static BufferedImage copyToRgb(BufferedImage source) {
        if (source.getType() == BufferedImage.TYPE_INT_RGB) {
            // 转换器返回的图片会被复用，必须复制后才能交给缓冲
            BufferedImage copy = new BufferedImage(source.getWidth(), source.getHeight(), BufferedImage.TYPE_INT_RGB);
            Graphics2D g = copy.createGraphics();
            try {
                g.drawImage(source, 0, 0, null);
            } finally {
                g.dispose();
            }
            return copy;
        }
        BufferedImage copy = new BufferedImage(source.getWidth(), source.getHeight(), BufferedImage.TYPE_INT_RGB);
        Graphics2D g = copy.createGraphics();
        try {
            g.drawImage(source, 0, 0, null);
        } finally {
            g.dispose();
        }
        return copy;
    }

    /**
     * 【方法职责】
     * 把设备编码清洗为可安全拼入线程名的片段。
     *
     * <p>【业务行为】
     * 空值或空白返回固定片段“device”；否则把非字母、数字、点、下划线、连字符的字符替换为下划线，
     * 替换后为空同样回退为“device”。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改入参，返回非空片段。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只用于线程名等展示用途，不作为文件路径或业务键使用。
     *
     * @param value 原始设备编码，可为 null 或空白
     * @return 清洗后的非空名称片段，最小长度为 1
     */
    private static String safeName(String value) {
        if (value == null || value.isBlank()) {
            return "device";
        }
        String cleaned = value.replaceAll("[^A-Za-z0-9._-]", "_");
        return cleaned.isEmpty() ? "device" : cleaned;
    }

    /**
     * 【方法职责】
     * 把异常压缩为不超过 200 字符的简短原因文本，用于错误字段与日志。
     *
     * <p>【业务行为】
     * 异常消息为 null 时返回异常类简单名；消息超长时截取前 200 个字符。
     *
     * <p>【前置条件】
     * 调用方需传入非空异常对象。
     *
     * <p>【后置条件】
     * 不修改异常对象，返回非空文本。
     *
     * <p>【异常语义】
     * 不抛出异常；入参为 null 时抛出 {@link NullPointerException}。
     *
     * <p>【副作用】
     * 数据持久化：无。状态变化：无。外部交互：无。消息与任务：无。文件及资源：无。
     *
     * <p>【能力边界】
     * 只提取原因，不做异常分类与错误码映射。
     *
     * @param e 待摘要的异常，必填且非 null
     * @return 异常类名或截断后的消息文本，长度不超过 200
     */
    private static String brief(Throwable e) {
        String msg = e.getMessage();
        if (msg == null) {
            return e.getClass().getSimpleName();
        }
        return msg.length() > 200 ? msg.substring(0, 200) : msg;
    }
}
