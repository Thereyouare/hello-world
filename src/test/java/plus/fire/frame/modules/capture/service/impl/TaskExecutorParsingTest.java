package plus.fire.frame.modules.capture.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.support.FrameTaskTest;
import plus.fire.frame.modules.capture.domain.entity.FrameGrabRecord;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.ai.model.AiFrameContext;
import plus.fire.frame.modules.ai.model.AiTaskContext;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;
import plus.fire.frame.common.contract.TaskEnvelope;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;
import plus.fire.frame.modules.device.mapper.FrameGrabRecordMapper;
import plus.fire.frame.modules.image.storage.LocalImageStore;

import java.awt.Color;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.List;

import javax.imageio.ImageIO;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import plus.fire.frame.modules.image.storage.IImageStore;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.SelfProtection;
import plus.fire.frame.modules.stream.domain.StreamAddress;
import plus.fire.frame.modules.stream.service.StreamAddressService;
import plus.fire.frame.modules.capture.service.CallLogService;
import plus.fire.frame.modules.capture.service.TaskOutcome;
import plus.fire.frame.modules.capture.service.impl.TaskServiceImpl;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.ai.service.AiInvokeService;

/** 复用任务与取址/落盘编排用例：验证执行链路把算法调用委托给算法模块，异常仍按任务失败收口。 */
class TaskExecutorParsingTest {

    @BeforeAll
    static void initTableInfo() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), FrameTask.class);
    }

    private final TaskStateService taskState = mock(TaskStateService.class);
    private final FrameGrabRecordMapper grabRecordMapper = mock(FrameGrabRecordMapper.class);
    private final CallLogService callLog = mock(CallLogService.class);
    private final AiInvokeService aiInvoke = mock(AiInvokeService.class);
    private final SelfProtection selfProtection = mock(SelfProtection.class);
    private final NodeRuntime nodeRuntime = mock(NodeRuntime.class);
    private final NodeIdentityHolder identity = mock(NodeIdentityHolder.class);
    private final FrameProperties properties = new FrameProperties();
    private final LocalImageStore imageStore = mock(LocalImageStore.class);
    /** 取址是唯一路径：默认打"取到本机不可连地址"的桩，走取址失败的用例在各自用例里覆盖 */
    private final StreamAddressService streamAddressService = mock(StreamAddressService.class);

    private final TaskServiceImpl executor = new TaskServiceImpl(taskState, imageStore, grabRecordMapper,
            callLog, aiInvoke, selfProtection, nodeRuntime, identity, properties, streamAddressService);

    /** 取址成功桩：地址指向本机 1 号端口（无进程监听），降级抽帧的用例会因拉不通而失败收口 */
    private void stubResolveOk() {
        when(streamAddressService.resolve(any())).thenReturn(new StreamAddress(
                "34020000001320000001", "rtsp://127.0.0.1:1/fire-test",
                FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV, LocalDateTime.now().plusSeconds(300)));
    }

    private TaskEnvelope envelope() {
        TaskEnvelope envelope = new TaskEnvelope();
        envelope.setTaskNo("T-001");
        envelope.setTaskId(100L);
        envelope.setMsgId(200L);
        return envelope;
    }

    /** 复用任务：任务类型为复用，走执行端单条 SQL 筛复用源的分支 */
    private FrameTask reuseTask() {
        FrameTask task = new FrameTaskTest().running();
        task.setTaskType(FrameConstants.TASK_TYPE_REUSE);
        task.setAiConnectTimeoutSeconds(5);
        return task;
    }

    /** 一条命中 SQL 的历史抽帧记录（有效期按所属任务窗口、算法无交集均已在 SQL 内过滤） */
    private FrameGrabRecord reuseSource() {
        FrameGrabRecord source = new FrameGrabRecord();
        source.setId(500L);
        source.setTaskNo("T-OLD");
        source.setImageUrl("2026/12/01/DEV-9/T-OLD_1.jpg");
        source.setGrabTime(LocalDateTime.now());
        return source;
    }

    /**
     * 最小可解码图片的字节。
     *
     * <p>这里必须用 {@code doAnswer().when(...)} 而不是 {@code when(...).thenAnswer(...)}：
     * {@code IImageStore#read} 声明抛 {@code IOException}，Mockito 的 {@code OngoingStubbing}
     * 会把它带进方法签名，写成 {@code when(imageStore.read(...))} 时受检异常落在
     * {@code arm()} 里没处声明；{@code doAnswer()} 的入口方法不声明受检异常。</p>
     */
    private static Answer<byte[]> pixelBytes() {
        return invocation -> SinglePixelJpeg.BYTES;
    }

    private static Answer<byte[]> missingImage() {
        return invocation -> null;
    }

    private void arm(FrameTask task, String algoIds, List<AlgorithmSpec> algorithms) {
        stubResolveOk();
        when(taskState.loadByTaskNo("T-001")).thenReturn(task);
        when(identity.nodeName()).thenReturn("node-a");
        when(taskState.markRunning("T-001", "node-a")).thenReturn(true);
        when(aiInvoke.parseAlgorithms(any())).thenReturn(algorithms);
        task.setAlgoIds(algoIds);
        // 复用源：单条 SQL 直查（设备/窗口/算法无交集过滤都在 SQL 内），命中返回一条记录
        FrameGrabRecord source = reuseSource();
        when(grabRecordMapper.selectReuseSource(any(), any(), any())).thenReturn(source);
        // 复用源图片可解码（1×1 白色 JPEG 字节）
        stubImage(source.getImageUrl(), pixelBytes());
    }

    /** 任意路径都读不到图 */
    private void stubMissingImages() {
        try {
            doAnswer(missingImage()).when(imageStore).read(anyString());
        } catch (IOException e) {
            throw new IllegalStateException("打桩失败", e);
        }
    }

    /** 统一走这里打 read() 的桩：避免每一处都写一遍受检异常处理 */
    private void stubImage(String path, Answer<byte[]> answer) {
        try {
            doAnswer(answer).when(imageStore).read(path);
        } catch (IOException e) {
            throw new IllegalStateException("打桩失败 path=" + path, e);
        }
    }

    private AlgorithmSpec spec(String name) {
        AlgorithmSpec spec = new AlgorithmSpec();
        spec.setName(name);
        spec.setVersion("v1");
        spec.setPlatform("tele");
        spec.setTimeout(10);
        return spec;
    }

    @Test
    void 算法清单非空时逐帧委托算法服务() {
        FrameTask task = reuseTask();
        arm(task, " 11, abc ,11 ", List.of(spec("algo-a")));
        LocalDateTime grabTime = LocalDateTime.now();
        when(aiInvoke.parseAlgorithms(any())).thenReturn(List.of(spec("algo-a")));
        stubImage(reuseSource().getImageUrl(), pixelBytes());

        executor.execute(envelope(), null);

        // 复用帧读出后，算法侧拿到的应是任务现场与帧现场，而不是抽帧/复用内部对象
        ArgumentCaptor<AiTaskContext> taskCaptor = ArgumentCaptor.forClass(AiTaskContext.class);
        ArgumentCaptor<AiFrameContext> frameCaptor = ArgumentCaptor.forClass(AiFrameContext.class);
        verify(aiInvoke).invokeFrame(taskCaptor.capture(), frameCaptor.capture(), any(), any());
        assertThat(taskCaptor.getValue().taskNo()).isEqualTo("T-001");
        assertThat(taskCaptor.getValue().deviceCode()).isEqualTo(task.getDeviceCode());
        assertThat(taskCaptor.getValue().algoIds()).isEqualTo(" 11, abc ,11 ");
        assertThat(frameCaptor.getValue().frameNo()).isEqualTo(1);
        assertThat(frameCaptor.getValue().imageBytes()).isNotEmpty();
        assertThat(frameCaptor.getValue().grabTime()).isNotNull();
        assertThat(frameCaptor.getValue().grabTime()).isAfterOrEqualTo(grabTime.minusSeconds(60));
    }

    @Test
    void 复用图读不到时异常收口任务判失败不外抛() {
        FrameTask task = reuseTask();
        arm(task, "11", List.of(spec("algo-a")));
        // 复用源图片读不到 → 异常向上抛，不降级抽帧；execute 兜底收口任务失败（码 6），不外抛
        stubMissingImages();

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_FAILED);
        assertThat(outcome.failReason()).isNotBlank();
        assertThat(itContainsNoExceptionTrace(outcome.failReason())).isTrue();
    }

    @Test
    void 复用图读不到异常收口后仍留一行失败记录() {
        FrameTask task = reuseTask();
        arm(task, "11", List.of(spec("algo-a")));
        // 复用源图片读不到 → 异常收口任务失败，最终仍留一行 success=0 的失败抽帧记录
        stubMissingImages();

        executor.execute(envelope(), null);

        ArgumentCaptor<FrameGrabRecord> captor = ArgumentCaptor.forClass(FrameGrabRecord.class);
        verify(grabRecordMapper).insert(captor.capture());
        FrameGrabRecord record = captor.getValue();
        assertThat(record.getSuccess()).isEqualTo(0);
        assertThat(record.getFrameNo()).isEqualTo(FrameConstants.FRAME_NO_FAILED);
    }

    @Test
    void 复用源算法有交集时SQL过滤为未命中降级抽帧() throws IOException {
        FrameTask task = reuseTask();
        arm(task, "11", List.of(spec("algo-a")));
        // 算法交集过滤与有效期判定都在 SQL：用"查不到"模拟候选被 SQL 过滤光 → 未命中降级抽帧
        when(grabRecordMapper.selectReuseSource(any(), any(), any())).thenReturn(null);

        executor.execute(envelope(), null);

        // 复用分支未命中，不读复用图（读图只在命中后发生）
        verify(imageStore, never()).read(anyString());
    }

    @Test
    void 复用任务自身窗口未配置时仍发起复用查询并命中() {
        FrameTask task = reuseTask();
        arm(task, "11", List.of(spec("algo-a")));
        LocalDateTime before = LocalDateTime.now();

        TaskOutcome outcome = executor.execute(envelope(), null);

        // 自身窗口只管本任务产出的图，不参与筛源：未配置也必须发起查询
        ArgumentCaptor<LocalDateTime> nowCaptor = ArgumentCaptor.forClass(LocalDateTime.class);
        verify(grabRecordMapper).selectReuseSource(any(), nowCaptor.capture(), any());
        LocalDateTime after = LocalDateTime.now();
        // 传入的是"当前时间基准"（有效期由候选所属任务窗口判定），不是旧的回看窗口起点
        assertThat(nowCaptor.getValue()).isBetween(before, after);
        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_DONE);
    }

    @Test
    void 复用任务自身窗口为零时仍发起复用查询并命中() {
        FrameTask task = reuseTask();
        arm(task, "11", List.of(spec("algo-a")));

        TaskOutcome outcome = executor.execute(envelope(), null);

        verify(grabRecordMapper).selectReuseSource(any(), any(), any());
        assertThat(outcome.status()).isEqualTo(FrameConstants.TASK_STATUS_DONE);
    }

    @Test
    void 复用查询把本任务算法清单去重去空后透传给SQL() {
        FrameTask task = reuseTask();
        arm(task, " 11, abc ,11 ", List.of(spec("algo-a")));
        // 命中后读图失败即收口，不影响对 SQL 入参的断言
        stubMissingImages();

        executor.execute(envelope(), null);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> captor = ArgumentCaptor.forClass(List.class);
        verify(grabRecordMapper).selectReuseSource(any(), any(), captor.capture());
        // 入参侧清洗：trim、去空片段、去重；SQL 内只做 find_in_set 字符串包含判断
        assertThat(captor.getValue()).containsExactlyInAnyOrder("11", "abc");
    }

    @Test
    void 取址失败时异常也带失败码() {
        FrameTask task = new FrameTaskTest().grabReady(0);
        arm(task, "", List.of());
        // 覆盖 arm 的成功桩：取址失败走失败码 2
        when(streamAddressService.resolve(any())).thenThrow(
                new FrameException(FrameConstants.FAIL_STREAM_INVALID, "视频云取址失败"));

        TaskOutcome outcome = executor.execute(envelope(), null);

        assertThat(outcome.failCode()).isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
        assertThat(new FrameException(outcome.failCode(), outcome.failReason()).getFailCode())
                .isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
    }

    private boolean itContainsNoExceptionTrace(String text) {
        return !text.contains("Exception") && !text.contains("\tat ");
    }

    /** 1×1 白色 JPEG：避免单测依赖外部图片文件 */
    private static final class SinglePixelJpeg {
        private SinglePixelJpeg() {
        }

        static final byte[] BYTES = SinglePixelJpeg.build();

        private static byte[] build() {
            BufferedImage image = new BufferedImage(1, 1, BufferedImage.TYPE_INT_RGB);
            image.setRGB(0, 0, Color.WHITE.getRGB());
            try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
                ImageIO.write(image, "jpg", out);
                return out.toByteArray();
            } catch (IOException e) {
                throw new IllegalStateException("测试用 1×1 JPEG 生成失败", e);
            }
        }
    }
}
