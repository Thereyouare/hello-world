package plus.fire.frame.modules.stream.service.impl;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.stream.client.DeviceInfoReader;
import plus.fire.frame.modules.stream.client.StreamAddressResolver;
import plus.fire.frame.modules.stream.domain.DeviceInfo;
import plus.fire.frame.modules.stream.domain.StreamAddress;
import plus.fire.frame.modules.stream.service.StreamAddressCache;
import plus.fire.frame.modules.stream.service.StreamAddressLock;
import plus.fire.frame.modules.stream.service.StreamAddressService;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 取址入口的决策顺序：<b>本地 → Redis → 抢锁 → 锁内复查 → 真取址</b>。
 *
 * <p>这些分支的差别不在"结果对不对"，而在"打视频云的次数对不对"：缓存没生效时结果同样是成功，
 * 但视频云侧会看到并发翻倍、地址互相顶掉，最后表现为大面积失败码 2。所以每个分支都要断言
 * 「有没有取址」「有没有记计数」「锁有没有释放」。</p>
 */
class StreamAddressServiceTest {

    private static final String CODE = "DEV-001";

    private final StreamAddressResolver resolver = mock(StreamAddressResolver.class);
    private final StreamAddressCache cache = mock(StreamAddressCache.class);
    private final StreamAddressLock lock = mock(StreamAddressLock.class);
    private final DeviceInfoReader deviceInfoReader = mock(DeviceInfoReader.class);
    private final NodeRuntime nodeRuntime = mock(NodeRuntime.class);
    private final FrameProperties properties = new FrameProperties();

    private StreamAddressService service;
    private FrameTask task;

    @BeforeEach
    void setUp() {
        properties.getStreamCache().setTtlLevel(FrameConstants.TTL_LEVEL_5M);
        properties.getStreamCache().setSafeMarginRatio(0.25);
        // 重读预算用最小值：验证的是轮次与零取址语义，不验证真实退避时长
        properties.getStreamCache().setResolveRetryMax(2);
        properties.getStreamCache().setResolveRetryBackoffMs(1L);
        service = new StreamAddressServiceImpl(resolver, cache, lock, deviceInfoReader, nodeRuntime, properties);
        task = new FrameTask();
        task.setDeviceCode(CODE);
        task.setDeviceId(1L);
    }

    private static StreamAddress address() {
        return new StreamAddress(CODE, "http://x/y.flv", FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV,
                LocalDateTime.now().plusMinutes(4));
    }

    @Test
    void 本地缓存命中时不取址且不抢锁() {
        when(cache.localGet(CODE)).thenReturn(Optional.of(address()));

        StreamAddress result = service.resolve(task);

        assertThat(result.url()).isEqualTo("http://x/y.flv");
        verify(nodeRuntime).markCacheHit();
        verify(lock, never()).tryLock(anyString(), anyLong(), anyLong());
        verify(resolver, never()).fetchFlvUrl(any());
        verify(nodeRuntime, never()).markCacheMiss();
    }

    @Test
    void 本地未命中时持锁取址并写缓存后释放锁() {
        when(cache.localGet(CODE)).thenReturn(Optional.empty());
        StreamAddressLock.LockHandle handle = StreamAddressLock.LockHandle.held("token-1");
        when(lock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(handle);
        when(cache.remoteGet(CODE)).thenReturn(Optional.empty());
        when(deviceInfoReader.read(1L, CODE))
                .thenReturn(new DeviceInfo(CODE, "27011134", "RHyEo2NQshsINqnG2Pmw"));
        when(resolver.fetchFlvUrl(any())).thenReturn("http://x/y.flv");

        StreamAddress result = service.resolve(task);

        assertThat(result.url()).isEqualTo("http://x/y.flv");
        assertThat(result.streamType()).isEqualTo(FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV);
        verify(nodeRuntime).markCacheMiss();
        verify(cache).put(any(StreamAddress.class));
        verify(lock).unlock(CODE, handle);
    }

    @Test
    void 锁内复查命中Redis时不重复取址() {
        // 锁外 Redis 未命中，锁内复查命中（等锁期间别人写入了）
        when(cache.localGet(CODE)).thenReturn(Optional.empty(), Optional.empty());
        when(cache.remoteGet(CODE)).thenReturn(Optional.empty(), Optional.of(address()));
        when(lock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(StreamAddressLock.LockHandle.held("t"));

        StreamAddress result = service.resolve(task);

        assertThat(result.url()).isEqualTo("http://x/y.flv");
        verify(nodeRuntime).markCacheHit();
        verify(resolver, never()).fetchFlvUrl(any());
        verify(nodeRuntime, never()).markCacheMiss();
    }

    @Test
    void Redis命中时回填本地且不抢锁不取址() {
        when(cache.localGet(CODE)).thenReturn(Optional.empty());
        when(cache.remoteGet(CODE)).thenReturn(Optional.of(address()));

        StreamAddress result = service.resolve(task);

        assertThat(result.url()).isEqualTo("http://x/y.flv");
        verify(cache).put(any(StreamAddress.class));
        verify(nodeRuntime).markCacheHit();
        verify(lock, never()).tryLock(anyString(), anyLong(), anyLong());
        verify(resolver, never()).fetchFlvUrl(any());
        verify(nodeRuntime, never()).markCacheMiss();
    }

    @Test
    void 等锁超时后重读缓存命中时返回并回填本地() {
        // 预取 Redis 一次未命中 → 抢锁超时 → 重读第 2 轮命中
        when(cache.localGet(CODE)).thenReturn(Optional.empty(), Optional.empty(), Optional.empty());
        when(cache.remoteGet(CODE)).thenReturn(Optional.empty(), Optional.empty(), Optional.of(address()));
        when(lock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(null);

        StreamAddress result = service.resolve(task);

        assertThat(result.url()).isEqualTo("http://x/y.flv");
        verify(nodeRuntime).markLockTimeout();
        verify(nodeRuntime).markCacheHit();
        verify(cache).put(any(StreamAddress.class));
        verify(resolver, never()).fetchFlvUrl(any());
    }

    @Test
    void 等锁超时且重读预算耗尽时按地址失效收口() {
        when(cache.localGet(CODE)).thenReturn(Optional.empty());
        when(cache.remoteGet(CODE)).thenReturn(Optional.empty());
        when(lock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(null);

        assertThatThrownBy(() -> service.resolve(task))
                .isInstanceOf(FrameException.class)
                .hasMessageContaining("重读缓存")
                .satisfies(e -> assertThat(((FrameException) e).getFailCode())
                        .isEqualTo(FrameConstants.FAIL_STREAM_INVALID));
        verify(nodeRuntime).markLockTimeout();
        verify(resolver, never()).fetchFlvUrl(any());
    }

    @Test
    void 设备信息缺失按地址失效收口且释放锁() {
        when(cache.localGet(CODE)).thenReturn(Optional.empty());
        StreamAddressLock.LockHandle handle = StreamAddressLock.LockHandle.held("token-2");
        when(lock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(handle);
        when(cache.remoteGet(CODE)).thenReturn(Optional.empty());
        when(deviceInfoReader.read(1L, CODE)).thenReturn(null);

        assertThatThrownBy(() -> service.resolve(task))
                .isInstanceOf(FrameException.class)
                .hasMessageContaining("member_key");
        verify(lock).unlock(CODE, handle);
        verify(resolver, never()).fetchFlvUrl(any());
    }

    @Test
    void memberKey为空同样按地址失效收口() {
        when(cache.localGet(CODE)).thenReturn(Optional.empty());
        when(lock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(StreamAddressLock.LockHandle.held("t"));
        when(cache.remoteGet(CODE)).thenReturn(Optional.empty());
        when(deviceInfoReader.read(1L, CODE)).thenReturn(new DeviceInfo(CODE, "27011134", null));

        assertThatThrownBy(() -> service.resolve(task)).isInstanceOf(FrameException.class);
        verify(resolver, never()).fetchFlvUrl(any());
    }

    @Test
    void 取址抛异常时释放锁且不写缓存() {
        when(cache.localGet(CODE)).thenReturn(Optional.empty());
        StreamAddressLock.LockHandle handle = StreamAddressLock.LockHandle.held("token-3");
        when(lock.tryLock(anyString(), anyLong(), anyLong())).thenReturn(handle);
        when(cache.remoteGet(CODE)).thenReturn(Optional.empty());
        when(deviceInfoReader.read(1L, CODE))
                .thenReturn(new DeviceInfo(CODE, "27011134", "RHyEo2NQshsINqnG2Pmw"));
        when(resolver.fetchFlvUrl(any())).thenThrow(
                new FrameException(FrameConstants.FAIL_STREAM_INVALID, "取址失败（业务码 0）"));

        assertThatThrownBy(() -> service.resolve(task)).isInstanceOf(FrameException.class);
        verify(lock).unlock(CODE, handle);
        verify(cache, never()).put(any());
        verify(nodeRuntime, never()).markCacheMiss();
    }

    @Test
    void 地址失效判定命中FFmpeg地址类关键字() {
        assertThat(service.isAddressFailure(
                new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT,
                        "拉流失败：Invalid data found when opening input"))).isTrue();
        assertThat(service.isAddressFailure(
                new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT,
                        "拉流失败：Server returned 404 Not Found"))).isTrue();
        assertThat(service.isAddressFailure(
                new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT,
                        "拉流失败：Connection refused"))).isTrue();
    }

    @Test
    void 地址失效判定对明确地址不可用码成立() {
        assertThat(service.isAddressFailure(
                new FrameException(FrameConstants.FAIL_STREAM_INVALID, "流地址为空"))).isTrue();
    }

    @Test
    void 超时与设备离线不判为地址失效() {
        assertThat(service.isAddressFailure(
                new FrameException(FrameConstants.FAIL_GRAB_TIMEOUT, "取帧失败：Operation timed out"))).isFalse();
        assertThat(service.isAddressFailure(
                new FrameException(FrameConstants.FAIL_DEVICE_OFFLINE, "设备离线"))).isFalse();
        assertThat(service.isAddressFailure(new RuntimeException("其它运行时异常"))).isFalse();
        assertThat(service.isAddressFailure(null)).isFalse();
    }

    @Test
    void 作废缓存删除设备级两级条目() {
        service.invalidate(CODE);

        verify(cache).invalidate(CODE);
    }
}
