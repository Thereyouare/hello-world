package plus.fire.frame.modules.stream.service.impl;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.stream.domain.StreamAddress;
import plus.fire.frame.modules.stream.service.StreamAddressCache;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 两级缓存：<b>本地命中不走网络，本地过期要清掉再回落 Redis</b>。
 *
 * <p>这里最要紧的一条是"余量内就当作过期"：视频云的地址有效期不返回，
 * 只有余量这一个保险；余量判错的表现是「刚取到地址就拉流失败」，而且日志上看不出原因。</p>
 */
class StreamAddressCacheTest {

    private static final String CODE = "DEV-001";

    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final ValueOperations<String, String> ops = mock(ValueOperations.class);
    private final NodeRuntime nodeRuntime = mock(NodeRuntime.class);
    private final FrameProperties properties = new FrameProperties();

    private StreamAddressCache cache;

    @BeforeEach
    void setUp() {
        properties.getStreamCache().setTtlLevel(FrameConstants.TTL_LEVEL_5M);
        properties.getStreamCache().setSafeMarginRatio(0.25);
        properties.getStreamCache().setKeyPrefix("frame:");
        when(redis.opsForValue()).thenReturn(ops);
        cache = new StreamAddressCacheImpl(redis, properties, nodeRuntime);
    }

    private static StreamAddress address(int seconds) {
        return new StreamAddress(CODE, "http://x/y.flv", FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV,
                LocalDateTime.now().plusSeconds(seconds));
    }

    @Test
    void 本地写入后能命中() {
        // 200 秒 > 5 分钟档的 75 秒余量，所以还在可用区间内
        cache.put(address(200));

        assertThat(cache.localGet(CODE)).isPresent();
        assertThat(cache.localSize()).isEqualTo(1);
    }

    @Test
    void 本地剩余不足余量时视为过期并清掉() {
        cache.put(address(20));

        // 5 分钟档余量 75 秒（300 × 0.25），剩 20 秒已经在余量内
        assertThat(cache.localGet(CODE)).isEmpty();
        assertThat(cache.localSize()).isZero();
    }

    @Test
    void put同时写Redis且TTL取剩余秒数() {
        cache.put(address(120));

        verify(ops).set(anyString(), anyString(), any(Duration.class));
    }

    @Test
    void Redis不可用时按未命中且记降级计数() {
        when(ops.get(anyString())).thenThrow(new RuntimeException("connection refused"));

        assertThat(cache.remoteGet(CODE)).isEmpty();
        verify(nodeRuntime).markCacheDegraded();
    }

    @Test
    void Redis命中时按行内三段格式解码() {
        String key = "frame:stream:" + CODE;
        String expireAt = LocalDateTime.now().plusMinutes(3).toString();
        when(ops.get(key)).thenReturn(FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV + "\nhttp://x/y.flv\n" + expireAt);

        Optional<StreamAddress> result = cache.remoteGet(CODE);

        assertThat(result).isPresent();
        assertThat(result.get().url()).isEqualTo("http://x/y.flv");
        assertThat(result.get().streamType()).isEqualTo(FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV);
    }

    @Test
    void Redis里的地址已过期时返回空并删除该键() {
        String key = "frame:stream:" + CODE;
        when(ops.get(key)).thenReturn("flv\nhttp://x/y.flv\n" + LocalDateTime.now().minusMinutes(1));

        assertThat(cache.remoteGet(CODE)).isEmpty();
        verify(redis).delete(key);
    }

    @Test
    void 失效时本地与Redis同时清() {
        cache.put(address(120));

        cache.invalidate(CODE);

        assertThat(cache.localGet(CODE)).isEmpty();
        verify(redis).delete("frame:stream:" + CODE);
    }
}
