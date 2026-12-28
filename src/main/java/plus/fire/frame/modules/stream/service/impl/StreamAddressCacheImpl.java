package plus.fire.frame.modules.stream.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.stream.domain.StreamAddress;
import plus.fire.frame.modules.stream.service.StreamAddressCache;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 流地址的两级缓存：<b>本地 Map + Redis</b>，读写顺序在这里一次定死，别处不许重复实现。
 *
 * <p>为什么两级而不是只用 Redis：拉流前每台设备都要取一次地址，全走 Redis 会让每次抽帧
 * 多一次网络往返；本地挡掉同节点的高频读，Redis 负责跨节点可见——两个职责不能合并，
 * 只用本地会在多节点下各取一次地址，只用 Redis 则 Redis 抖动直接打穿到视频云。</p>
 *
 * <p><b>写顺序是先 Redis 后本地</b>：先让其他节点看到，再让本节点命中；
 * 反过来的话"本节点命中旧地址、其他节点已经换过"就会成为常态。</p>
 *
 * <p>Redis 不可用时<b>降级不失败</b>：记一条 warn 后当缓存不存在，拉流继续（fail-open）。
 * 地址缓存是加速手段，不是抽帧的前置条件——为它把抽帧判失败不值。</p>
 */
@Slf4j
@Component
public class StreamAddressCacheImpl implements StreamAddressCache {

    private final StringRedisTemplate redis;
    private final FrameProperties.StreamCache config;
    private final NodeRuntime nodeRuntime;

    /** 本地一层：键是设备编码，值是地址对象；不设容量上限——一个节点服务的设备数就是它的上限 */
    private final ConcurrentMap<String, StreamAddress> local = new ConcurrentHashMap<>();

    /** Redis 故障只告警一次：每台设备都刷一条 warn 会把日志冲干净，也掩盖真正的故障 */
    private final AtomicBoolean redisWarned = new AtomicBoolean();

    public StreamAddressCacheImpl(StringRedisTemplate redis, FrameProperties properties, NodeRuntime nodeRuntime) {
        this.redis = redis;
        this.config = properties.getStreamCache();
        this.nodeRuntime = nodeRuntime;
    }

    /** 读本地：命中但不满足安全余量的条目直接淘汰，返回它只会让调用方再判一次过期 */
    public Optional<StreamAddress> localGet(String deviceCode) {
        StreamAddress cached = local.get(deviceCode);
        if (cached == null) {
            return Optional.empty();
        }
        if (cached.expiredWithin(safeMargin())) {
            local.remove(deviceCode, cached);
            return Optional.empty();
        }
        return Optional.of(cached);
    }

    /** 读 Redis；解析失败或已过期一律当未命中，并把脏键删掉，避免反复读到同一条坏数据 */
    public Optional<StreamAddress> remoteGet(String deviceCode) {
        try {
            String raw = redis.opsForValue().get(key(deviceCode));
            if (raw == null || raw.isBlank()) {
                return Optional.empty();
            }
            StreamAddress address;
            try {
                address = decode(deviceCode, raw);
            } catch (IllegalArgumentException e) {
                // 已过期或格式坏掉的条目在 decode 里就构造失败，属于脏数据：删掉，别每轮都读它
                redis.delete(key(deviceCode));
                return Optional.empty();
            }
            if (address.expiredWithin(safeMargin())) {
                redis.delete(key(deviceCode));
                return Optional.empty();
            }
            return Optional.of(address);
        } catch (RuntimeException e) {
            warnRedis(e);
            return Optional.empty();
        }
    }

    /** 写：先远端再本地；远端失败不影响本地写入（降级后仍能挡住本节点的重复取址） */
    public void put(StreamAddress address) {
        long ttlSeconds = Math.max(1, address.remainingSeconds());
        try {
            redis.opsForValue().set(key(address.deviceCode()), encode(address), Duration.ofSeconds(ttlSeconds));
        } catch (RuntimeException e) {
            warnRedis(e);
        }
        local.put(address.deviceCode(), address);
    }

    /** 作废：判定地址失效后调用，两个层级一起删，防止本次任务重试时又命中旧地址 */
    public void invalidate(String deviceCode) {
        local.remove(deviceCode);
        try {
            redis.delete(key(deviceCode));
        } catch (RuntimeException e) {
            warnRedis(e);
        }
    }

    /** 本地条目数，仅用于观测与单测断言 */
    public int localSize() {
        return local.size();
    }

    private Duration safeMargin() {
        // 余量与档位的推导只在 FrameProperties.StreamCache 一处（RF-06）：缓存与服务都问同一个对象
        return config == null ? Duration.ZERO : config.safeMargin();
    }

    private String key(String deviceCode) {
        // 前缀由配置给（与控制面同库时靠它隔离），没配就用内置的完整键前缀
        String prefix = config == null || config.getKeyPrefix() == null || config.getKeyPrefix().isBlank()
                ? FrameConstants.REDIS_PREFIX_STREAM_ADDRESS
                : config.getKeyPrefix() + "stream:";
        return prefix + deviceCode;
    }

    /** 编码成 {@code 类型 \n 地址 \n 失效时刻}：只有三个字段，用不着 JSON，人工排查时也一眼能读 */
    private String encode(StreamAddress address) {
        return address.streamType() + "\n" + address.url() + "\n" + address.expireAt();
    }

    private StreamAddress decode(String deviceCode, String raw) {
        String[] parts = raw.split("\n");
        if (parts.length < 3) {
            throw new IllegalArgumentException("缓存值格式非法");
        }
        return new StreamAddress(deviceCode, parts[1].trim(), parts[0].trim(), LocalDateTime.parse(parts[2].trim()));
    }

    private void warnRedis(RuntimeException e) {
        nodeRuntime.markCacheDegraded();
        if (redisWarned.compareAndSet(false, true)) {
            log.warn("流地址 Redis 缓存不可用，降级为本地缓存：{}", e.getClass().getSimpleName());
        }
    }
}
