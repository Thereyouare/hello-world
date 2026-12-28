package plus.fire.frame.modules.stream.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.stream.service.StreamAddressLock;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

/**
 * 取址锁：<b>同一台设备在同一时刻只允许一个线程去取地址</b>。
 *
 * <p>没有这把锁的后果不是"多取一次"这么轻：一组任务同时到达时，同一设备会被 N 个线程
 * 同时打向视频云，视频云侧看到的是瞬时并发翻倍，反而把地址取失败（失败码 2）。</p>
 *
 * <p>锁的语义刻意做得窄：</p>
 * <ul>
 *   <li>只有"取址"这一段在锁内，落盘、拉流、算法都不在——锁的范围大了就变成串行执行</li>
 *   <li>抢不到锁不算失败：调用方先回去读缓存，缓存有就直接用（见 {@code StreamAddressService}）</li>
 *   <li>Redis 不可用时<b>放行</b>（fail-open）：宁可多取一次也不让抽帧停摆，此时不执行释放</li>
 * </ul>
 *
 * <p>释放用 Lua 比对 token：过期自动删除后又被别人拿到锁的情况下，
 * 直接 DEL 会删掉别人的锁，比不释放更危险。</p>
 */
@Slf4j
@Component
public class StreamAddressLockImpl implements StreamAddressLock {

    /** 比对 token 再删除，避免"删掉别人的锁" */
    private static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);

    private static final long POLL_INTERVAL_MS = 50L;

    private final StringRedisTemplate redis;
    private final FrameProperties.StreamCache config;

    public StreamAddressLockImpl(StringRedisTemplate redis, FrameProperties properties) {
        this.redis = redis;
        this.config = properties.getStreamCache();
    }

    /**
     * 尝试持锁。
     *
     * @return 拿到锁返回持有凭证；等满 {@code waitMs} 仍未拿到返回 null；
     *         Redis 不可用时返回 {@link LockHandle#degraded()}（表示"没真锁但请继续"）
     */
    public LockHandle tryLock(String deviceCode, long waitMs, long leaseMs) {
        String token = UUID.randomUUID().toString();
        long deadline = System.currentTimeMillis() + Math.max(0, waitMs);
        while (true) {
            try {
                Boolean acquired = redis.opsForValue()
                        .setIfAbsent(key(deviceCode), token, Duration.ofMillis(Math.max(1000, leaseMs)));
                if (Boolean.TRUE.equals(acquired)) {
                    return LockHandle.held(token);
                }
            } catch (RuntimeException e) {
                log.warn("取址锁 Redis 不可用，本次取址不加锁：{}", e.getClass().getSimpleName());
                return LockHandle.degraded();
            }
            if (System.currentTimeMillis() >= deadline) {
                return null;
            }
            sleep();
        }
    }

    /** 释放：降级凭证不释放（本来就没拿到锁），删除失败只记日志——锁有租期，最终会自己消失 */
    public void unlock(String deviceCode, LockHandle handle) {
        if (handle == null || !handle.heldByRedis()) {
            return;
        }
        try {
            redis.execute(RELEASE_SCRIPT, List.of(key(deviceCode)), handle.token());
        } catch (RuntimeException e) {
            log.warn("取址锁释放失败，等待租期到期：{}", e.getClass().getSimpleName());
        }
    }

    private String key(String deviceCode) {
        String prefix = config == null || config.getKeyPrefix() == null || config.getKeyPrefix().isBlank()
                ? FrameConstants.REDIS_PREFIX_STREAM_LOCK
                : config.getKeyPrefix() + "lock:stream:";
        return prefix + deviceCode;
    }

    private void sleep() {
        try {
            Thread.sleep(POLL_INTERVAL_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
