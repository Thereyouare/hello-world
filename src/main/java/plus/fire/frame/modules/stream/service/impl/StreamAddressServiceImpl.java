package plus.fire.frame.modules.stream.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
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

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Optional;

/**
 * 取址入口：<b>本节点要抽帧时，流地址从这里拿</b>。
 *
 * <p>顺序是「本地缓存 → Redis 缓存 → 抢锁 → 锁内再查一次缓存 → 真去取址」。
 * 锁内再查一次是必要的：等锁的这段时间里，前一个线程很可能已经把新地址写进了缓存，
 * 不复查就等于把"排队"变成了"挨个取一遍地址"。</p>
 *
 * <p>失败只有两种出口：设备信息不全（失败码 2）与取址本身失败（失败码 2 / 3），
 * 统一抛 {@link FrameException}，由抽帧链路转成失败结果写回任务行，不向消费线程抛。</p>
 *
 * <p>取址是拉流的唯一地址来源：没有"读任务快照地址"的回滚形态，取不到地址任务即判失败。</p>
 */
@Slf4j
@Component
public class StreamAddressServiceImpl implements StreamAddressService {

    private final StreamAddressResolver resolver;
    private final StreamAddressCache cache;
    private final StreamAddressLock lock;
    private final DeviceInfoReader deviceInfoReader;
    private final NodeRuntime nodeRuntime;
    private final FrameProperties.StreamCache config;

    public StreamAddressServiceImpl(StreamAddressResolver resolver,
                                StreamAddressCache cache,
                                StreamAddressLock lock,
                                DeviceInfoReader deviceInfoReader,
                                NodeRuntime nodeRuntime,
                                FrameProperties properties) {
        this.resolver = resolver;
        this.cache = cache;
        this.lock = lock;
        this.deviceInfoReader = deviceInfoReader;
        this.nodeRuntime = nodeRuntime;
        this.config = properties.getStreamCache();
    }

    /**
     * 取一条可用的流地址。
     *
     * <p>决策顺序：本地缓存 → Redis 缓存（命中回填本地）→ 抢锁 → 锁内复查 → 取真地址。
     * 缓存优先于锁：Redis 里已有现成地址时不参与锁竞争，不打扰持锁者。</p>
     *
     * @throws FrameException 失败码 2（设备信息缺失 / 取址失败 / 等锁超时且重读缓存未命中）或 3（设备离线）
     */
    public StreamAddress resolve(FrameTask task) {
        String deviceCode = task.getDeviceCode();
        Optional<StreamAddress> local = cache.localGet(deviceCode);
        if (local.isPresent()) {
            nodeRuntime.markCacheHit();
            log.debug("本地缓存命中流地址 deviceCode={} 剩余{}秒", deviceCode, local.get().remainingSeconds());
            return local.get();
        }
        Optional<StreamAddress> remote = cache.remoteGet(deviceCode);
        if (remote.isPresent()) {
            nodeRuntime.markCacheHit();
            // 回填本地：下次同设备直接走本地层，省一次 Redis 往返
            cache.put(remote.get());
            log.debug("Redis 缓存命中流地址 deviceCode={} 剩余{}秒", deviceCode, remote.get().remainingSeconds());
            return remote.get();
        }

        long waitMs = config.getLockWaitMs() == null ? FrameConstants.STREAM_LOCK_WAIT_DEFAULT_MS : config.getLockWaitMs();
        long leaseMs = config.getLockLeaseMs() == null
                ? FrameConstants.STREAM_LOCK_LEASE_DEFAULT_MS : config.getLockLeaseMs();
        StreamAddressLock.LockHandle handle = lock.tryLock(deviceCode, waitMs, leaseMs);
        if (handle == null) {
            // 等锁超时不是"取址失败"：持锁方大概率正在取，有预算地等它把地址写进缓存
            nodeRuntime.markLockTimeout();
            return waitForPeerAddress(deviceCode);
        }
        try {
            // 锁内复查：等锁期间前一个线程可能已经把新地址写进来了
            Optional<StreamAddress> second = cache.localGet(deviceCode);
            if (second.isPresent()) {
                nodeRuntime.markCacheHit();
                return second.get();
            }
            Optional<StreamAddress> remoteAgain = cache.remoteGet(deviceCode);
            if (remoteAgain.isPresent()) {
                nodeRuntime.markCacheHit();
                // 本地那份可能是被 TTL 清掉的，重新落回本地，省下一次 Redis 往返
                cache.put(remoteAgain.get());
                return remoteAgain.get();
            }

            DeviceInfo device = deviceInfoReader.read(task.getDeviceId(), deviceCode);
            if (device == null || !device.complete()) {
                throw new FrameException(FrameConstants.FAIL_STREAM_INVALID,
                        "设备信息缺失（b_device_info 无可用 member_key）");
            }
            String url = resolver.fetchFlvUrl(device);
            StreamAddress address = new StreamAddress(deviceCode, url, FrameConstants.VIDEO_CLOUD_PROTOCOL_FLV,
                    LocalDateTime.now().plus(ttl()));
            cache.put(address);
            nodeRuntime.markCacheMiss();
            log.info("取址成功 deviceCode={} 有效期{}秒", deviceCode, address.remainingSeconds());
            return address;
        } finally {
            lock.unlock(deviceCode, handle);
        }
    }

    /**
     * 等锁超时后的有预算等待：每轮只读两级缓存（命中回填本地），<b>绝不取址</b>——
     * 这里取不到只说明对方也失败了，自己再取只会把一次设备/视联网问题放大成 N 次调用；
     * 真要重取由调用方的换址链路（失效判定后）负责。
     */
    private StreamAddress waitForPeerAddress(String deviceCode) {
        int max = retryMax();
        long backoffMs = retryBackoffMs();
        for (int round = 1; round <= max; round++) {
            sleep(backoffMs);
            Optional<StreamAddress> hit = cache.localGet(deviceCode);
            if (hit.isEmpty()) {
                hit = cache.remoteGet(deviceCode);
                hit.ifPresent(cache::put);
            }
            if (hit.isPresent()) {
                nodeRuntime.markCacheHit();
                log.warn("等锁超时后重读缓存命中流地址 deviceCode={} 第{}轮", deviceCode, round);
                return hit.get();
            }
        }
        log.warn("等锁超时，重读缓存 {} 次未命中 deviceCode={}", max, deviceCode);
        throw new FrameException(FrameConstants.FAIL_STREAM_INVALID,
                "等锁超时，重读缓存 " + max + " 次仍未拿到地址");
    }

    private int retryMax() {
        Integer configured = config == null ? null : config.getResolveRetryMax();
        return configured == null || configured < 0 ? FrameConstants.STREAM_RESOLVE_RETRY_MAX : configured;
    }

    private long retryBackoffMs() {
        Long configured = config == null ? null : config.getResolveRetryBackoffMs();
        return configured == null || configured < 0 ? FrameConstants.STREAM_RESOLVE_RETRY_BACKOFF_MS : configured;
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 判定一次拉流失败是不是"地址本身不行"：命中地址类错误关键字，或异常明确是地址不可用（码 2）。
     * 纯判定无副作用——超时、设备离线返回 false，调用方不应为这两类问题花换址预算。
     */
    public boolean isAddressFailure(Throwable cause) {
        if (cause == null) {
            return false;
        }
        String text = cause.getMessage() == null ? "" : cause.getMessage();
        for (String keyword : FrameConstants.ADDRESS_FAILURE_KEYWORDS) {
            if (text.contains(keyword)) {
                return true;
            }
        }
        return cause instanceof FrameException e && e.getFailCode() == FrameConstants.FAIL_STREAM_INVALID;
    }

    /**
     * 作废某设备的缓存地址（本地与 Redis 一起删，设备级粒度——地址值不是键，删不了单个）。
     * 判定地址失效后必须先作废再重取，否则本次重取会立刻命中同一条坏地址。
     */
    public void invalidate(String deviceCode) {
        cache.invalidate(deviceCode);
        log.info("已作废设备缓存地址 deviceCode={}", deviceCode);
    }

    private Duration ttl() {
        return config.ttl();
    }
}
