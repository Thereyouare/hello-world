package plus.fire.frame.modules.stream.service;

/**
 * 取址锁契约：同一台设备在同一时刻只允许一个线程去取地址。
 */
public interface StreamAddressLock {

    /**
     * 尝试持锁。
     *
     * @return 拿到锁返回持有凭证；等满 {@code waitMs} 仍未拿到返回 null；
     *         Redis 不可用时返回 {@link LockHandle#degraded()}（表示没真锁但请继续）
     */
    LockHandle tryLock(String deviceCode, long waitMs, long leaseMs);

    /** 释放：降级凭证不释放，删除失败只记日志 */
    void unlock(String deviceCode, LockHandle handle);

    /**
     * 持锁凭证。
     *
     * @param token        Redis 里写入的值，释放时比对用
     * @param heldByRedis 是否真的在 Redis 上拿到了锁；false 表示 Redis 不可用而放行
     */
    record LockHandle(String token, boolean heldByRedis) {

        public static LockHandle held(String token) {
            return new LockHandle(token, true);
        }

        public static LockHandle degraded() {
            return new LockHandle(null, false);
        }
    }
}
