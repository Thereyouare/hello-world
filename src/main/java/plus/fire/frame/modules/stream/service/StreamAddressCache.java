package plus.fire.frame.modules.stream.service;

import plus.fire.frame.modules.stream.domain.StreamAddress;

import java.util.Optional;

/**
 * 流地址两级缓存契约：本地 Map + Redis，写顺序先远端后本地，Redis 不可用时降级为本地缓存。
 */
public interface StreamAddressCache {

    /** 读本地缓存，命中但已不满足安全余量的条目直接淘汰 */
    Optional<StreamAddress> localGet(String deviceCode);

    /** 读 Redis 缓存，解析失败或已过期一律当未命中并删掉脏键 */
    Optional<StreamAddress> remoteGet(String deviceCode);

    /** 写入缓存：先远端再本地 */
    void put(StreamAddress address);

    /** 作废缓存：本地与远端一起删 */
    void invalidate(String deviceCode);

    /** 本地条目数，仅用于观测与单测断言 */
    int localSize();
}
