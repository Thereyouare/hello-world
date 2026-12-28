package plus.fire.frame.modules.stream.domain;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * 一条可以直接拿去拉流的地址——<b>运行期值对象，不进任何库表</b>。
 *
 * <p>它是执行端自己去取、自己算过期时间的地址，落库只出现在抽取记录的"本次拉流地址"列
 * （b_frame_grab_record.stream_url），不与任何任务参数快照混用命名（DDD-S-02），正文一律叫「流地址」。</p>
 *
 * <p><b>构造即断言</b>：{@code url} 与 {@code expireAt} 必须给出，且 {@code expireAt} 必须在将来。
 * 这样「拿到一个已经过期的地址」在类型层面就表示不出来——过期判断不会散落到调用方，
 * 也不会出现「取到了但忘记判过期」的分支（APSD-12）。</p>
 *
 * @param deviceCode 设备编码，作为缓存与锁的键
 * @param url        拉流地址
 * @param streamType 流类型（当前固定 flv）
 * @param expireAt   失效时刻＝取址时刻 + 档位时长 - 安全余量
 */
public record StreamAddress(String deviceCode, String url, String streamType, LocalDateTime expireAt) {

    public StreamAddress {
        if (deviceCode == null || deviceCode.isBlank()) {
            throw new IllegalArgumentException("流地址缺少设备编码");
        }
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("流地址缺少 URL");
        }
        if (streamType == null || streamType.isBlank()) {
            throw new IllegalArgumentException("流地址缺少流类型");
        }
        if (expireAt == null) {
            throw new IllegalArgumentException("流地址缺少失效时刻");
        }
        if (!expireAt.isAfter(LocalDateTime.now())) {
            throw new IllegalArgumentException("流地址失效时刻早于当前时间：" + expireAt);
        }
    }

    /**
     * 是否在 {@code margin} 之内就要过期。
     *
     * <p>{@code margin} 由调用方按「还要留多久才敢用它拉流」给（取址服务按档位 10% 且不低于 30 秒算），
     * 本对象只做比较，不持有任何策略常量。</p>
     */
    public boolean expiredWithin(Duration margin) {
        if (margin == null || margin.isZero() || margin.isNegative()) {
            return !expireAt.isAfter(LocalDateTime.now());
        }
        return expireAt.minus(margin).isBefore(LocalDateTime.now());
    }

    /** 剩余可用秒数，只用于日志与观测，不参与判定 */
    public long remainingSeconds() {
        return Math.max(0, Duration.between(LocalDateTime.now(), expireAt).getSeconds());
    }
}
