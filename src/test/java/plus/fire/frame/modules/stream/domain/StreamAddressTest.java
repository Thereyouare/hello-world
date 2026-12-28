package plus.fire.frame.modules.stream.domain;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 地址对象自己守住的边界：<b>过期地址不可能被构造出来</b>。
 *
 * <p>把"过期即无效"写进构造器，等于把"忘了判过期"这种错误从调用方挪到了类型层：
 * 任何拿到 {@link StreamAddress} 的代码都不用再检查一次。</p>
 */
class StreamAddressTest {

    @Test
    void 构造时排除已过期地址() {
        assertThatThrownBy(() -> new StreamAddress("DEV-001", "http://x/y.flv", "flv",
                LocalDateTime.now().minusSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("失效");
    }

    @Test
    void 构造时拒绝空地址与空设备编码() {
        LocalDateTime future = LocalDateTime.now().plusMinutes(1);

        assertThatThrownBy(() -> new StreamAddress(" ", "http://x/y.flv", "flv", future))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StreamAddress("DEV-001", "", "flv", future))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void 安全余量内视为即将过期() {
        StreamAddress address = new StreamAddress("DEV-001", "http://x/y.flv", "flv",
                LocalDateTime.now().plusSeconds(20));

        // 5 分钟档的余量是 45 秒：剩 20 秒的地址已经不该再拿去拉流
        assertThat(address.expiredWithin(java.time.Duration.ofSeconds(45))).isTrue();
        assertThat(address.expiredWithin(java.time.Duration.ofSeconds(10))).isFalse();
    }

    @Test
    void 余量为空或零时只判是否真的过期() {
        StreamAddress address = new StreamAddress("DEV-001", "http://x/y.flv", "flv",
                LocalDateTime.now().plusSeconds(20));

        assertThat(address.expiredWithin(null)).isFalse();
        assertThat(address.expiredWithin(java.time.Duration.ZERO)).isFalse();
    }

    @Test
    void 剩余秒数为正且随时间减少() {
        StreamAddress address = new StreamAddress("DEV-001", "http://x/y.flv", "flv",
                LocalDateTime.now().plusMinutes(1));

        assertThat(address.remainingSeconds()).isLessThanOrEqualTo(60).isGreaterThan(0);
    }
}
