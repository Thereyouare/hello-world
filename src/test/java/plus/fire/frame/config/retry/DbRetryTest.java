package plus.fire.frame.config.retry;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.config.retry.DbRetry;

/**
 * 写库重试：{@link DbRetry#call} 必须真的重试，且次数、退避、最终抛出的语义都不能再"形同虚设"。
 *
 * <p>曾经的写法是循环体第一行就 {@code return supplier.get()}，后面的 throw 不可达——
 * 配置写着重试 3 次，实际一次都不重试。这里的用例把"调用次数"和"成功/失败两种收口"都写死。</p>
 */
class DbRetryTest {

    private final FrameProperties properties = new FrameProperties();

    private DbRetry retry(int count, long backoffMs) {
        properties.getDb().setWriteRetryCount(count);
        properties.getDb().setWriteRetryBackoffMs(backoffMs);
        return new DbRetry(properties);
    }

    @Test
    void 第一次就成功时只调用一次() {
        AtomicInteger calls = new AtomicInteger();
        DbRetry dbRetry = retry(3, 0L);

        String value = dbRetry.call("b_frame_call_log", () -> {
            calls.incrementAndGet();
            return "ok";
        });

        assertThat(value).isEqualTo("ok");
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void 中途成功后不再继续重试() {
        AtomicInteger calls = new AtomicInteger();
        DbRetry dbRetry = retry(3, 0L);

        String value = dbRetry.call("b_frame_call_log", () -> {
            if (calls.incrementAndGet() < 3) {
                throw new IllegalStateException("连接抖动");
            }
            return "ok";
        });

        assertThat(value).isEqualTo("ok");
        // 第 1、2 次失败，第 3 次成功：3 次之后必须停手
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void 一直失败时按配置次数重试到底并抛出聚合异常() {
        AtomicInteger calls = new AtomicInteger();
        DbRetry dbRetry = retry(3, 0L);
        List<String> messages = new ArrayList<>();

        assertThatThrownBy(() -> dbRetry.call("b_frame_grab_record", () -> {
            calls.incrementAndGet();
            messages.add("x");
            throw new IllegalStateException("主库不可用");
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("b_frame_grab_record")
                .hasMessageContaining("已尝试 4 次")
                // 最后一次的原始异常要留在 cause 里，否则排障只剩一句"写库失败"
                .hasRootCauseMessage("主库不可用");

        // retryCount=3 → 1 次正常 + 3 次重试
        assertThat(calls.get()).isEqualTo(4);
    }

    @Test
    void 重试次数为0时只尝试一次() {
        AtomicInteger calls = new AtomicInteger();
        DbRetry dbRetry = retry(0, 0L);

        assertThatThrownBy(() -> dbRetry.run("b_mq_message", () -> {
            calls.incrementAndGet();
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void run包装与call走同一套重试() {
        AtomicInteger calls = new AtomicInteger();
        DbRetry dbRetry = retry(2, 0L);

        dbRetry.run("b_node_metric", () -> {
            if (calls.incrementAndGet() < 2) {
                throw new IllegalStateException("第一次写失败");
            }
        });

        assertThat(calls.get()).isEqualTo(2);
    }
}
