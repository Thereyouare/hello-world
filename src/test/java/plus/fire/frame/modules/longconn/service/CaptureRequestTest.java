package plus.fire.frame.modules.longconn.service;

import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.longconn.domain.frame.BufferedFrame;

import java.awt.image.BufferedImage;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CaptureRequest 状态机测试：认领唯一性、终态幂等、超时与取消对读取线程的约束。
 */
class CaptureRequestTest {

    private static BufferedFrame frame() {
        return new BufferedFrame(new BufferedImage(2, 2, BufferedImage.TYPE_INT_RGB), 1L, 1L, 1L, 1L);
    }

    @Test
    void 只有首个认领线程能从等待进入生成中() throws Exception {
        CaptureRequest request = new CaptureRequest("r-1", System.nanoTime(), 1_000L);
        AtomicInteger claimed = new AtomicInteger();
        Runnable claim = () -> {
            if (request.tryClaim()) {
                claimed.incrementAndGet();
            }
        };

        CompletableFuture<?>[] futures = new CompletableFuture<?>[8];
        for (int i = 0; i < futures.length; i++) {
            futures[i] = CompletableFuture.runAsync(claim);
        }
        CompletableFuture.allOf(futures).get();

        assertThat(claimed.get()).isEqualTo(1);
        assertThat(request.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.CAPTURING);
    }

    @Test
    void 完成只能生效一次且后续认领与再次完成都返回false() {
        CaptureRequest request = new CaptureRequest("r-2", System.nanoTime(), 1_000L);
        assertThat(request.tryClaim()).isTrue();

        assertThat(request.complete(frame())).isTrue();
        assertThat(request.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.COMPLETED);
        assertThat(request.getFuture().join()).isNotNull();

        assertThat(request.complete(frame())).isFalse();
        assertThat(request.tryClaim()).isFalse();
        assertThat(request.isTerminal()).isTrue();
        assertThat(request.fail("重复失败")).isFalse();
    }

    @Test
    void 等待态超时后读取线程不能再认领() {
        CaptureRequest request = new CaptureRequest("r-3", System.nanoTime(), 50L);

        assertThat(request.timeout(50L)).isTrue();
        assertThat(request.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.TIMEOUT);
        assertThat(request.tryClaim()).isFalse();
        assertThat(request.isWaiting()).isFalse();
        assertThat(request.complete(frame())).isFalse();
        assertThat(request.getFuture().isCompletedExceptionally()).isTrue();
        // 同一请求重复超时只有首次生效
        assertThat(request.timeout(50L)).isFalse();
    }

    @Test
    void 超时与认领竞争时只有首个生效且竞争后等待方不会永久阻塞() throws Exception {
        // 多轮竞争，覆盖超时先到、认领先到两种顺序
        for (int round = 0; round < 32; round++) {
            CaptureRequest raced = new CaptureRequest("r-3b-" + round, System.nanoTime(), 50L);
            CompletableFuture<Boolean> timedOut = CompletableFuture.supplyAsync(() -> raced.timeout(50L));
            CompletableFuture<Boolean> claimed = CompletableFuture.supplyAsync(raced::tryClaim);
            boolean claimedOk = claimed.get();
            boolean timeoutOk = timedOut.get();
            // 两者不能同时生效：认领先成功则超时只结束等待方，超时先成功则认领失败
            if (claimedOk) {
                assertThat(raced.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.CAPTURING);
                assertThat(timeoutOk).isTrue();
                assertThat(raced.getFuture().isCompletedExceptionally()).isTrue();
                assertThat(raced.complete(frame())).isFalse();
            } else {
                assertThat(timeoutOk).isTrue();
                assertThat(raced.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.TIMEOUT);
            }
        }
    }

    @Test
    void 生成中状态超时只返回给等待方且不打断图片生成() {
        CaptureRequest request = new CaptureRequest("r-4", System.nanoTime(), 1_000L);
        assertThat(request.tryClaim()).isTrue();

        assertThat(request.timeout(1_000L)).isTrue();
        // 超时只结束等待方：读取线程仍可完成当前转换，但等待方早已放弃，结果必须被判为无效
        assertThat(request.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.CAPTURING);
        assertThat(request.getFuture().isCompletedExceptionally()).isTrue();
        assertThat(request.complete(frame())).isFalse();
        // 结果被判为无效时请求应进入终态，不再停留在生成中
        assertThat(request.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.TIMEOUT);
        assertThat(request.isTerminal()).isTrue();
    }

    @Test
    void 失败态只能由等待或生成中进入且异常原因可读() throws Exception {
        CaptureRequest waiting = new CaptureRequest("r-5", System.nanoTime(), 1_000L);
        assertThat(waiting.fail("转换失败")).isTrue();
        assertThat(waiting.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.FAILED);
        assertThat(waiting.tryClaim()).isFalse();
        assertThat(waiting.timeout(1_000L)).isFalse();
        assertThat(waiting.cancel("关闭")).isFalse();
        try {
            waiting.getFuture().get();
        } catch (ExecutionException e) {
            assertThat(e.getCause()).isInstanceOf(IllegalStateException.class).hasMessage("转换失败");
        }

        CaptureRequest done = new CaptureRequest("r-6", System.nanoTime(), 1_000L);
        assertThat(done.tryClaim()).isTrue();
        assertThat(done.complete(frame())).isTrue();
        assertThat(done.fail("迟到失败")).isFalse();
        assertThat(done.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.COMPLETED);
    }

    @Test
    void 取消后等待方以取消异常结束且读取线程不能再认领() {
        CaptureRequest waiting = new CaptureRequest("r-7", System.nanoTime(), 1_000L);
        assertThat(waiting.cancel("视频会话已关闭")).isTrue();
        assertThat(waiting.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.CANCELLED);
        assertThat(waiting.getFuture().isCancelled()).isTrue();
        assertThat(waiting.tryClaim()).isFalse();

        CaptureRequest capturing = new CaptureRequest("r-8", System.nanoTime(), 1_000L);
        assertThat(capturing.tryClaim()).isTrue();
        assertThat(capturing.cancel("视频会话已关闭")).isTrue();
        assertThat(capturing.complete(frame())).isFalse();
        assertThat(capturing.getStatus()).isEqualTo(CaptureRequest.CaptureRequestStatus.CANCELLED);
    }
}
