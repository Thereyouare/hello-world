package plus.fire.frame.config.retry;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.function.Supplier;
import plus.fire.frame.config.properties.FrameProperties;

/**
 * 写库重试：执行端写库自身失败时重试 {@code frame.db.write-retry-count} 次（间隔按退避基数线性递增），仍失败才抛出。
 *
 * <p>为什么要在这里重试：执行端写库是"尽力而为但必须留痕"的动作——一次连接抖动
 * 不该让整条任务的执行记录消失。</p>
 *
 * <p>为什么重试的是<b>整个动作</b>而不是"只重试 insert"：调用方传进来的动作可能是
 * "先查再插"这种组合，只重试最后一步会把查到的旧结果一起丢掉。所以下面的实现把
 * 动作原样放进循环，代价是"业务逻辑里不能有副作用累积"（写库方法的入参必须是一次性构造好的对象）。</p>
 */
@Slf4j
@Component
public class DbRetry {

    private final FrameProperties properties;

    public DbRetry(FrameProperties properties) {
        this.properties = properties;
    }

    public <T> T call(String action, Supplier<T> supplier) {
        int retry = properties.getDb().getWriteRetryCount();
        long backoff = properties.getDb().getWriteRetryBackoffMs();
        RuntimeException last = null;
        // 第 1 次是正常执行，后面 retry 次才是重试，所以总尝试次数是 retry + 1。
        // 这里原本写成 `for (int attempt = 1; attempt <= retry; attempt++) { return supplier.get(); }`
        // ——循环体第一行就 return，后面的 throw 永远不可达，等于"一次也不重试"。
        for (int attempt = 1; attempt <= retry + 1; attempt++) {
            try {
                return supplier.get();
            } catch (RuntimeException e) {
                last = e;
                if (attempt > retry) {
                    break;
                }
                // 只 warn 不 error：写库第一次失败很常见（连接池抖动、主从切换），
                // 真正持续失败由下面统一抛给调用方记录 error
                log.warn("写库失败，准备重试 action={} 第{}次/共{}次 原因={}", action, attempt, retry + 1, e.getMessage());
                sleep(backoff * attempt, action);
            }
        }
        throw new IllegalStateException("写库持续失败：" + action + "（已尝试 " + (retry + 1) + " 次）", last);
    }

    public void run(String action, Runnable action0) {
        call(action, () -> {
            action0.run();
            return null;
        });
    }

    private void sleep(long millis, String action) {
        if (millis <= 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            // 被中断就停止重试：停机/取消场景下再等下去只会拖住优雅停机
            Thread.currentThread().interrupt();
            throw new IllegalStateException("写库重试等待被中断：" + action, e);
        }
    }
}
