package plus.fire.frame.common.exception;

/**
 * 业务异常：携带失败码，供调用方透传而不必反解文案。
 *
 * <p>失败码单独走 {@link #getFailCode()}，落库时由调用方拼成
 * {@code FrameConstants.failReason(code, detail)} 再写 fail_reason 列；
 * 本类只承载「码 + 文案」，不负责拼装与落库。</p>
 */
public class FrameException extends RuntimeException {

    private final int failCode;

    /**
     * 构造业务异常。
     *
     * @param failCode 失败码（{@code FrameConstants.FAIL_*} 1~6）
     * @param message  失败文案，会随异常栈暴露给上层日志，不得含密钥
     */
    public FrameException(int failCode, String message) {
        super(message);
        this.failCode = failCode;
    }

    /**
     * 携带原因的构造。
     *
     * @param failCode 失败码（{@code FrameConstants.FAIL_*} 1~6）
     * @param message  失败文案
     * @param cause    触发本异常的下层异常，便于日志追根因
     */
    public FrameException(int failCode, String message, Throwable cause) {
        super(message, cause);
        this.failCode = failCode;
    }

    /** @return 失败码，调用方按码分支，不从文案反解 */
    public int getFailCode() {
        return failCode;
    }
}
