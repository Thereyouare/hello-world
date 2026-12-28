package plus.fire.frame.common.contract;

import java.io.Serializable;
import plus.fire.frame.common.constant.FrameConstants;

/**
 * 统一返回体：控制面指令接口（H1~H7）与节点上报的统一响应结构。
 *
 * <p>控制面只认 {@code code=0} 为成功，非 0 一律按失败处理，失败码取值与
 * {@link FrameConstants} 返回码字典一致。</p>
 *
 * @param code 返回码：0 成功，非 0 失败
 * @param msg  提示信息
 * @param data 业务数据，可为 null（失败时恒为 null）
 */
public record R<T>(int code, String msg, T data) implements Serializable {

    /** 成功且带数据；code 固定为 0（控制面只认 code=0） */
    public static <T> R<T> ok(T data) {
        return new R<>(FrameConstants.CODE_OK, "成功", data);
    }

    /** 成功且无数据 */
    public static <T> R<T> ok() {
        return new R<>(FrameConstants.CODE_OK, "成功", null);
    }

    /**
     * 失败返回。
     *
     * @param code 失败码（非 0），控制面按非 0 判定失败
     * @param msg  失败说明
     * @return 无 data 的失败结果
     */
    public static <T> R<T> fail(int code, String msg) {
        return new R<>(code, msg, null);
    }
}
