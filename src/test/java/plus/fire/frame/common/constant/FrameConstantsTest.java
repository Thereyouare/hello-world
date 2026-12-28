package plus.fire.frame.common.constant;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import plus.fire.frame.common.constant.FrameConstants;

/**
 * 失败码与整数解析的边界用例。
 *
 * <p>这一组用例守护的是"解析不抛异常"这条纪律：{@link FrameConstants#parseFailCode} 曾经没有 try/catch，
 * 消费线程收到一条「文案里没有数字」的失败原因就抛 {@code NumberFormatException} 并退休。
 * 所以这里每一条断言的重点都不是"返回值对不对"，而是"**无论输入多脏都不抛**"。</p>
 */
class FrameConstantsTest {

    @Test
    void 标准文案能取回失败码() {
        assertThat(FrameConstants.parseFailCode(FrameConstants.failReason(FrameConstants.FAIL_STREAM_INVALID, "任务没有可用流地址")))
                .isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
        assertThat(FrameConstants.parseFailCode("1 拉流超时")).isEqualTo(FrameConstants.FAIL_GRAB_TIMEOUT);
        assertThat(FrameConstants.parseFailCode("6 处理异常：任意")).isEqualTo(FrameConstants.FAIL_PROCESS_ERROR);
    }

    @Test
    void 文案里没有数字时返回未解析哨兵而不是抛异常() {
        assertThat(FrameConstants.parseFailCode("任务已被其他节点处理")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
        assertThat(FrameConstants.parseFailCode("")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
        assertThat(FrameConstants.parseFailCode("   ")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
        assertThat(FrameConstants.parseFailCode(null)).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
    }

    @Test
    void 码越界与格式错乱都按未解析收口() {
        assertThat(FrameConstants.parseFailCode("0 未定义")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
        assertThat(FrameConstants.parseFailCode("7 越界")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
        assertThat(FrameConstants.parseFailCode("-3 负数")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
        assertThat(FrameConstants.parseFailCode("999999999999999999999 溢出")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
        assertThat(FrameConstants.parseFailCode("abc")).isEqualTo(FrameConstants.FAIL_CODE_UNPARSED);
    }

    @Test
    void 需要落库时未解析一律降级为处理异常() {
        assertThat(FrameConstants.failCodeOrProcessError("没有数字")).isEqualTo(FrameConstants.FAIL_PROCESS_ERROR);
        assertThat(FrameConstants.failCodeOrProcessError(null)).isEqualTo(FrameConstants.FAIL_PROCESS_ERROR);
        assertThat(FrameConstants.failCodeOrProcessError("1")).isEqualTo(FrameConstants.FAIL_GRAB_TIMEOUT);
        assertThat(FrameConstants.failCodeOrProcessError("2 地址失效")).isEqualTo(FrameConstants.FAIL_STREAM_INVALID);
    }

    @Test
    void 哨兵值不会被当成合法库值写出去() {
        // 2 是失败码常量里最小的合法值，哨兵必须严格小于它，否则 char(1) 列会收到 -1
        assertThat(FrameConstants.FAIL_CODE_UNPARSED).isLessThan(FrameConstants.FAIL_GRAB_TIMEOUT);
        int asStored = FrameConstants.failCodeOrProcessError(String.valueOf(FrameConstants.FAIL_CODE_UNPARSED));
        assertThat(asStored).isBetween(FrameConstants.FAIL_GRAB_TIMEOUT, FrameConstants.FAIL_PROCESS_ERROR);
    }

    @Test
    void 容错整数解析对任何脏值都不抛() {
        assertThat(FrameConstants.toIntOrNull("2", "fuseAction")).isEqualTo(2);
        assertThat(FrameConstants.toIntOrNull(" 3 ", "fuseAction")).isEqualTo(3);
        assertThat(FrameConstants.toIntOrNull("", "fuseAction")).isNull();
        assertThat(FrameConstants.toIntOrNull(null, "fuseAction")).isNull();
        assertThat(FrameConstants.toIntOrNull("stop", "fuseAction")).isNull();
        assertThat(FrameConstants.toIntOrNull("999999999999999999999", "fuseAction")).isNull();
        assertThat(FrameConstants.toInt("stop", 30, "offset-report-interval-seconds")).isEqualTo(30);
        assertThat(FrameConstants.toInt("7", 30, "offset-report-interval-seconds")).isEqualTo(7);
        assertThatCode(() -> FrameConstants.toIntOrNull("一", "field")).doesNotThrowAnyException();
    }

    @Test
    void 失败文案拼装截断在500字以内并带上码() {
        String detail = "x".repeat(800);
        String text = FrameConstants.failReason(FrameConstants.FAIL_GRAB_TIMEOUT, detail);
        assertThat(text).hasSize(500);
        assertThat(text).startsWith("1 拉流超时：");
        assertThat(FrameConstants.failReason(FrameConstants.FAIL_GRAB_TIMEOUT, null)).isEqualTo("1 拉流超时");
        assertThat(FrameConstants.failReason(FrameConstants.FAIL_GRAB_TIMEOUT, "  ")).isEqualTo("1 拉流超时");
    }

    @Test
    void 未知失败码也有中文名不会拼出null() {
        assertThat(FrameConstants.failMessage(99)).isEqualTo("处理异常");
        assertThat(FrameConstants.failMessage(FrameConstants.FAIL_CODE_UNPARSED)).isEqualTo("处理异常");
    }
}
