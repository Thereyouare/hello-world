package plus.fire.frame.modules.stream.client;

import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.exception.FrameException;
import plus.fire.frame.modules.stream.domain.DeviceInfo;

import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 取址协议的三件事：<b>请求体的字段顺序、签名的形式、业务码的翻译</b>。
 *
 * <p>这里全部是纯函数断言，不起 HTTP：协议一旦错了（字段顺序变了、签名大小写变了、code 判错），
 * 表现是"线上大量失败码 2"而不是编译或启动报错，所以必须在这一层钉死。</p>
 */
class StreamAddressResolverTest {

    private static DeviceInfo device() {
        return new DeviceInfo("DEV-001", "27011134", "RHyEo2NQshsINqnG2Pmw");
    }

    @Test
    void 请求体按memberkey_deviceid_protocolType顺序排列且协议固定flv() {
        String body = StreamAddressResolver.buildRequestBody(device());

        // 顺序即签名顺序：换成 HashMap 会让同一台设备的 sign 每次都不一样，视频云直接验签失败
        assertThat(body).contains("\"memberkey\":\"RHyEo2NQshsINqnG2Pmw\"");
        assertThat(body.indexOf("memberkey")).isLessThan(body.indexOf("deviceid"));
        assertThat(body.indexOf("deviceid")).isLessThan(body.indexOf("protocolType"));
        // U4 裁定：只取 flvuri，protocolType 必须传 flv（控制面老实现传的是 rtmp）
        assertThat(body).contains("\"protocolType\":\"flv\"");
        assertThat(body).contains("\"sign\":");
    }

    @Test
    void 签名是32位大写十六进制且同输入稳定() {
        DeviceInfo device = device();
        String sign1 = StreamAddressResolver.sign(StreamAddressResolver.buildParmdata(device));
        String sign2 = StreamAddressResolver.sign(StreamAddressResolver.buildParmdata(device));

        assertThat(sign1).isEqualTo(sign2);
        assertThat(sign1).hasSize(32);
        assertThat(sign1).isEqualTo(sign1.toUpperCase(Locale.ROOT));
        assertThat(sign1).matches("[0-9A-F]{32}");
    }

    @Test
    void 业务码1取到flvuri() {
        String response = "{\"code\":\"1\",\"result\":{\"flvuri\":\"http://x/y.flv\",\"rtspuri\":\"rtsp://x\"}}";

        assertThat(StreamAddressResolver.parseFlvUrl(response, "DEV-001")).isEqualTo("http://x/y.flv");
    }

    @Test
    void 业务码负1按设备离线收口() {
        String response = "{\"code\":\"-1\",\"msg\":\"设备不在线\"}";

        assertThatThrownBy(() -> StreamAddressResolver.parseFlvUrl(response, "DEV-001"))
                .isInstanceOf(FrameException.class)
                .satisfies(e -> assertThat(((FrameException) e).getFailCode())
                        .isEqualTo(FrameConstants.FAIL_DEVICE_OFFLINE));
    }

    @Test
    void 业务码0按地址失效收口且带上对方原话() {
        String response = "{\"code\":\"0\",\"msg\":\"device not found\"}";

        assertThatThrownBy(() -> StreamAddressResolver.parseFlvUrl(response, "DEV-001"))
                .isInstanceOf(FrameException.class)
                .hasMessageContaining("device not found")
                .satisfies(e -> assertThat(((FrameException) e).getFailCode())
                        .isEqualTo(FrameConstants.FAIL_STREAM_INVALID));
    }

    @Test
    void 成功但没给flvuri按地址失效收口() {
        String response = "{\"code\":\"1\",\"result\":{\"rtspuri\":\"rtsp://x\"}}";

        assertThatThrownBy(() -> StreamAddressResolver.parseFlvUrl(response, "DEV-001"))
                .isInstanceOf(FrameException.class)
                .hasMessageContaining("flvuri");
    }

    @Test
    void 非JSON响应按地址失效收口而不是抛解析异常() {
        assertThatThrownBy(() -> StreamAddressResolver.parseFlvUrl("<html>502 Bad Gateway</html>", "DEV-001"))
                .isInstanceOf(FrameException.class)
                .satisfies(e -> assertThat(((FrameException) e).getFailCode())
                        .isEqualTo(FrameConstants.FAIL_STREAM_INVALID));

        assertThatThrownBy(() -> StreamAddressResolver.parseFlvUrl("", "DEV-001"))
                .isInstanceOf(FrameException.class);
    }
}
