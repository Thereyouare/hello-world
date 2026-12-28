package plus.fire.frame.modules.message.service.impl;

import org.junit.jupiter.api.Test;
import plus.fire.frame.config.properties.FrameProperties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 位点上报间隔的兜底：这段跑在消费线程每一页 poll 之后，
 * 配置写错时抛异常会直接让消费线程退休，只能退化成默认值。
 */
class OffsetReporterTest {

    private OffsetReporterImpl reporterWith(Integer configured) {
        FrameProperties properties = new FrameProperties();
        properties.getKafka().setOffsetReportIntervalSeconds(configured);
        return new OffsetReporterImpl(properties, null, null, null);
    }

    @Test
    void 未配置时按兜底30秒() {
        assertThat(reporterWith(null).intervalSeconds()).isEqualTo(30L);
    }

    @Test
    void 配置为零或负数时按兜底30秒() {
        assertThat(reporterWith(0).intervalSeconds()).isEqualTo(30L);
        assertThat(reporterWith(-5).intervalSeconds()).isEqualTo(30L);
    }

    @Test
    void 配置了正数就用配置值() {
        assertThat(reporterWith(5).intervalSeconds()).isEqualTo(5L);
        assertThat(reporterWith(120).intervalSeconds()).isEqualTo(120L);
    }
}
