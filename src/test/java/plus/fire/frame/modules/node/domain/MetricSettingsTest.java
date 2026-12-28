package plus.fire.frame.modules.node.domain;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 指标设置（心跳/采集共用间隔）的真源与变更语义。
 *
 * <p>间隔真源只有库值/H7，NULL 属部署错误由启动自检拦截，
 * 本类不设任何默认值兜底——这里锁住"null 进 null 出"的口径，防止有人悄悄加回默认值。</p>
 */
class MetricSettingsTest {

    private MetricSettings newSettings() {
        return new MetricSettings(new NodeState());
    }

    @Test
    void 库值同步后间隔生效() {
        MetricSettings settings = newSettings();
        settings.apply(null, 60, null);
        assertThat(settings.intervalSeconds()).isEqualTo(60);
    }

    @Test
    void 未同步到库值时返回null而不是默认值() {
        // 方案 C：NULL 是部署错误，由启动自检拦截；这里必须原样透传 null
        assertThat(newSettings().intervalSeconds()).isNull();
        assertThat(newSettings().configuredInterval()).isNull();
    }

    @Test
    void h7下发即时覆盖库值() {
        MetricSettings settings = newSettings();
        settings.apply(null, 30, null);
        settings.apply(null, 15, null);
        assertThat(settings.intervalSeconds()).isEqualTo(15);
    }

    @Test
    void h7缺省项沿用当前值而不是改回默认() {
        MetricSettings settings = newSettings();
        settings.apply("1,2", 45, 7);
        settings.apply(null, null, null);
        assertThat(settings.items()).isEqualTo("1,2");
        assertThat(settings.intervalSeconds()).isEqualTo(45);
        assertThat(settings.keepDays()).isEqualTo(7);
    }

    @Test
    void 非正数间隔视为未就绪() {
        MetricSettings settings = newSettings();
        settings.apply(null, 0, null);
        assertThat(settings.intervalSeconds()).isNull();
    }

    @Test
    void 采集项未配置时全采() {
        MetricSettings settings = newSettings();
        assertThat(settings.collects(MetricSettings.ITEM_CPU)).isTrue();
        assertThat(settings.collects(MetricSettings.ITEM_TASKS)).isTrue();
    }

    @Test
    void 采集项按逗号串过滤() {
        MetricSettings settings = newSettings();
        settings.apply("1, 3", null, null);
        assertThat(settings.collects(MetricSettings.ITEM_CPU)).isTrue();
        assertThat(settings.collects(MetricSettings.ITEM_DISK)).isTrue();
        assertThat(settings.collects(MetricSettings.ITEM_MEMORY)).isFalse();
        assertThat(settings.collects(MetricSettings.ITEM_TASKS)).isFalse();
    }
}
