package plus.fire.frame.modules.ai.parser;


import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 返回解析口径：自动适配与通配键、[N] 跳过语义、候选兜底、值映射、聚合与行对齐、置信度归一、比较判定。
 */
class ResultDecoderTest {

    private AlgorithmSpec.OutputSpec rule(String slot, String path) {
        AlgorithmSpec.OutputSpec r = new AlgorithmSpec.OutputSpec();
        r.setSlot(slot);
        r.setFieldPath(path);
        return r;
    }

    /** 键即告警类型 + 逐条输出：通配键取键名（valueFrom=2）+ 行对齐，两条结果各走一次判定 */
    @Test
    void wildcardKeyNamesAlignPerItemRows() {
        String body = "{\"fire\":{\"score\":0.9},\"smoke\":{\"score\":0.5}}";
        AlgorithmSpec.OutputSpec type = rule("1", "*");
        type.setValueFrom("2");
        type.setAggregate("5");
        AlgorithmSpec.OutputSpec score = rule("2", "*.score");
        score.setValueType("6");
        score.setAggregate("5");
        ResultDecoder.Result r = ResultDecoder.parse(body, List.of(type, score));
        assertThat(r.alarmType).isEqualTo("fire");
        assertThat(r.confidence.doubleValue()).isEqualTo(0.9d);
        assertThat(r.rows).hasSize(2);
        assertThat(r.rows.get(0)).containsEntry("alarmType", "fire").containsEntry("confidence", "0.9000");
        assertThat(r.rows.get(1)).containsEntry("alarmType", "smoke").containsEntry("confidence", "0.5000");
        // 没配是否告警槽位：由告警类型非空推导
        assertThat(r.hasAlarm).isTrue();
    }

    /** [N] 落在对象上跳过下标继续（集合/对象自动适配），对象与数组返回同一规则可取值 */
    @Test
    void indexSkipsWhenTargetIsObject() {
        String body = "{\"data\":{\"type\":\"fire\"}}";
        AlgorithmSpec.OutputSpec type = rule("1", "data[0].type");
        ResultDecoder.Result r = ResultDecoder.parse(body, List.of(type));
        assertThat(r.alarmType).isEqualTo("fire");
    }

    /** .键名 命中数组时逐元素展开取值 */
    @Test
    void keyOnArrayExpandsEachElement() {
        String body = "{\"data\":[{\"type\":\"fire\",\"score\":0.9},{\"type\":\"smoke\",\"score\":0.5}]}";
        AlgorithmSpec.OutputSpec type = rule("1", "data.type");
        type.setAggregate("5");
        AlgorithmSpec.OutputSpec score = rule("2", "data.score");
        score.setValueType("6");
        score.setAggregate("5");
        ResultDecoder.Result r = ResultDecoder.parse(body, List.of(type, score));
        assertThat(r.rows).hasSize(2);
        assertThat(r.rows.get(0)).containsEntry("alarmType", "fire").containsEntry("confidence", "0.9000");
        assertThat(r.rows.get(1)).containsEntry("alarmType", "smoke").containsEntry("confidence", "0.5000");
    }

    /** 候选路径兜底：首选无命中才轮到 altPaths */
    @Test
    void altPathsUsedOnlyWhenPreferredMisses() {
        String body = "{\"result\":{\"alarm\":\"fire\"}}";
        AlgorithmSpec.OutputSpec type = rule("1", "data.type");
        type.setAltPaths("result.alarm\nother.type");
        ResultDecoder.Result r = ResultDecoder.parse(body, List.of(type));
        assertThat(r.alarmType).isEqualTo("fire");
    }

    /** 兜底链尾的默认值与正则抽取；数字去尾零 */
    @Test
    void defaultValueAndRegexFallbacks() {
        AlgorithmSpec.OutputSpec miss = rule("1", "nothing.here");
        miss.setDefaultValue("fallback");
        ResultDecoder.Result withDefault = ResultDecoder.parse("{}", List.of(miss));
        assertThat(withDefault.alarmType).isEqualTo("fallback");

        AlgorithmSpec.OutputSpec regex = rule("2", "nothing.here");
        regex.setRegexExpr("score[=: ]+(\\d+(?:\\.\\d+)?)");
        regex.setValueType("6");
        ResultDecoder.Result fromText = ResultDecoder.parse("识别结果 score: 87.5%", List.of(regex));
        assertThat(fromText.confidence.doubleValue()).isEqualTo(0.875d);
    }

    /** 值映射逐值生效；数字 1 与文本 "1" 按文本兜底 */
    @Test
    void valueMapAppliesPerValue() {
        AlgorithmSpec.OutputSpec type = rule("1", "data.type");
        type.setValueMap("{\"1\":\"fire\",\"2\":\"smoke\"}");
        ResultDecoder.Result r = ResultDecoder.parse("{\"data\":{\"type\":1}}", List.of(type));
        assertThat(r.alarmType).isEqualTo("fire");
    }

    /** 置信度归一化：去 %、>1 当百分数、≤0 或 >100 丢弃、保留 4 位小数 */
    @Test
    void confidenceNormalization() {
        assertThat(ResultDecoder.toConfidence("95%").doubleValue()).isEqualTo(0.95d);
        assertThat(ResultDecoder.toConfidence("0.95").doubleValue()).isEqualTo(0.95d);
        assertThat(ResultDecoder.toConfidence("87.5").doubleValue()).isEqualTo(0.875d);
        assertThat(ResultDecoder.toConfidence("150")).isNull();
        assertThat(ResultDecoder.toConfidence("0")).isNull();
        assertThat(ResultDecoder.toConfidence("置信度 88%").doubleValue()).isEqualTo(0.88d);
    }

    /** 是否告警槽位：配了比较运算先比较，否则真值表；数字非零也算 true */
    @Test
    void hasAlarmCompareOpAndTruthTable() {
        AlgorithmSpec.OutputSpec hit = rule("3", "data.confidence");
        hit.setCompareOp("1");
        hit.setCompareValue("0.8");
        ResultDecoder.Result byCompare = ResultDecoder.parse("{\"data\":{\"confidence\":0.9}}", List.of(hit));
        assertThat(byCompare.hasAlarm).isTrue();

        AlgorithmSpec.OutputSpec byWord = rule("3", "data.flag");
        ResultDecoder.Result r = ResultDecoder.parse("{\"data\":{\"flag\":\"是\"}}", List.of(byWord));
        assertThat(r.hasAlarm).isTrue();
        ResultDecoder.Result zero = ResultDecoder.parse("{\"data\":{\"flag\":0}}", List.of(byWord));
        assertThat(zero.hasAlarm).isFalse();
    }

    /** 响应夹在自然语言里也能抠出 JSON；报文全不可解析返回无结果说明而不是抛异常 */
    @Test
    void extractsJsonFromPlainTextAndNeverThrows() {
        AlgorithmSpec.OutputSpec type = rule("1", "type");
        ResultDecoder.Result r = ResultDecoder.parse("前置说明 {\"type\":\"fire\"} 后置说明", List.of(type));
        assertThat(r.alarmType).isEqualTo("fire");

        ResultDecoder.Result garbage = ResultDecoder.parse("完全不是 JSON", List.of(type));
        assertThat(garbage.message).isNotBlank();
        assertThat(garbage.alarmType).isNull();

        ResultDecoder.Result empty = ResultDecoder.parse("   ", List.of(type));
        assertThat(empty.message).contains("为空");
    }

    /** required 取不到进缺失清单；经纬度只进结果字段不落库（无对应行键） */
    @Test
    void missingRequiredRecordedAndExtrasKept() {
        AlgorithmSpec.OutputSpec type = rule("1", "nothing");
        type.setRequired("1");
        AlgorithmSpec.OutputSpec lon = rule("5", "pos.lng");
        ResultDecoder.Result r = ResultDecoder.parse("{\"pos\":{\"lng\":116.4}}", List.of(type, lon));
        assertThat(r.missing).containsExactly("nothing");
        assertThat(r.longitude).isEqualTo("116.4");
    }

    /** 聚合 2/3/4：最大、最小按数值比；全部拼接逗号 */
    @Test
    void aggregatesMaxMinJoin() {
        String body = "{\"v\":[3,1,2]}";
        AlgorithmSpec.OutputSpec max = rule("2", "v");
        max.setAggregate("2");
        AlgorithmSpec.OutputSpec min = rule("9", "v");
        min.setAggregate("3");
        min.setFieldName("minV");
        AlgorithmSpec.OutputSpec join = rule("9", "v");
        join.setAggregate("4");
        join.setFieldName("allV");
        ResultDecoder.Result r = ResultDecoder.parse(body, List.of(max, min, join));
        assertThat(r.confidence.doubleValue()).isEqualTo(3d);
        assertThat(r.extras.get("minV")).isEqualTo("1");
        assertThat(r.extras.get("allV")).isEqualTo("3,1,2");
    }

    /** 未配置输出规则或报文为空时给出原因，不抛异常（无结果不算调用失败） */
    @Test
    void parseNeverThrowsOnMissingInputs() {
        ResultDecoder.Result noRules = ResultDecoder.parse("{}", List.of());
        assertThat(noRules.message).contains("未配置输出字段");
        ResultDecoder.Result noBody = ResultDecoder.parse(null, List.of(rule("1", "a")));
        assertThat(noBody.message).contains("为空");
    }
}
