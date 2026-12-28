package plus.fire.frame.modules.ai.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 快照契约反序列化：驼峰键名与新字段（参数树三件套、请求头清单段模型、出参 valueFrom/sortNo）。
 */
class AlgorithmSpecTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void deserializesHeaderRowsWithSegmentsAndEncrypt() throws Exception {
        String json = """
                {
                  "name": "烟火了望", "version": "v1", "platform": "demo",
                  "apiUrl": "https://api.example.com/algo", "appId": "app-001",
                  "timeout": 30, "retryTimes": 2,
                  "params": [
                    {"parentId": "0", "keySegment": "data", "nodeType": "4", "paramType": "1",
                     "paramKey": "data", "valueSource": "31", "fixedValue": "", "sortNo": 1},
                    {"parentId": "data", "keySegment": "code", "nodeType": "1", "paramType": "1",
                     "paramKey": "data.code", "valueSource": "33", "sortNo": 2,
                     "varName": "code", "needInput": "1", "dependsOn": "data"}
                  ],
                  "auth": {
                    "httpMethod": "2", "contentType": "application/json",
                    "headers": [
                      {"name": "X-Ts", "enabled": true, "send": false, "sep": "&",
                       "segments": [
                         {"type": "3", "unit": "1", "offset": 30, "format": "1",
                          "encrypt": {"alg": "2", "output": "1", "keySource": "1", "secretRef": "appKey"}},
                         {"type": "2", "refSep": "-",
                          "refs": [{"kind": "text", "value": "B"}, {"kind": "param", "value": "code"}]}
                       ]}
                    ],
                    "authType": "6", "signAlg": "1", "signSource": "ts", "signOrder": "1", "signOutput": "1"
                  },
                  "outputs": [
                    {"slot": "1", "fieldPath": "data.type", "valueType": "1",
                     "valueFrom": "2", "aggregate": "5", "sortNo": 1, "required": "1"}
                  ]
                }
                """;
        AlgorithmSpec spec = mapper.readValue(json, AlgorithmSpec.class);
        assertThat(spec.getName()).isEqualTo("烟火了望");
        assertThat(spec.getParams()).hasSize(2);
        AlgorithmSpec.ParamSpec leaf = spec.getParams().get(1);
        assertThat(leaf.getParentId()).isEqualTo("data");
        assertThat(leaf.getVarName()).isEqualTo("code");
        assertThat(leaf.getDependsOn()).isEqualTo("data");

        AlgorithmSpec.HeaderRow row = spec.getAuth().getHeaders().get(0);
        assertThat(row.getSegments()).hasSize(2);
        AlgorithmSpec.Segment seg = row.getSegments().get(0);
        assertThat(seg.getType()).isEqualTo("3");
        assertThat(seg.getEncrypt().getAlg()).isEqualTo("2");
        assertThat(row.getSegments().get(1).getRefs()).hasSize(2);
        assertThat(row.getSegments().get(1).getRefs().get(1).getKind()).isEqualTo("param");

        AlgorithmSpec.OutputSpec out = spec.getOutputs().get(0);
        assertThat(out.getValueFrom()).isEqualTo("2");
        assertThat(out.getAggregate()).isEqualTo("5");
        assertThat(out.getSortNo()).isEqualTo(1);
        assertThat(spec.isTemplated()).isTrue();
    }

    /** 未知键静默忽略：控制面加字段不得让执行端解析失败 */
    @Test
    void unknownKeysAreIgnored() throws Exception {
        String json = "{\"name\":\"n\",\"futureKey\":123,\"params\":[{\"stepNo\":9,\"nodeType\":\"1\"}],"
                + "\"outputs\":[{\"slot\":\"9\"}],\"auth\":{}}";
        AlgorithmSpec spec = mapper.readValue(json, AlgorithmSpec.class);
        assertThat(spec.getName()).isEqualTo("n");
        assertThat(spec.getParams().get(0).getNodeType()).isEqualTo("1");
    }

    /** 没配参数或输出规则时不算模板化：空请求不值得发 */
    @Test
    void templatedRequiresParamsAndOutputs() {
        AlgorithmSpec spec = new AlgorithmSpec();
        spec.setParams(List.of(new AlgorithmSpec.ParamSpec()));
        assertThat(spec.isTemplated()).isFalse();
        spec.setOutputs(List.of(new AlgorithmSpec.OutputSpec()));
        assertThat(spec.isTemplated()).isTrue();
    }
}
