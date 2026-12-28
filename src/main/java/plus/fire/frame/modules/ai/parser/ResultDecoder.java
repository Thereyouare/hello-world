package plus.fire.frame.modules.ai.parser;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONArray;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.ai.model.AlgorithmSpec;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 算法返回解析：按出参规则从响应里读槽位 + 附加字段。
 *
 * <p>执行端不猜字段名——哪个字段是告警类型、哪个是置信度，全部由快照的「输出参数」决定；
 * 平台返回什么形状（对象、数组、夹在自然语言里）都按同一套路径规则取值。
 * 候选路径兜底 → 取值（字段值/键名）→ 逐值归一化/映射 → 聚合 → 槽位语义；
 * 逐条输出按行对齐：主值取第一条，全部值进行表。</p>
 *
 * <p>「有没有结果」以是否告警槽位为准；没配该槽位时由告警类型是否取到推导。
 * 要不要告警由告警规则决定（控制面），这里只回判定结果。</p>
 */
public final class ResultDecoder {

    /** 置信度上限 / 归一化保留位数 */
    private static final BigDecimal PERCENT_MAX = BigDecimal.valueOf(100);

    private ResultDecoder() {
    }

    /** 解析结果：槽位 + 附加字段 + 逐条行；主要槽位全空 = 无结果 */
    public static final class Result {
        public String alarmType;
        public BigDecimal confidence;
        public Boolean hasAlarm;
        public String box;
        /** 经度 / 纬度：只解析供排障，不落库（b_ai_call_log 无对应列） */
        public String longitude;
        public String latitude;
        public final Map<String, String> extras = new LinkedHashMap<>();
        public final List<String> missing = new ArrayList<>();
        /** 逐条输出的行（每行一条识别结果；行键=槽位固定名或附加字段列名；未配逐条输出时至多一行） */
        public final List<Map<String, String>> rows = new ArrayList<>();
        public String message;
    }

    /**
     * 解析入口。
     *
     * @param rawBody 原始响应报文
     * @param outputs 快照的输出规则
     * @return 解析结果（非空；规则缺失或报文为空时 message 说明原因）
     */
    public static Result parse(String rawBody, List<AlgorithmSpec.OutputSpec> outputs) {
        Result result = new Result();
        if (rawBody == null || rawBody.isBlank()) {
            result.message = "响应报文为空";
            return result;
        }
        if (outputs == null || outputs.isEmpty()) {
            result.message = "该算法未配置输出字段，无法解析返回结果";
            return result;
        }
        Object root = buildRoot(rawBody);
        // 纯文本报文不提前放弃：把原文当伪根继续走规则（正则兜底/默认值仍可用），一条都没命中才给 message
        boolean plainText = root == null;
        if (plainText) {
            root = rawBody;
        }
        for (AlgorithmSpec.OutputSpec rule : outputs) {
            RuleRead read = readRule(root, rule);
            String slot = orDefault(rule.getSlot(), "");
            if (FrameConstants.ALGO_SLOT_EXTRA.equals(slot)) {
                if (read.aggregated() != null) {
                    result.extras.put(columnName(rule), read.aggregated());
                }
                recordRows(result, rule, rowKeyOf(rule), read);
                continue;
            }
            recordSlot(result, rule, slot, read);
        }
        if (plainText && result.alarmType == null && result.confidence == null && result.extras.isEmpty()
                && result.rows.isEmpty()) {
            result.message = "响应报文不是合法 JSON，且未能从文本中提取到 JSON";
        }
        if (result.hasAlarm == null) {
            // 没配「是否告警」槽位：由告警类型是否为空推导
            result.hasAlarm = result.alarmType != null && !result.alarmType.isBlank();
        }
        return result;
    }

    /** 一条规则的读取结果：聚合主值 + 逐条输出值 + 命中说明 */
    private record RuleRead(String aggregated, List<String> perItem, String matchedPath) {
    }

    /** 单条规则读取：正则优先 → 首选路径 → altPaths → 先抠 JSON → 正则兜底 → 默认值 */
    private static RuleRead readRule(Object root, AlgorithmSpec.OutputSpec rule) {
        String regexExpr = orDefault(rule.getRegexExpr(), "");
        // 正则优先：对整段原文取第一个分组
        if (FrameConstants.ALGO_TEXT_REGEX_FIRST.equals(rule.getTextExtract()) && !regexExpr.isBlank()) {
            String candidate = applyRegex(root.toString(), regexExpr);
            if (candidate != null && !candidate.isBlank()) {
                return singleRead(candidate, "regex:" + regexExpr, rule);
            }
        }
        String matchedPath = orDefault(rule.getFieldPath(), "");
        List<PathHit> hits = resolveAll(root, matchedPath);
        if (noText(hits, rule) && rule.getAltPaths() != null) {
            for (String alt : rule.getAltPaths().split("\n")) {
                String path = alt.trim();
                if (path.isEmpty()) {
                    continue;
                }
                List<PathHit> altHits = resolveAll(root, path);
                if (!noText(altHits, rule)) {
                    hits = altHits;
                    matchedPath = path;
                    break;
                }
            }
        }
        if (noText(hits, rule) && FrameConstants.ALGO_TEXT_JSON_FIRST.equals(rule.getTextExtract())) {
            String extracted = extractJson(root.toString());
            if (extracted != null) {
                hits = resolveAll(JSONUtil.parse(extracted), rule.getFieldPath());
                matchedPath = matchedPath + "（先抠 JSON）";
            }
        }
        if (noText(hits, rule) && !regexExpr.isBlank()) {
            String candidate = applyRegex(root.toString(), regexExpr);
            if (candidate != null && !candidate.isBlank()) {
                return singleRead(candidate, "regex:" + regexExpr, rule);
            }
        }
        if (noText(hits, rule) && notBlank(rule.getDefaultValue())) {
            return singleRead(rule.getDefaultValue(), "默认值", rule);
        }
        // 逐值处理：取值（字段值/对象键名）→ 类型归一化 → 值映射
        List<String> values = new ArrayList<>();
        for (PathHit hit : hits) {
            Object picked = FrameConstants.ALGO_VALUE_FROM_KEY.equals(rule.getValueFrom()) ? hit.key() : hit.value();
            String text = textOf(picked, rule);
            if (text != null) {
                values.add(mapValue(text, rule));
            }
        }
        return aggregateValues(values, rule, matchedPath);
    }

    private static RuleRead singleRead(String value, String matchedPath, AlgorithmSpec.OutputSpec rule) {
        String text = textOf(value, rule);
        List<String> values = text == null ? List.of() : List.of(mapValue(text, rule));
        return aggregateValues(values, rule, matchedPath);
    }

    private static boolean noText(List<PathHit> hits, AlgorithmSpec.OutputSpec rule) {
        for (PathHit hit : hits) {
            Object picked = FrameConstants.ALGO_VALUE_FROM_KEY.equals(rule.getValueFrom()) ? hit.key() : hit.value();
            if (textOf(picked, rule) != null) {
                return false;
            }
        }
        return true;
    }

    /** 单个命中转文本：数字先转 plain 文本再统一走类型归一化（保证 confidence 等 valueType 对数字命中同样生效） */
    private static String textOf(Object value, AlgorithmSpec.OutputSpec rule) {
        if (value == null) {
            return null;
        }
        String text;
        if (value instanceof BigDecimal d) {
            text = d.stripTrailingZeros().toPlainString();
        } else if (value instanceof Number n) {
            text = new BigDecimal(n.toString()).stripTrailingZeros().toPlainString();
        } else if (value instanceof JSONObject || value instanceof JSONArray) {
            return value.toString();
        } else {
            text = value.toString();
        }
        String valueType = orDefault(rule.getValueType(), "");
        if (FrameConstants.ALGO_VALUE_CONFIDENCE.equals(valueType)) {
            BigDecimal c = toConfidence(text);
            return c == null ? null : c.toPlainString();
        }
        if (FrameConstants.ALGO_VALUE_BOOL_TABLE.equals(valueType)) {
            Boolean b = toBoolean(text, rule);
            return b == null ? null : (b ? "true" : "false");
        }
        if (text.isBlank() || "null".equalsIgnoreCase(text.trim())) {
            return null;
        }
        return text;
    }

    /** 值映射：逐值查表；映射写坏原样返回，不让整次解析失败 */
    private static String mapValue(String text, AlgorithmSpec.OutputSpec rule) {
        String valueMap = rule.getValueMap();
        if (valueMap == null || valueMap.isBlank()) {
            return text;
        }
        try {
            JSONObject map = JSONUtil.parseObj(valueMap);
            if (map.containsKey(text)) {
                return String.valueOf(map.get(text));
            }
            String trimmed = text.trim();
            if (map.containsKey(trimmed)) {
                return String.valueOf(map.get(trimmed));
            }
        } catch (Exception ignored) {
            // 映射写坏不让整次解析失败
        }
        return text;
    }

    /** 聚合：1 第一个 2 最大 3 最小（按数值比，转不了跳过，全跳过取第一个） 4 逗号拼接 5 逐条输出（主值取第一条） */
    private static RuleRead aggregateValues(List<String> values, AlgorithmSpec.OutputSpec rule, String matchedPath) {
        if (values.isEmpty()) {
            return new RuleRead(null, values, matchedPath);
        }
        String agg = StrUtil.blankToDefault(rule.getAggregate(), FrameConstants.ALGO_AGG_FIRST);
        return switch (agg) {
            case FrameConstants.ALGO_AGG_MAX, FrameConstants.ALGO_AGG_MIN -> {
                String best = null;
                BigDecimal bestNum = null;
                for (String text : values) {
                    BigDecimal num = toNumberOrNull(text);
                    if (num == null) {
                        continue;
                    }
                    if (bestNum == null
                            || (FrameConstants.ALGO_AGG_MAX.equals(agg) ? num.compareTo(bestNum) > 0
                            : num.compareTo(bestNum) < 0)) {
                        bestNum = num;
                        best = text;
                    }
                }
                yield new RuleRead(best != null ? best : values.get(0), values, matchedPath);
            }
            case FrameConstants.ALGO_AGG_JOIN -> new RuleRead(String.join(",", values), values, matchedPath);
            case FrameConstants.ALGO_AGG_PER_ITEM -> new RuleRead(values.get(0), values, matchedPath);
            default -> new RuleRead(values.get(0), values, matchedPath);
        };
    }

    private static BigDecimal toNumberOrNull(String text) {
        try {
            return new BigDecimal(text.trim());
        } catch (Exception e) {
            return null;
        }
    }

    private static void recordSlot(Result result, AlgorithmSpec.OutputSpec rule, String slot, RuleRead read) {
        if (read.aggregated() == null) {
            if (FrameConstants.ALGO_FLAG_YES.equals(rule.getRequired())) {
                result.missing.add(columnName(rule));
            }
            return;
        }
        switch (slot) {
            case FrameConstants.ALGO_SLOT_ALARM_TYPE -> result.alarmType = read.aggregated();
            // 聚合值可能是普通数值而非置信度口径（如复用置信度槽位取聚合结果），先按数值直取，失败再走归一化
            case FrameConstants.ALGO_SLOT_CONFIDENCE -> {
                BigDecimal num = toNumberOrNull(read.aggregated());
                result.confidence = num != null ? num : toConfidence(read.aggregated());
            }
            case FrameConstants.ALGO_SLOT_HAS_ALARM -> result.hasAlarm = toBoolean(read.aggregated(), rule);
            case FrameConstants.ALGO_SLOT_BOX -> result.box = read.aggregated();
            case FrameConstants.ALGO_SLOT_LONGITUDE -> result.longitude = read.aggregated();
            case FrameConstants.ALGO_SLOT_LATITUDE -> result.latitude = read.aggregated();
            default -> result.extras.put(columnName(rule), read.aggregated());
        }
        recordRows(result, rule, rowKeyOf(rule), read);
    }

    /** 行键：槽位用固定名（调用方按槽位落库），附加字段用列名 */
    private static String rowKeyOf(AlgorithmSpec.OutputSpec rule) {
        return switch (orDefault(rule.getSlot(), "")) {
            case FrameConstants.ALGO_SLOT_ALARM_TYPE -> "alarmType";
            case FrameConstants.ALGO_SLOT_CONFIDENCE -> "confidence";
            case FrameConstants.ALGO_SLOT_HAS_ALARM -> "hasAlarm";
            case FrameConstants.ALGO_SLOT_BOX -> "box";
            case FrameConstants.ALGO_SLOT_LONGITUDE -> "longitude";
            case FrameConstants.ALGO_SLOT_LATITUDE -> "latitude";
            default -> columnName(rule);
        };
    }

    /** 行对齐：逐条输出的规则每个值占一行；未配逐条输出的规则只把值放第 1 行 */
    private static void recordRows(Result result, AlgorithmSpec.OutputSpec rule, String column, RuleRead read) {
        boolean perItem = FrameConstants.ALGO_AGG_PER_ITEM.equals(
                StrUtil.blankToDefault(rule.getAggregate(), FrameConstants.ALGO_AGG_FIRST))
                && read.perItem().size() > 1;
        List<String> values = perItem ? read.perItem() : List.of(read.aggregated());
        for (int i = 0; i < values.size(); i++) {
            while (result.rows.size() <= i) {
                result.rows.add(new LinkedHashMap<>());
            }
            result.rows.get(i).put(column, values.get(i));
        }
    }

    /** 列名：规则字段名优先，回退首选路径 */
    private static String columnName(AlgorithmSpec.OutputSpec rule) {
        String name = orDefault(rule.getFieldName(), "");
        if (!name.isBlank()) {
            return name;
        }
        String path = orDefault(rule.getFieldPath(), "");
        return path.isBlank() ? "slot-" + orDefault(rule.getSlot(), "") : path;
    }

    /** 布尔判定：配了比较运算先比较（等值优先数字再退文本；7=正则 contains），否则真值表，数字非零也算 true */
    private static Boolean toBoolean(String text, AlgorithmSpec.OutputSpec rule) {
        String op = orDefault(rule.getCompareOp(), "");
        String expect = orDefault(rule.getCompareValue(), "");
        if (!op.isBlank() && !expect.isBlank()) {
            return compare(text, op, expect);
        }
        String trimmed = text == null ? "" : text.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        String lower = trimmed.toLowerCase();
        for (String word : FrameConstants.ALGO_TRUE_WORDS) {
            if (word.equals(lower)) {
                return Boolean.TRUE;
            }
        }
        for (String word : FrameConstants.ALGO_FALSE_WORDS) {
            if (word.equals(lower)) {
                return Boolean.FALSE;
            }
        }
        try {
            return new BigDecimal(lower).compareTo(BigDecimal.ZERO) != 0;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Boolean compare(String actual, String op, String expect) {
        if (FrameConstants.ALGO_CMP_REGEX.equals(op)) {
            try {
                return Pattern.compile(expect).matcher(actual).find();
            } catch (Exception e) {
                return null;
            }
        }
        if (FrameConstants.ALGO_CMP_EQ.equals(op) || FrameConstants.ALGO_CMP_NE.equals(op)) {
            int cmp;
            try {
                cmp = new BigDecimal(actual.trim()).compareTo(new BigDecimal(expect.trim()));
            } catch (NumberFormatException e) {
                cmp = actual.trim().compareTo(expect.trim());
            }
            return FrameConstants.ALGO_CMP_EQ.equals(op) ? cmp == 0 : cmp != 0;
        }
        try {
            int c = new BigDecimal(actual.trim()).compareTo(new BigDecimal(expect.trim()));
            return switch (op) {
                case FrameConstants.ALGO_CMP_GT -> c > 0;
                case FrameConstants.ALGO_CMP_GTE -> c >= 0;
                case FrameConstants.ALGO_CMP_LT -> c < 0;
                case FrameConstants.ALGO_CMP_LTE -> c <= 0;
                default -> null;
            };
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** 置信度归一化：去 %/空白；>1 当百分数 ÷100；≤0 或 >100 丢弃；保留 4 位小数 */
    public static BigDecimal toConfidence(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        String cleaned = text.trim().replace("%", "").replace("％", "");
        if (!cleaned.matches("^-?\\d+(\\.\\d+)?$")) {
            String num = applyRegex(cleaned, "(-?\\d+(?:\\.\\d+)?)");
            if (num == null) {
                return null;
            }
            cleaned = num;
        }
        BigDecimal value;
        try {
            value = new BigDecimal(cleaned);
        } catch (NumberFormatException e) {
            return null;
        }
        if (value.compareTo(BigDecimal.ZERO) <= 0 || value.compareTo(PERCENT_MAX) > 0) {
            return null;
        }
        if (value.compareTo(BigDecimal.ONE) > 0) {
            value = value.divide(PERCENT_MAX, 6, RoundingMode.HALF_UP);
        }
        return value.setScale(4, RoundingMode.HALF_UP);
    }

    private static String applyRegex(String text, String regex) {
        try {
            Matcher m = Pattern.compile(regex).matcher(text);
            if (!m.find()) {
                return null;
            }
            return m.groupCount() >= 1 ? m.group(1) : m.group();
        } catch (Exception e) {
            return null;
        }
    }

    /** 响应根：先按纯 JSON 解析，失败从全文抠第一个 JSON 结构 */
    private static Object buildRoot(String rawBody) {
        String text = rawBody.trim();
        if (isValidJson(text)) {
            return JSONUtil.parse(text);
        }
        String extracted = extractJson(text);
        return extracted == null ? null : JSONUtil.parse(extracted);
    }

    /** 是否合法 JSON */
    private static boolean isValidJson(String text) {
        if (text == null || text.isBlank()) {
            return false;
        }
        try {
            JSONUtil.parse(text.trim());
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** 从一段可能夹着自然语言的文本里按括号配对抠出第一个 JSON 结构（跳过字符串内的括号与转义） */
    private static String extractJson(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        if (isValidJson(text)) {
            return text.trim();
        }
        int start = -1;
        char openChar = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '{' || c == '[') {
                start = i;
                openChar = c;
                break;
            }
        }
        if (start < 0) {
            return null;
        }
        char closeChar = openChar == '{' ? '}' : ']';
        int depth = 0;
        boolean inString = false;
        boolean escape = false;
        for (int i = start; i < text.length(); i++) {
            char c = text.charAt(i);
            if (escape) {
                escape = false;
                continue;
            }
            if (c == '\\') {
                escape = true;
                continue;
            }
            if (c == '"') {
                inString = !inString;
                continue;
            }
            if (inString) {
                continue;
            }
            if (c == openChar) {
                depth++;
            } else if (c == closeChar && --depth == 0) {
                String candidate = text.substring(start, i + 1);
                return isValidJson(candidate) ? candidate : null;
            }
        }
        return null;
    }

    // ==================== 路径读取（与拼装写入同一套路径规则） ====================

    /** 一次路径命中：完整路径 + 命中处的键名 + 值（valueFrom=2 时直接取键名当值） */
    private record PathHit(String path, String key, Object value) {
    }

    /**
     * 按路径读取全部命中（集合/对象自动适配 + 通配键）：
     * [N] 命中数组按下标取（越界丢弃）、落在对象/标量上跳过下标继续；
     * 通配键命中数组逐元素、对象逐键展开一层；.键名 命中数组时对每个含该键的元素继续取。
     */
    private static List<PathHit> resolveAll(Object root, String path) {
        List<PathHit> current = new ArrayList<>();
        if (root == null || !notBlank(path)) {
            return current;
        }
        current.add(new PathHit("", "", root));
        for (Object seg : parseSegments(path)) {
            List<PathHit> next = new ArrayList<>();
            if (seg instanceof Integer index) {
                for (PathHit hit : current) {
                    Object node = hit.value();
                    if (node instanceof JSONArray arr) {
                        if (index >= 0 && index < arr.size()) {
                            next.add(new PathHit(hit.path() + "[" + index + "]", String.valueOf(index), arr.get(index)));
                        }
                    } else if (node != null) {
                        // 落在对象/标量上：老配置写死下标、这次返回对象，跳过下标继续
                        next.add(hit);
                    }
                }
            } else if ("*".equals(seg)) {
                for (PathHit hit : current) {
                    expandEntries(hit, hit.value(), next);
                }
            } else {
                String key = (String) seg;
                for (PathHit hit : current) {
                    Object node = hit.value();
                    if (node instanceof JSONArray arr) {
                        for (int i = 0; i < arr.size(); i++) {
                            Object item = arr.get(i);
                            if (item instanceof JSONObject obj && obj.containsKey(key)) {
                                next.add(new PathHit(hit.path() + "[" + i + "]." + key, key, obj.get(key)));
                            }
                        }
                    } else if (node instanceof JSONObject obj && obj.containsKey(key)) {
                        String childPath = hit.path().isEmpty() ? key : hit.path() + "." + key;
                        next.add(new PathHit(childPath, key, obj.get(key)));
                    }
                }
            }
            current = next;
        }
        // 末段直接命中数组时展开成逐元素命中（如路径就是数组字段本身），否则聚合/拼接拿到的是整段数组文本
        List<PathHit> expanded = new ArrayList<>();
        for (PathHit hit : current) {
            if (hit.value() instanceof JSONArray arr) {
                expandEntries(hit, arr, expanded);
            } else {
                expanded.add(hit);
            }
        }
        return expanded;
    }

    /** 通配键展开：数组逐元素、对象逐键，path 追加 [i] 或 .键名 */
    private static void expandEntries(PathHit hit, Object node, List<PathHit> next) {
        if (node instanceof JSONArray arr) {
            for (int i = 0; i < arr.size(); i++) {
                next.add(new PathHit(hit.path() + "[" + i + "]", String.valueOf(i), arr.get(i)));
            }
        } else if (node instanceof JSONObject obj) {
            for (String entryKey : obj.keySet()) {
                String entryPath = hit.path().isEmpty() ? entryKey : hit.path() + "." + entryKey;
                next.add(new PathHit(entryPath, entryKey, obj.get(entryKey)));
            }
        }
    }

    /** 路径拆段：字符串键 或 整数下标（与模板协议写入共用同一语法） */
    private static List<Object> parseSegments(String path) {
        List<Object> segments = new ArrayList<>();
        if (!notBlank(path)) {
            return segments;
        }
        Matcher m = SEGMENT_PATTERN.matcher(path);
        while (m.find()) {
            if (m.group(1) != null) {
                segments.add(m.group(1));
            } else {
                segments.add(Integer.valueOf(m.group(2)));
            }
        }
        return segments;
    }

    /** 键名里的路径段：name 或 [N] */
    private static final Pattern SEGMENT_PATTERN = Pattern.compile("([^.\\[\\]]+)|\\[(\\d+)]");

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }

    private static String orDefault(String value, String fallback) {
        return value == null || value.isEmpty() ? fallback : value;
    }
}
