package plus.fire.frame.modules.longconn.domain.sampling;

import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 规则的生效时间窗：单段、多段或全天三种模式，解析自任务参数列 {@code b_frame_task.time_start}。
 *
 * <p>【能力边界】本类是纯判定结构，不感知线程与设备；判定统一按业务时区的
 * {@link ZonedDateTime} 进行（由调度器每轮统一采样，保证同一批次内口径一致）。
 * 解析失败抛 {@link IllegalArgumentException}，由到达链路转成任务失败收口，
 * 不做"非法配置按全天处理"的静默兜底。</p>
 */
public class ExecutionWindow {

    /** 生效时段写法统一为 24 小时制 HH:mm-HH:mm，逗号分隔多段 */
    private static final String RANGE_SEPARATOR = "-";
    /** 多段之间的分隔符：兼容中英文逗号与分号，减少控制面配置格式踩坑 */
    private static final String SEGMENT_SEPARATOR = "[,，;；]";

    /** 时间窗模式：与时段条数一一对应，由工厂方法推导，不允许外部随意指定 */
    public enum WindowMode {
        /** 全天生效：无时段限制 */
        ALL_DAY,
        /** 单时段生效 */
        SINGLE_RANGE,
        /** 多时段生效（段与段之间不允许重叠，首尾相接允许） */
        MULTIPLE_RANGES
    }

    /** 全天单例：所有规则共用，避免为"无时段限制"这种常见配置重复建对象 */
    private static final ExecutionWindow ALL_DAY_INSTANCE = new ExecutionWindow(WindowMode.ALL_DAY, List.of());

    private final WindowMode mode;
    private final List<ExecutionTimeRange> ranges;

    private ExecutionWindow(WindowMode mode, List<ExecutionTimeRange> ranges) {
        if (mode == null || ranges == null) {
            throw new IllegalArgumentException("生效时间窗的模式与时段列表不能为空");
        }
        switch (mode) {
            case ALL_DAY -> {
                if (!ranges.isEmpty()) {
                    throw new IllegalArgumentException("全天模式不允许携带生效时段");
                }
            }
            case SINGLE_RANGE -> {
                if (ranges.size() != 1) {
                    throw new IllegalArgumentException("单时段模式必须且只能携带一个时段");
                }
            }
            case MULTIPLE_RANGES -> {
                if (ranges.size() < 2) {
                    throw new IllegalArgumentException("多时段模式至少需要两个时段");
                }
                validateNoOverlap(ranges);
            }
            default -> throw new IllegalArgumentException("未知的时间窗模式：" + mode);
        }
        this.mode = mode;
        this.ranges = List.copyOf(ranges);
    }

    /** 多时段互斥校验：任两段重叠即拒绝，避免配置歧义导致同一时刻重复判定 */
    private static void validateNoOverlap(List<ExecutionTimeRange> ranges) {
        for (int i = 0; i < ranges.size(); i++) {
            for (int j = i + 1; j < ranges.size(); j++) {
                if (overlaps(ranges.get(i), ranges.get(j))) {
                    throw new IllegalArgumentException("生效时段存在重叠：" + ranges.get(i) + " 与 " + ranges.get(j));
                }
            }
        }
    }

    /**
     * 两段是否重叠。跨零点段先拆成不跨零点的子段再两两比较；
     * 比较用左闭右开口径，首尾相接（如 08:00-10:00 与 10:00-12:00）不算重叠。
     */
    private static boolean overlaps(ExecutionTimeRange a, ExecutionTimeRange b) {
        for (LocalTime[] sa : expand(a)) {
            for (LocalTime[] sb : expand(b)) {
                // 子段统一为 [start, end)，end 为 null 表示到午夜（用当天最大时刻近似，时段分辨率是分钟）
                LocalTime aStart = sa[0];
                LocalTime aEnd = sa[1] == null ? LocalTime.MAX : sa[1];
                LocalTime bStart = sb[0];
                LocalTime bEnd = sb[1] == null ? LocalTime.MAX : sb[1];
                // 两段分离当且仅当一段的起点不早于另一段的终点（相等即首尾相接，允许）
                boolean separated = !aStart.isBefore(bEnd) || !bStart.isBefore(aEnd);
                if (!separated) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 把时段展开成不跨零点的 [start, end) 子段列表；end 为 null 表示到 24:00。
     * 时段分辨率是分钟，这里用 LocalTime.MAX 之前的分钟粒度即可精确表达"到午夜"。
     */
    private static List<LocalTime[]> expand(ExecutionTimeRange range) {
        List<LocalTime[]> segments = new ArrayList<>(2);
        if (range.getStartTime().isBefore(range.getEndTime())) {
            segments.add(new LocalTime[]{range.getStartTime(), range.getEndTime()});
            return segments;
        }
        // 跨零点：拆成 [start, 24:00) 与 [0:00, end)
        segments.add(new LocalTime[]{range.getStartTime(), null});
        segments.add(new LocalTime[]{LocalTime.MIN, range.getEndTime()});
        return segments;
    }

    /** 全天时间窗：time_start 为空时的默认口径 */
    public static ExecutionWindow allDay() {
        return ALL_DAY_INSTANCE;
    }

    /**
     * 按长流任务的「起点 + 持续时长」构建每日生效窗口。
     *
     * <p>【业务行为】控制面在任务快照上写 {@code time_start}（HH:mm 起点）与
     * {@code long_duration_minutes}（每日持续分钟数，可跨天隔夜）：起点为空 → 全天；
     * 时长 ≥ 1440 分钟等价于全天；其余情况构造成单段 [start, start+duration)，
     * 跨零点由 {@link ExecutionTimeRange} 原生支持（如 23:00 起 120 分钟 → 23:00-01:00）。</p>
     *
     * <p>解析失败（起点格式错、时长非正数）抛 {@link IllegalArgumentException}，
     * 由到达链路转成任务失败收口，不做静默兜底。</p>
     *
     * @param timeStart       生效时段开始时间 HH:mm，可为 null/空白（视为全天）
     * @param durationMinutes 每日生效窗口持续分钟数，必须为正数
     */
    public static ExecutionWindow fromDailyWindow(String timeStart, int durationMinutes) {
        if (durationMinutes <= 0) {
            throw new IllegalArgumentException("抽帧时长必须为正数（分钟），当前：" + durationMinutes);
        }
        if (timeStart == null || timeStart.isBlank() || durationMinutes >= 24 * 60) {
            return ALL_DAY_INSTANCE;
        }
        LocalTime start;
        try {
            start = LocalTime.parse(timeStart.trim());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("生效时段开始时间非法，应为 24 小时制 HH:mm：" + timeStart);
        }
        return of(List.of(new ExecutionTimeRange(start, start.plusMinutes(durationMinutes))));
    }

    /** 按时段列表构建时间窗并推导模式（空列表即全天） */
    public static ExecutionWindow of(List<ExecutionTimeRange> ranges) {
        if (ranges == null || ranges.isEmpty()) {
            return ALL_DAY_INSTANCE;
        }
        if (ranges.size() == 1) {
            return new ExecutionWindow(WindowMode.SINGLE_RANGE, ranges);
        }
        return new ExecutionWindow(WindowMode.MULTIPLE_RANGES, ranges);
    }

    /**
     * 解析任务参数里的生效时段串。
     *
     * <p>【业务行为】null/空白 → 全天；"08:00-09:00" → 单时段；
     * "08:00-09:00,10:00-11:00" → 多时段（分隔符兼容中文逗号/分号）；
     * "22:00-06:00" → 跨零点单时段。任何解析失败（格式错、起止相等、多段重叠）
     * 都抛 {@link IllegalArgumentException}，由调用方转成任务失败收口。</p>
     */
    public static ExecutionWindow parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return ALL_DAY_INSTANCE;
        }
        List<ExecutionTimeRange> ranges = new ArrayList<>();
        for (String part : raw.split(SEGMENT_SEPARATOR)) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException("生效时段包含空段：" + raw);
            }
            String[] parts = trimmed.split(RANGE_SEPARATOR);
            if (parts.length != 2) {
                throw new IllegalArgumentException("生效时段格式非法，应为 HH:mm-HH:mm：" + trimmed);
            }
            LocalTime start;
            LocalTime end;
            try {
                start = LocalTime.parse(parts[0].trim());
                end = LocalTime.parse(parts[1].trim());
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException("生效时段时刻非法，应为 24 小时制 HH:mm：" + trimmed);
            }
            ranges.add(new ExecutionTimeRange(start, end));
        }
        return of(ranges);
    }

    /**
     * 判定当前时刻是否落在时间窗内。
     *
     * @param now 业务时区的当前时刻（调度器统一采样），禁止本类自行取当前时间
     */
    public boolean contains(ZonedDateTime now) {
        if (mode == WindowMode.ALL_DAY) {
            return true;
        }
        for (ExecutionTimeRange range : ranges) {
            if (range.contains(now)) {
                return true;
            }
        }
        return false;
    }

    public WindowMode getMode() {
        return mode;
    }

    /** 只读视图：时段列表不可变，防止调用方绕过校验改时段 */
    public List<ExecutionTimeRange> getRanges() {
        return ranges;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ExecutionWindow that)) {
            return false;
        }
        return mode == that.mode && ranges.equals(that.ranges);
    }

    @Override
    public int hashCode() {
        return Objects.hash(mode, ranges);
    }

    @Override
    public String toString() {
        if (mode == WindowMode.ALL_DAY) {
            return "全天";
        }
        return String.join(",", ranges.stream().map(ExecutionTimeRange::toString).toList());
    }
}
