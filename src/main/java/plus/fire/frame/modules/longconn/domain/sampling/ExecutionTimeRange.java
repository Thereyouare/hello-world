package plus.fire.frame.modules.longconn.domain.sampling;

import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.Objects;

/**
 * 单个生效时间段：按业务时区的本地时刻判定，左闭右开 [start, end)，支持跨零点段（start &gt; end）。
 *
 * <p>【能力边界】本类只做纯时刻判定，不感知任务、设备与调度线程；解析入口统一在
 * {@link ExecutionWindow#parse(String)}，业务代码不直接构造本类。</p>
 */
public class ExecutionTimeRange {

    private final LocalTime startTime;
    private final LocalTime endTime;

    public ExecutionTimeRange(LocalTime startTime, LocalTime endTime) {
        if (startTime == null || endTime == null) {
            throw new IllegalArgumentException("生效时段的起止时间不能为空");
        }
        // 起止相等无法区分"全天"与"零长度时段"，直接拒绝，避免上游配置歧义
        if (startTime.equals(endTime)) {
            throw new IllegalArgumentException("生效时段的开始时间不能等于结束时间：" + startTime);
        }
        this.startTime = startTime;
        this.endTime = endTime;
    }

    public LocalTime getStartTime() {
        return startTime;
    }

    public LocalTime getEndTime() {
        return endTime;
    }

    /**
     * 判定当前时刻是否落在本时段内。
     *
     * <p>【业务行为】start &lt; end 为普通区间，按左闭右开判定（结束时刻本身不属于本时段，
     * 保证首尾相接的相邻时段不重复命中）；start &gt; end 视为跨零点段，等价于
     * [start, 24:00) 与 [0:00, end) 两段拼接。</p>
     *
     * @param now 业务时区的当前时刻，由调用方统一采样，禁止本类自行取当前时间
     */
    public boolean contains(ZonedDateTime now) {
        LocalTime time = now.toLocalTime();
        if (startTime.isBefore(endTime)) {
            return !time.isBefore(startTime) && time.isBefore(endTime);
        }
        // 跨零点：夜里 start 之后或凌晨 end 之前都算命中
        return !time.isBefore(startTime) || time.isBefore(endTime);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ExecutionTimeRange that)) {
            return false;
        }
        return startTime.equals(that.startTime) && endTime.equals(that.endTime);
    }

    @Override
    public int hashCode() {
        return Objects.hash(startTime, endTime);
    }

    @Override
    public String toString() {
        // 展示串与配置写法保持一致，便于日志中直接回指任务参数
        return startTime + "-" + endTime;
    }
}
