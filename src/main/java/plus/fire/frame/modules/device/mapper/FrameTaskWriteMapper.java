package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import plus.fire.frame.modules.capture.domain.entity.FrameTask;

import java.time.LocalDateTime;

/**
 * 抽帧任务结果回写。只允许改 10 个结果列，参数列一律不动。
 *
 * <p>SQL 统一放 {@code resources/mapper/FrameTaskWriteMapper.xml}。</p>
 */
@Mapper
public interface FrameTaskWriteMapper extends BaseMapper<FrameTask> {

    /**
     * 开始执行：status=2 + begin_time + node_id。
     *
     * @return 影响行数（0 表示任务行不存在）
     */
    int markRunning(@Param("taskNo") String taskNo,
                    @Param("nodeId") Long nodeId,
                    @Param("beginTime") LocalDateTime beginTime);

    /**
     * 结束：status 3/4 + 结束时间、耗时、失败原因（成功与失败共用同一条语句）；
     * 帧号随每帧记录落 b_frame_grab_record，任务行不再写 frame_no。
     *
     * @return 影响行数
     */
    int markFinished(@Param("taskNo") String taskNo,
                     @Param("status") int status,
                     @Param("endTime") LocalDateTime endTime,
                     @Param("apiBeginTime") LocalDateTime apiBeginTime,
                     @Param("apiEndTime") LocalDateTime apiEndTime,
                     @Param("costMs") Long costMs,
                     @Param("failReason") String failReason,
                     @Param("nodeId") Long nodeId,
                     @Param("grabTime") LocalDateTime grabTime);
}
