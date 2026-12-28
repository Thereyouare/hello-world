package plus.fire.frame.modules.device.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import plus.fire.frame.modules.capture.domain.entity.FrameGrabRecord;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 抽帧记录表访问。SQL 统一放 {@code resources/mapper/FrameGrabRecordMapper.xml}。
 */
@Mapper
public interface FrameGrabRecordMapper extends BaseMapper<FrameGrabRecord> {

    /**
     * 【方法职责】
     * 查询已到期图片的相对路径清单，供清理任务逐条删除磁盘文件。
     *
     * <p>【业务行为】
     * 筛选未删除、图片相对路径非空且已到期的记录：有效保留天数取本行 image_keep_days，
     * 为空时使用调用方传入的默认保留天数兜底；到期判定为 create_time + 有效保留天数 < now
     * （0/负数按本行值立即到期）；按 create_time 升序取前 limit 条。
     *
     * <p>【前置条件】
     * 调用方保证 limit 为正整数、defaultKeepDays 为正整数；本方法不校验入参。
     *
     * <p>【后置条件】
     * 只读查询，不修改任何数据；无到期记录时返回空列表，不为 null。
     *
     * <p>【异常语义】
     * 数据库访问异常（RuntimeException）直接向调用方抛出，由清理调度入口记录 ERROR 并等待下次调度。
     *
     * <p>【副作用】
     * 无（只读查询，不写库、不改文件、不发消息）。
     *
     * <p>【能力边界】
     * 只负责筛选到期路径；不负责删除文件、清理空目录、结束循环判断或默认保留天数常量的定义（均由调用方负责）。
     *
     * @param limit           单批最多返回多少条，必填正整数
     * @param defaultKeepDays 记录未声明保留天数时的默认保留天数，必填正整数；由调用方具名常量传入
     * @return 已到期图片的相对路径清单（按 create_time 升序，最多 limit 条）；无到期记录返回空列表
     */
    List<String> selectExpiredImageUrls(@Param("limit") int limit,
                                        @Param("defaultKeepDays") int defaultKeepDays);

    /**
     * 【方法职责】
     * 用单条 SQL 查出唯一一条可复用的历史抽帧记录；查不到返回 null。
     *
     * <p>【业务行为】
     * 筛选条件：设备编码一致、执行成功、所属任务行存在且未删除、图片仍在所属任务有效期内
     * （抓帧时间 + 所属任务 reuse_window_minutes >= now；窗口为 NULL/≤0 视为该任务产出的图不可复用；
     * 起算点为 grab_time；不限制 reuse_hit，复用帧也可作复用源）、所属任务算法集合与本任务算法集合无交集
     * （本任务 algoIds 为空时不加重叠条件），按 grab_time 倒序取第一条。
     * SQL 位于 resources/mapper/FrameGrabRecordMapper.xml。
     *
     * <p>【前置条件】
     * 调用方保证：deviceCode 非空白；now 非 null；algoIds 可为 null/空列表（语义为不加重叠条件），
     * 非空时元素为已去空白、去重的算法资产 ID。
     *
     * <p>【后置条件】
     * 只读查询，不修改任何数据；返回单条记录或 null。
     *
     * <p>【异常语义】
     * 数据库访问异常（RuntimeException）直接向调用方抛出，由调用方决定降级策略。
     *
     * <p>【副作用】
     * 无（只读查询，不写库、不读写文件、不发消息）。
     *
     * <p>【能力边界】
     * 只负责 SQL 过滤与选取最近一条；不负责读图与解码校验（调用方负责）、
     * 不负责任务状态回写与异常收口（调用链上层负责）。
     *
     * @param deviceCode 当前设备编码，必填非空白
     * @param now        当前时间基准，必填非 null（有效期判定基准）
     * @param algoIds    本任务算法资产 ID 清单，可空/空列表（不加重叠条件）；非空元素须为已去空白、去重的 ID
     * @return 命中的帧级记录（仅含 id/task_no/image_url/image_width/image_height/grab_time）；无命中返回 null
     */
    FrameGrabRecord selectReuseSource(@Param("deviceCode") String deviceCode,
                                      @Param("now") LocalDateTime now,
                                      @Param("algoIds") List<String> algoIds);

    /**
     * 【方法职责】
     * 主算法识别成功时回填 {@code b_frame_grab_record} 的 ai_* 汇总列。
     *
     * <p>【业务行为】
     * 按主键更新 algo_name、algo_version、ai_has_alarm、ai_alarm_type、ai_confidence、
     * ai_success=1、ai_recognize_time，其余列保持不变；只回填主算法（algo_json 第一条），
     * 避免多算法互相覆盖。</p>
     *
     * <p>【前置条件】
     * 调用方保证 id 对应已存在的抽帧记录；参数已按目标列宽截断。</p>
     *
     * <p>【后置条件】
     * 命中一行则更新上述列；未命中不报错、不抛异常。</p>
     *
     * <p>【异常语义】
     * 数据库访问异常（RuntimeException）直接向调用方抛出，由任务执行链路按写库失败处理。</p>
     *
     * <p>【副作用】
     * 仅更新 b_frame_grab_record 一行的 ai_* 汇总列，无消息、无文件变化。</p>
     *
     * <p>【能力边界】
     * 只做显式列更新，不碰抽帧记录的其他列，不负责截断与业务判定。</p>
     *
     * @param id              抽帧记录主键，必填
     * @param algoName        主算法名（已截断）
     * @param algoVersion     主算法版本（已截断）
     * @param aiHasAlarm      主算法是否告警（1/0）
     * @param aiAlarmType     主算法告警类型（已截断）
     * @param aiConfidence    主算法置信度
     * @param aiRecognizeTime 识别完成时间
     * @return 受影响行数
     */
    int updateAiSuccess(@Param("id") Long id,
                        @Param("algoName") String algoName,
                        @Param("algoVersion") String algoVersion,
                        @Param("aiHasAlarm") Integer aiHasAlarm,
                        @Param("aiAlarmType") String aiAlarmType,
                        @Param("aiConfidence") Double aiConfidence,
                        @Param("aiRecognizeTime") LocalDateTime aiRecognizeTime);

    /**
     * 【方法职责】
     * 主算法识别失败时回填 {@code b_frame_grab_record} 的 ai_* 失败列。
     *
     * <p>【业务行为】
     * 按主键更新 algo_name、algo_version、ai_success=0、ai_error_msg、ai_recognize_time，
     * 其余列保持不变；使图片列表页能看出"调用过但失败"而不是"没调过"。</p>
     *
     * <p>【前置条件】
     * 调用方保证 id 对应已存在的抽帧记录；参数已按目标列宽截断。</p>
     *
     * <p>【后置条件】
     * 命中一行则更新上述列；未命中不报错、不抛异常。</p>
     *
     * <p>【异常语义】
     * 数据库访问异常（RuntimeException）直接向调用方抛出，由任务执行链路按写库失败处理。</p>
     *
     * <p>【副作用】
     * 仅更新 b_frame_grab_record 一行的 ai_* 失败列，无消息、无文件变化。</p>
     *
     * <p>【能力边界】
     * 只做显式列更新，不碰抽帧记录的其他列，不负责截断与业务判定。</p>
     *
     * @param id              抽帧记录主键，必填
     * @param algoName        主算法名（已截断）
     * @param algoVersion     主算法版本（已截断）
     * @param aiErrorMsg      主算法错误文案（已截断）
     * @param aiRecognizeTime 识别完成时间
     * @return 受影响行数
     */
    int updateAiFailure(@Param("id") Long id,
                        @Param("algoName") String algoName,
                        @Param("algoVersion") String algoVersion,
                        @Param("aiErrorMsg") String aiErrorMsg,
                        @Param("aiRecognizeTime") LocalDateTime aiRecognizeTime);
}
