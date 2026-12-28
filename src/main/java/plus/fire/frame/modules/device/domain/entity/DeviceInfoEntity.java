package plus.fire.frame.modules.device.domain.entity;

import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableLogic;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

/**
 * 设备信息精简单体——<b>只映射取址要用的三列</b>（{@code b_device_info}）。
 *
 * <p>为什么要单独建一个瘦实体，而不是复用控制面那个 {@code DeviceInfo}：
 * 执行端只需要 {@code id/device_id/member_key} 三列，把控制面那张三十多列的对象搬过来，
 * 等于把"控制面改表结构执行端就编译不过"的风险也搬过来了（MIN-03 冗余抽象）。
 * 这里列少、只读、永不下发，改表结构时改一个类就够。</p>
 *
 * <p>本实体对应 {@code AGENTS.md} §5 的<b>只读表</b>：只有 select，没有 update。</p>
 */
@Data
@TableName("b_device_info")
public class DeviceInfoEntity {

    /** 设备主键，与 {@code b_frame_task.device_id} 同一取值 */
    @TableId("id")
    private Long id;

    /** 设备接入编码，与 {@code b_frame_task.device_code} 同一取值 */
    private String deviceId;

    /** 视频云设备标识，取址时作为 {@code memberkey} 回传 */
    private String memberKey;

    /** 逻辑删除列：本表有该列，所以这里可以放心用 {@code @TableLogic} */
    @TableLogic("is_deleted")
    private Integer isDeleted;
}
