package plus.fire.frame.modules.longconn.domain.sampling;

/**
 * 执行窗口模式：描述一条采样规则允许抽帧的时间形态。
 *
 * <p>全天模式不限制时刻，任意时间都可触发抽帧；单时间段与多时间段模式只在配置的
 * 时间段内允许触发，多时间段用于同一天内的多个分散时段（例如上午一段、夜间一段）。</p>
 */
public enum WindowMode {

    /** 全天任意时刻都允许抽帧，执行窗口不配置时间段 */
    ALL_DAY("全天"),

    /** 只允许在单个时间段内抽帧 */
    SINGLE_RANGE("单时间段"),

    /** 只允许在多个互不重叠的时间段内抽帧 */
    MULTIPLE_RANGES("多时间段");

    private final String label;

    WindowMode(String label) {
        this.label = label;
    }

    /**
     * 【方法职责】
     * 读取模式的中文展示名。
     *
     * <p>【业务行为】
     * 直接返回枚举构造时保存的中文标签。
     *
     * <p>【前置条件】
     * 无额外调用前置条件。
     *
     * <p>【后置条件】
     * 不修改任何状态。
     *
     * <p>【异常语义】
     * 不抛出异常。
     *
     * <p>【副作用】
     * 数据持久化：无；状态变化：无；外部交互：无；消息与任务：无；文件及资源：无。
     *
     * <p>【能力边界】
     * 仅提供只读访问，标签只用于日志与排障展示，不参与判断逻辑。
     *
     * @return 模式中文名，永不为 null
     */
    public String getLabel() {
        return label;
    }
}
