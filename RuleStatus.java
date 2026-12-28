package plus.fire.frame.modules.longconn.domain.sampling;

/**
 * 单条采样规则的状态，表示该规则是否参与到期调度以及是否仍属于采样计划。
 *
 * <p>本工程的任务链路只产生 ACTIVE、DISABLED、REMOVED 三种状态，
 * 不提供暂停与恢复能力；PAUSED 仅保留用于与控制面契约口径对齐，不会由本工程写入。</p>
 */
public enum RuleStatus {
    /** 生效，可以参与到期调度 */
    ACTIVE,
    /** 暂停，本工程任务链路不产生该状态，仅用于契约对齐 */
    PAUSED,
    /** 被禁用或被替换停用，不再派发但仍可被读取 */
    DISABLED,
    /** 已移除，不再属于采样计划 */
    REMOVED
}
