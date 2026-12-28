package plus.fire.frame.modules.node.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.ControlCommand;
import plus.fire.frame.modules.node.domain.NodeRuntime;
import plus.fire.frame.modules.node.service.OverloadCommandService;
import plus.fire.frame.modules.node.service.SelfProtection;

/**
 * 过载指令的执行者：把一条下发报文变成「档位 + 配额 + 自保阈值」三处生效。
 *
 * <p>三件事必须在一个方法里做完，因为它们是同一个业务动作——「这个节点现在该减多少负」。
 * 拆开执行会出现「已经停止订阅、配额还没降」的中间态，在途任务按旧配额继续放行。</p>
 *
 * <p>过载标记与订阅线程组之间是回调关系：档位 2/3 会触发停止订阅，档位 0 会触发重新订阅。
 * 这个回调由 {@link SubscriptionManager} 与消费线程组自己接好，本类只负责把状态改到位。</p>
 */
@Slf4j
@Component
public class OverloadCommandServiceImpl implements OverloadCommandService {

    private final NodeRuntime nodeRuntime;
    private final SelfProtection selfProtection;

    public OverloadCommandServiceImpl(NodeRuntime nodeRuntime, SelfProtection selfProtection) {
        this.nodeRuntime = nodeRuntime;
        this.selfProtection = selfProtection;
    }

    /**
     * 应用一条过载指令。
     *
     * @param command 下发报文，字段可空，null 表示这次不改这一项
     * @return 当前生效的档位、配额与在途任务数
     */
    public Snapshot apply(ControlCommand.Overload command) {
        int action = parseAction(command);
        String reason = command.getReason() == null ? "控制面下发" : command.getReason();
        nodeRuntime.setFuse(action, reason);
        if (action >= 2) {
            // 档位 2/3 要停止订阅：在途任务跑完即收手，恢复后按节点表的清单重新订阅
            nodeRuntime.setOverloadFused(true, "熔断档位=" + action + "（" + reason + "）");
        } else if (action == 0) {
            nodeRuntime.setOverloadFused(false, "解除熔断（" + reason + "）");
        }
        if (command.getMaxConcurrency() != null && command.getMaxConcurrency() > 0) {
            nodeRuntime.setQuota(command.getMaxConcurrency());
        }
        selfProtection.applyThresholds(
                zeroIfNull(command.getCpuWarn()),
                zeroIfNull(command.getCpuFuse()),
                zeroIfNull(command.getCpuRecover()),
                zeroIfNull(command.getMemWarn()),
                zeroIfNull(command.getMemFuse()),
                zeroIfNull(command.getMemRecover()),
                command.getContinuousCount());
        Snapshot snapshot = snapshot();
        log.info("过载指令已应用 fuseAction={} quota={} runningTasks={} reason={}",
                snapshot.fuseAction(), snapshot.quota(), snapshot.runningTasks(), reason);
        return snapshot;
    }

    /** 当前运行态快照：调用方据此立即回显，不必再发一次存活探测 */
    public Snapshot snapshot() {
        return new Snapshot(nodeRuntime.fuseAction(), nodeRuntime.quota(), nodeRuntime.runningTasks());
    }

    /**
     * 解析熔断档位，兼容两种报文：新报文给字符串档位（"0"~"3"），老报文只给 {@code fused} 布尔
     * （true 视为 1、false 视为 0）。
     *
     * <p>脏值一律按「没带档位」处理并回落 {@code fused}：这是安全相关接口，
     * 让 {"fuseAction":"stop"} 这种报文打成 500 会让两侧都失去熔断能力。</p>
     */
    private int parseAction(ControlCommand.Overload command) {
        Integer action = FrameConstants.toIntOrNull(command.getFuseAction(), "fuseAction");
        if (action != null) {
            if (action >= 0 && action <= 3) {
                return action;
            }
            log.warn("熔断档位越界，按未下发处理：fuseAction={}（合法范围 0~3）", action);
        } else if (command.getFuseAction() != null && !command.getFuseAction().isBlank()) {
            log.warn("熔断档位不是整数，按未下发处理：fuseAction={}", command.getFuseAction());
        }
        return Boolean.TRUE.equals(command.getFused()) ? 1 : 0;
    }

    private static int zeroIfNull(Integer value) {
        return value == null ? 0 : value;
    }
}
