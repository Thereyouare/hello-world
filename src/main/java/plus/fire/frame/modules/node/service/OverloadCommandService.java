package plus.fire.frame.modules.node.service;

import plus.fire.frame.common.contract.ControlCommand;

/**
 * 过载指令执行契约：把 H1 下发报文转成档位、配额与自保阈值三处生效。
 */
public interface OverloadCommandService {

    /**
     * 应用一条过载指令。
     *
     * @param command 下发报文，字段可空，null 表示这次不改这一项
     * @return 当前生效的档位、配额与在途任务数
     */
    Snapshot apply(ControlCommand.Overload command);

    /** 当前运行态快照 */
    Snapshot snapshot();

    /** 过载指令生效后的运行态 */
    record Snapshot(int fuseAction, int quota, int runningTasks) {
    }
}
