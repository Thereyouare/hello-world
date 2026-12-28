package plus.fire.frame.modules.node.lifecycle;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.stereotype.Component;
import plus.fire.frame.modules.node.service.ConsumerControl;
import plus.fire.frame.modules.node.domain.NodeRuntime;

/**
 * 节点下线处理：收到 SIGTERM 后停 poll（不再领任务）→ 等在途任务最多 60 秒 → 关闭生产者。
 * 3 以上的在途任务随进程结束，由控制面重扫任务补偿，不在宕机瞬间做半截写库。
 */
@Slf4j
@Component
public class NodeOfflineHandler implements ApplicationListener<ContextClosedEvent> {

    private final NodeRuntime nodeRuntime;
    private final ConsumerControl consumerControl;

    public NodeOfflineHandler(NodeRuntime nodeRuntime, ConsumerControl consumerControl) {
        this.nodeRuntime = nodeRuntime;
        this.consumerControl = consumerControl;
    }

    @Override
    public void onApplicationEvent(ContextClosedEvent event) {
        log.info("收到停机信号：停止领取新任务，等待在途任务结束（最多 60 秒）");
        nodeRuntime.setStopping(true);
        consumerControl.shutdown(true);
        log.info("已停止，剩余在途任务 {} 个", nodeRuntime.runningTasks());
    }
}
