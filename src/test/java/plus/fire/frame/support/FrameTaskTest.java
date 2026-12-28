package plus.fire.frame.support;

import plus.fire.frame.modules.capture.domain.entity.FrameTask;

/**
 * 测试用的 b_frame_task 行构造器。
 *
 * <p>原先放在 {@code plus.fire.frame.domain.entity} 包下的同名类在包重组时丢了（测试源码树里已无该文件），
 * 这里按三份 TaskServiceImpl 用例实际用到的形态补回：它们只关心「能不能抽帧」这一个维度，
 * 其余列留空即可，被测代码对 null 一律按失败处理。</p>
 */
public final class FrameTaskTest {

    private final FrameTask task = new FrameTask();

    public FrameTaskTest() {
        task.setId(100L);
        task.setTaskNo("T-001");
        task.setDeviceId(1L);
        task.setDeviceCode("34020000001320000001");
        task.setTaskType(1);
        task.setStatus(2);
        task.setGrabCount(1);
        // 算法清单为空 = 只抽帧不识别，用例不依赖算法网关
        task.setAlgoIds("");
        task.setAlgoJson("[]");
        task.setImageKeepDays(7);
    }

    /** 执行中的任务，流地址、超时、重试都齐全，可正常抽帧 */
    public FrameTask running() {
        grabReady(0);
        return task;
    }

    /** 可抽帧，且给 retryCount 次重试（流地址由取址服务桩提供，快照不再带地址） */
    public FrameTask grabReady(int retryCount) {
        task.setStreamType("rtsp");
        task.setConnectTimeoutSeconds(2);
        task.setReadTimeoutSeconds(2);
        task.setRetryCount(retryCount);
        task.setRetryBackoffSeconds(0);
        return task;
    }

    /** 有流地址但缺超时快照：应判失败码 2（任务快照不完整） */
    public FrameTask runningWithoutTimeout() {
        grabReady(0);
        task.setConnectTimeoutSeconds(null);
        task.setReadTimeoutSeconds(null);
        return task;
    }

    /** 已结束的任务：幂等应跳过 */
    public FrameTask done() {
        grabReady(0);
        task.setStatus(3);
        return task;
    }
}
