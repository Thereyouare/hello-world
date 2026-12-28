package plus.fire.frame.modules.node.service;

import plus.fire.frame.modules.node.domain.entity.FrameNode;

/**
 * 节点心跳契约：向控制面证明节点存活并上报资源快照。
 *
 * <p>心跳周期由 {@code HeartbeatScheduler} 控制，本服务只负责「跑一次心跳该做什么」：
 * 建档、采样、过载判定、上报历史与快照。</p>
 */
public interface HeartbeatService {

    /** 本节点在 {@code b_frame_node} 的主键；尚未建档时为 null */
    Long nodeId();

    /** 本节点编码；未建档或未下发时回落为配置值 */
    String nodeCode();

    /**
     * 执行一次完整心跳。
     *
     * @return false 表示本节点尚未建档（启动时数据库不可用），调用方据此打自检日志
     */
    boolean beat();

    /**
     * 启动时登记本节点身份，全生命周期只执行一次。
     *
     * @return 已登记的节点；写库失败返回 null
     */
    FrameNode register();

    /** 取当前节点在 {@code b_frame_node} 的完整行；库里没有或库不可用时返回 null */
    FrameNode currentNode();

    /** H3 下发后回填节点编码 */
    void refreshNodeCode(String code);
}
