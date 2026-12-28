package plus.fire.frame.modules.ai.model;

import java.util.Map;

/**
 * 算法调用所需的任务级现场：由任务执行链路组装后传入，算法模块不反向依赖任务实体。
 *
 * @param taskNo                   任务号
 * @param taskId                   任务主键
 * @param deviceId                 设备主键
 * @param deviceName               设备名称
 * @param deviceCode               设备编码
 * @param nodeName                 节点名称（参与调用号拼接）
 * @param tenantId                 租户编号
 * @param algoIds                  逗号分隔的算法配置 ID（与算法清单按位置对齐）
 * @param aiConnectTimeoutSeconds  算法建连超时（秒），来自任务快照
 * @param appKeys                  信封密钥表（算法名 → 密钥），只留在内存
 */
public record AiTaskContext(String taskNo,
                            Long taskId,
                            Long deviceId,
                            String deviceName,
                            String deviceCode,
                            String nodeName,
                            String tenantId,
                            String algoIds,
                            Integer aiConnectTimeoutSeconds,
                            Map<String, String> appKeys) {
}
