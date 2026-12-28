package plus.fire.frame.support;

import plus.fire.frame.config.properties.FrameProperties;

/**
 * 测试用的 frame.* 配置取值。
 *
 * <p>FrameProperties 本身不设任何默认值（缺配置即启动失败），所以单元测试也必须
 * 显式给出被测代码会读到的键，取值对齐 application-prod.yml。</p>
 */
public final class TestFrameProperties {

    private TestFrameProperties() {
    }

    public static FrameProperties create() {
        FrameProperties properties = new FrameProperties();
        properties.getNode().setMaxConcurrency(48);
        properties.getNode().setName("frame-node-01");
        properties.getNode().setCode("frame-node-01");
        properties.getNode().setHostPort(8090);

        // 图片目录/保留天数/质量/磁盘水位都不在配置文件里：目录固定 jar 旁、其余按任务行

        // 过载阈值只取 b_node_guard_policy，配置文件不再有 frame.self-protection.*

        properties.getDb().setWriteRetryCount(3);
        properties.getDb().setWriteRetryBackoffMs(200L);

        // 算法地址/超时/重试取 b_ai_config（不可用回退任务快照），不再有 frame.ai.*
        return properties;
    }
}
