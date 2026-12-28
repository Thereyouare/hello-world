package plus.fire.frame.modules.node.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import plus.fire.frame.config.properties.FrameProperties;
import plus.fire.frame.modules.node.service.NodeIdentityHolder;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.Enumeration;

/**
 * 节点身份：名称、编码、IP、端口。
 *
 * <p>节点名（frame.node.name）留空时用本机 IP 兜底：一台机器一个 IP，多机部署天然唯一，
 * 不必每台机器都手工配一个名字；要自定义就叫 FRAME_NODE_NAME 覆盖。</p>
 *
 * <p>控制密钥缺失不阻断启动：它是控制面调用 /control/* 的准入凭证，
 * 契约规定「留空 = 拒绝一切下发」，所以这里只告警，由 ControlSecretFilter 在接口层 401 拦住。</p>
 */
@Slf4j
@Component
public class NodeIdentityHolderImpl implements NodeIdentityHolder {

    private final FrameProperties properties;

    private volatile String hostIp;

    public NodeIdentityHolderImpl(FrameProperties properties) {
        this.properties = properties;
    }

    /**
     * 身份自检：只提示、不拦截——节点名留空回退本机 IP、控制密钥缺失只影响 H1~H6 下发
     * （任务消费与抽帧不受影响），两者都不足以拒绝启动；顺带探测本机 IP 存入内存。
     */
    public void validate() {
        if (isNameBlank()) {
            log.info("frame.node.name 留空：节点名使用本机 IP（{}），要自定义请配 FRAME_NODE_NAME", hostIp());
        }
        if (controlSecretMissing()) {
            log.warn("未配置 frame.control.secret：控制面 H1~H6 指令将被拒绝（401），任务消费与抽帧不受影响");
        }
        detectHostIp();
    }

    /** 控制密钥是否缺失，供过滤器与状态接口使用 */
    public boolean controlSecretMissing() {
        FrameProperties.Control control = properties.getControl();
        return control.getSecret() == null || control.getSecret().isBlank();
    }

    public String nodeName() {
        String configured = properties.getNode().getName();
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        // 留空 = 用本机 IP：b_frame_node.node_name 是节点的唯一标识，
        // IP 天然一机一名，避免多机部署时全叫 frame-node-01 互相顶掉注册记录
        return hostIp();
    }

    /** 节点名是否留空（留空则用本机 IP 兜底） */
    public boolean isNameBlank() {
        String configured = properties.getNode().getName();
        return configured == null || configured.isBlank();
    }

    public String nodeCode() {
        String code = properties.getNode().getCode();
        // 缺省回落到节点名称：b_frame_node.node_code 是 NOT NULL 且无默认值，
        // 返回空串或占位符会导致首心跳注册直接失败，节点永远拿不到任务
        return code == null || code.isBlank() ? nodeName() : code;
    }

    public String hostIp() {
        if (hostIp == null) {
            detectHostIp();
        }
        return hostIp;
    }

    public int hostPort() {
        return properties.getNode().getHostPort();
    }

    private synchronized void detectHostIp() {
        String configured = properties.getNode().getHostIp();
        if (configured == null || configured.isBlank()) {
            configured = System.getenv("FRAME_NODE_HOST_IP");
        }
        if (configured == null || configured.isBlank()) {
            configured = System.getProperty("frame.node.host-ip");
        }
        if (configured != null && !configured.isBlank()) {
            this.hostIp = configured.trim();
            return;
        }
        String detected = "127.0.0.1";
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            while (interfaces != null && interfaces.hasMoreElements()) {
                NetworkInterface nic = interfaces.nextElement();
                if (!nic.isUp() || nic.isLoopback() || nic.isVirtual()) {
                    continue;
                }
                Enumeration<InetAddress> addresses = nic.getInetAddresses();
                while (addresses.hasMoreElements()) {
                    InetAddress address = addresses.nextElement();
                    if (address instanceof Inet4Address && !address.isLoopbackAddress()) {
                        detected = address.getHostAddress();
                        break;
                    }
                }
                if (!"127.0.0.1".equals(detected)) {
                    break;
                }
            }
        } catch (SocketException e) {
            log.warn("枚举网卡失败（{}），节点 IP 回落到 127.0.0.1；请显式配置 frame.node.host-ip", e.getMessage());
        }
        this.hostIp = detected;
    }
}
