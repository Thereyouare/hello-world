package plus.fire.frame.modules.node.service;

/**
 * 节点身份契约：名称、编码、IP、端口。
 *
 * <p>节点名留空时回退本机 IP；控制密钥缺失只告警不阻断启动，是否放行由接口层过滤。</p>
 */
public interface NodeIdentityHolder {

    /** 身份自检：只提示、不拦截，并探测本机 IP 存入内存 */
    void validate();

    /** 控制密钥是否缺失 */
    boolean controlSecretMissing();

    /** 节点名：配置优先，留空回退本机 IP */
    String nodeName();

    /** 节点名是否留空 */
    boolean isNameBlank();

    /** 节点编码：配置优先，留空回退节点名 */
    String nodeCode();

    /** 本机 IP */
    String hostIp();

    /** 本机端口 */
    int hostPort();
}
