package plus.fire.frame.modules.longconn.domain.stream;

/**
 * 一条视频流的连接参数：完整地址与超时配置。
 *
 * <p>地址在采集端构建，可能包含访问凭证，不得写入日志；如需记录只应输出主机与路径片段。
 * 本记录只承载连接参数，不负责地址获取、协议解析或建连。</p>
 *
 * <p>record 的规范构造器与各分量访问器由编译器按分量自动生成，不校验参数非空或取值范围。</p>
 *
 * @param url 完整流地址（含凭证，禁止外泄到日志），必填但本类型不校验非空
 * @param streamType 流类型标识（如 rtsp、rtmp、http-flv），可为空；为空时读取方按通用超时选项处理
 * @param connectTimeoutSeconds 连接超时（秒），小于 1 时读取方按 1 秒处理
 * @param readTimeoutSeconds 读取超时（秒），小于 1 时读取方按 1 秒处理
 */
public record StreamInfo(String url, String streamType, int connectTimeoutSeconds, int readTimeoutSeconds) {
}
