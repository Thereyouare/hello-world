package plus.fire.frame.config.mybatis;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.context.annotation.Configuration;

/**
 * Mapper 扫描入口。
 *
 * <p>为什么单独成类：Mapper 扫描包随模块迁移一起变，启动类只负责启动；
 * 扫描包仍可由 {@code mybatis-plus.package} 覆盖，缺省即 modules.device.mapper。</p>
 */
@Configuration
@MapperScan("${mybatis-plus.package:plus.fire.frame.modules.device.mapper}")
public class MybatisConfig {
}
