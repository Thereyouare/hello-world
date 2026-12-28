# CLAUDE.md — 火情预警抽帧服务（数据采集面执行端）

> 本文件是 `AGENTS.md` 的 Claude Code 精简版：完整规则以 `AGENTS.md` 为准，这里只保留**每次会话必须记住**的部分和**技能激活流程**。
> 冲突时：用户指令 > `AGENTS.md` > 本文件。

---

## 一、对话语言

- 全部用**中文**回答、写注释、写文档、写提交说明。
- 代码标识符（类名/字段名/表名/配置键）用英文。

## 二、项目定位（一句话）

本仓库是火情预警平台的**数据采集面执行端**：Kafka 收任务信封 → 读 `b_frame_task` 取参数 → 拉流抽帧 → 落本地盘 → 调算法网关 → 写记录 → 回写 11 列 → 发 K2 信封。控制管理面在同级目录 `../火情预警平台`。

**三条边界（违反即返工）**：

1. 执行端不持有控制面地址：上行只走 Kafka，下行只走 `/control/**`（H1~H7）。
2. Kafka 只走信封（K1 ≤2KB、K2 只有三个 id），业务参数在库里、图片在本地盘。
3. 执行端直写库、控制面只读；只碰 11 张表（8 张写、3 张只读）、只回写 `b_frame_task` 的 11 个结果列。

## 三、文件编码与注释规范

1. 源文件 **UTF-8 无 BOM、LF**；批量改写后抽查首字节是否为 `EF BB BF`。
2. 出现 `java: 非法字符: '\ufeff'`：定位文件 → 去 BOM 重存 → 重新编译 → 复查同批文件。
3. 注释写**为什么**，不写“是什么”。中文注释必须可读，禁止乱码。
4. 类级 Javadoc 说明该类在链路中的位置与边界（例：`TaskStateService` 写明“执行端只回写 11 个结果列与 4 个消费列”）。

## 四、🔴 技能强制评估（每次用户输入都要走一遍）

**步骤 1 — 评估**：在回答开头列出匹配技能，格式 `技能名: 触发理由`；无匹配写“无匹配技能”。

**步骤 2 — 激活**：逐个调用 `Skill(技能名)`，读全文后再动手。

**步骤 3 — 实现**：按技能规则写代码，写完后按 §八 自检。

| 技能 | 触发场景 |
| --- | --- |
| `execution-task` | 改抽帧任务链路、TaskExecutor、幂等、复用任务、失败码 |
| `kafka-envelope` | 信封字段、消费位点、订阅清单、K2 回写、消息体积 |
| `db-write-boundary` | 任何写库改动、11 列回写、新增表字段、MyBatis-Plus 注解 |
| `control-api` | H1~H7 指令、X-Control-Secret、返回体、控制面联调 |
| `node-heartbeat` | 启动注册、心跳、节点编码同步、b_frame_node/b_node_metric |
| `self-protection` | H1 阈值、CPU/内存熔断、磁盘水位、优雅停机、配额 |
| `image-storage` | 落盘路径、路径越界、保留天数清理、H6 图片访问 |
| `algorithm-client` | 算法清单 algo_json、网关调用、超时重试、b_ai_call_log |
| `config-properties` | 新增/调整配置项、dev/prod 差异、FrameProperties |
| `test-development` | 写单测、跑 `mvn -o test`、补回归用例 |
| `bug-detective` | 报错、启动失败、日志异常、连不上库/Kafka |
| `code-patterns` | 新增 Service/Mapper/record、统一写法参考 |
| `deployment-guide` | 打包、启动脚本、服务器部署、环境变量 |
| `exp-sediment` | 排障完成、总结经验、写经验沉淀 |

禁止行为：跳过评估直接写代码；只评估不激活；凭记忆复述技能内容。

## 五、快速命令

```bash
mvn -o -q -DskipTests compile     # 编译（离线）
mvn -o test                       # 单测，基线 156 全绿
mvn -o clean package -DskipTests  # 打包 target/fire-frame-extract.jar（dev）
mvn -o clean package -DskipTests -Pprod   # 生产包
java -Dfile.encoding=UTF-8 -jar target/fire-frame-extract.jar --spring.profiles.active=dev
```

打包后改配置必须 `clean`（Maven 增量编译会留下已删类的 class）。

## 六、经验沉淀

会话开始若能访问 `.claude/docs/experience/`，先读最近一份 `*-exp-summary.md`；排障结束后把“现象 → 根因 → 处置 → 复现命令”写入新的一份，不要覆盖旧的。

命名：`.claude/docs/experience/{yyyyMMdd-HHmm}-{主题}-exp-summary.md`，四段固定结构（现象 / 根因 / 处置 / 复现与验证）。每条结论都要有日志行、命令输出或 `file:line` 支撑。

## 七、核心架构速记

- 包名 `plus.fire.frame.*`，按**业务模块**分层：`modules/{device,subscription,capture,ai,image,stream,node,web,message}` + `common/{constant,exception,contract,utils}` + `config/{properties,retry,mybatis}`，根包只留 `FrameExtractApplication`；**没有 DAO/BO/VO 四层**。抽帧服务是 `capture/service` 四个接口 + `capture/service/impl` 四个实现；`NodeRuntime` 与五个状态类在 `node/domain`。
- 流地址自管在 `modules/stream`：`StreamAddressService`（统一入口：本地缓存 → 取址锁 → 锁内复查 → 取址）→ `StreamAddressCache`（本地 + Redis 两级）/ `StreamAddressLock`（取址锁）/ `StreamAddressResolver`（视频云协议）/ `DeviceInfoReader`（只读 `b_device_info.member_key`）。开关 `frame.stream-cache.enabled` 关闭即回滚到读任务快照 `stream_url`。
- 依赖方向单向：`node` 不依赖 `message`（通过 `node/service/ConsumerControl` 接口倒置，由 `message/consumer/TaskConsumerGroup` 实现）。新增类先看 `AGENTS.md` §2 的依赖方向表。
- 全部**构造器注入**（`private final` + 显式构造器），Bean 用 `@Component`，日志用 `@Slf4j`。
- 配置分层：`spring.datasource.*` / `spring.kafka.*` / `mybatis-plus.*` / `frame.*`（`FrameProperties`）。
- 状态与失败码只在 `common/FrameConstants`：失败码 1 拉流超时 / 2 地址失效 / 3 设备离线 / 4 消息体积超限 / 5 反序列化失败 / 6 处理异常。
- 返回体统一 `R<T>`（`record`），控制面只认 `code = 0`。

## 八、绝对禁止的写法

| 禁止 | 应该 |
| --- | --- |
| 业务代码写死 IP/端口/口令/topic 名 | 走配置文件或 `FrameProperties` |
| `@Autowired` 字段注入、`@RequiredArgsConstructor` | `private final` + 构造器 |
| 内联全限定名 `new com.baomidou...`、`java.awt.image.BufferedImage` | 顶部 import |
| 魔法值 `status == 3`、`"X-Control-Secret"` | `FrameConstants` 常量 |
| `update b_frame_task set ...` 写参数列 / 写 `node_code`、`run_status`、`enable_status` | 只写 11 列，节点管理列只读 |
| 把图片 Base64 或业务数据塞进 Kafka 信封 | 图片走本地盘，消息只带 id |
| 抽帧失败自动重投 | 写 `fail_reason`，由控制面重新生成任务 |
| 手工拼 JSON 日志 | 用 Jackson 序列化 |
| 打日志输出密钥/口令/Base64/完整流地址 | 只打主机与路径片段 |
| `new Date()`、方法内反复 `DateTimeFormatter.ofPattern` | `LocalDateTime.now()` + 类常量 |
| 为 `b_frame_grab_record` 加 `@TableLogic`（该表没有 `is_deleted`） | 不加逻辑删除注解 |
| 改 `pom.xml` 的 javacv/ffmpeg 版本 | 保持不动，除非用户明确要求 |

## 九、开发前检查清单

1. 先 Read 相关现有类（`TaskServiceImpl` / `TaskStateServiceImpl` / `NodeRuntime` / `FrameProperties`），确认改点真实存在。
2. 涉及写库的先确认列名与表名，对照 `AGENTS.md` §5。
3. 涉及契约（信封字段、H1~H7 字段、失败码）的先确认控制面是否同步改。
4. 改完跑 `mvn -o -q -DskipTests compile` 与 `mvn -o test`。
5. 报结论时给出真实命令输出，不要凭“应该没问题”下判断。

## 十、开发文档索引

| 主题 | 位置 |
| --- | --- |
| 一次任务在代码里的完整路径、新增 Service 步骤、改 TaskService 的三件事 | `.claude/docs/后端开发指南.md` |
| 写库允许列与表清单、SQL 写法正反例 | `.claude/docs/数据库与写库边界规范.md` |
| K1/K2 信封、H1~H7、失败码、订阅闭环 | `.claude/docs/通信契约速查.md` |
| 待办清单模板 | `.claude/templates/待办清单模板.md` |
| 代码评审清单 | `.claude/agents/code-reviewer.md` |

## 十一、工具级硬拦截（`.claude/hooks/pre-tool-use.cjs`，2026-11-27 确认保留三项）

| 拦截 | 触发条件 | 处置 |
| --- | --- | --- |
| `> nul` 重定向 | Bash 命令里出现 `> nul` | 改重定向到具体日志文件 |
| DDL / 授权 | 调用 mysql/pymysql 等时出现 `alter/create/drop/truncate table`、`grant/revoke`、`drop database` | 表结构变更只在控制面仓库执行 |
| 写库越界 | SQL 写到 11 张表以外的表（只读 `b_algorithm_asset`、`b_node_guard_policy`、`b_device_info`），或 UPDATE 的 set 子句里出现参数列/节点管理列 | 改代码或改由控制面执行 |

被拦截时返回 `{"decision":"block"}` 并给出原因；常规 `mvn` 命令与只读查询不受影响。
