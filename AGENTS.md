# AGENTS.md — 火情预警抽帧服务（数据采集面执行端）

本文件是**强制规范**，任何 AI 编码代理（Codex / Claude Code / Cursor / Copilot 等）在本仓库写代码前必须先读本文件，写完按最后一节自检。

---

## 0. 对话与文档语言

- 与本项目的所有交流、注释、提交说明、文档一律用**中文**。
- 变量名、类名、表名、字段名、配置键用英文，不翻译。
- 注释要写“**为什么这样做**”，不写“这行在做什么”。反例：`// 设置状态`；正例：`// 先置执行中再抽帧，避免两个节点同时抢同一条任务`。

## 1. 这个项目是什么

火情预警平台由两个工程组成，本仓库是其中的**数据采集面执行端**：

| 工程 | 目录 | 职责 |
| --- | --- | --- |
| 控制管理面 | `../火情预警平台`（plus.ruoyi 单体 + Vue3 前端） | 设备与策略、调度、告警、工单、通知、页面、算法网关模块 |
| **数据采集面（本仓库）** | `./`（Spring Boot 3.5 / JDK 21） | 收任务、拉流抽帧、落盘、调算法、写记录、回写状态、心跳 |

三条不可越过的边界：

1. **执行端不持有控制面地址**。执行端 → 控制面只有 Kafka（上行 `frame-task-report`），控制面 → 执行端只有 HTTP（`/control/**`，H1~H7）。执行端不向控制面发起任何 HTTP 请求。
2. **Kafka 里只走信封**。下行 K1 只有 `msgId/taskId/taskNo/deviceCode/taskType + secrets`，上行 K2 只有 `msgId/taskId/taskNo`，单条 ≤2KB。业务参数在库里，图片在本地盘，**任何业务数据都不进消息**。
3. **执行端直写库、控制面只读**。执行端只碰 12 张表（8 张写、4 张只读，见 §5），只回写 `b_frame_task` 的 11 个结果列，参数列一律不写。

## 2. 目录职责（写新代码前先对号入座）

```
src/main/java/plus/fire/frame
├── FrameExtractApplication.java   启动类（@EnableScheduling；Mapper 扫描在 config/mybatis/MybatisConfig）
├── common/    纯工具与契约：constant/FrameConstants（失败码/状态/返回码）、exception/FrameException、
│             contract/R + TaskEnvelope/TaskReportEnvelope/ControlCommand、utils/FramePaths（路径规则）
├── config/    配置与基础设施：properties/FrameProperties（prefix = frame）、retry/DbRetry（写库重试）、
│             mybatis/MybatisConfig（@MapperScan）
├── modules/device/   设备与持久化：domain/entity（9 张表实体 + TopicSubscription）、mapper（12 个 Mapper）
├── modules/subscription/  订阅清单：SubscriptionConfig（静态 @Bean，先于 NodeRuntime）、SubscriptionManager（H2/H3 语义）、
│             SubscriptionStore（topics.json 落盘）、SubscriptionPaths（清单路径单点）
├── modules/capture/  抽帧能力域：service（TaskService / TaskStateService / CallLogService / TaskDispatchService / TaskOutcome）
│             + impl/（四个实现类）、impl/FrameGrabber（JavaCV 拉流取帧）
├── modules/ai/   算法：service（AiClient / AlgoCallPlanner / AiInvokeService / AiCallLogService）
│             + service/impl（AiClientImpl / AlgoCallPlannerImpl / AiInvokeServiceImpl / HttpTransport）、
│             client/TemplateProtocol、parser/ResultDecoder、entity/AiConfig + Request、domain/entity/AiCallLog、
│             model/AiResult + AlgorithmSpec + AlgoCallPlan + AiTaskContext + AiFrameContext
├── modules/image/  图片：storage/IImageStore + LocalImageStore、cleanup/ImageCleanupService、config/ImageConfigService（H4）
├── modules/stream/  流地址：domain/StreamAddress + DeviceInfo、client/StreamAddressResolver + DeviceInfoReader、
│             service/StreamAddressCache（本地 + Redis 两级）+ StreamAddressLock（取址锁）+ StreamAddressService（统一入口）
├── modules/node/  节点：domain/NodeRuntime + NodeState/OverloadGuard/ConcurrencyQuota/DiskGuard/MetricSettings + NodeStatus、
│             service/HeartbeatService + SelfProtection + ResourceProbe + NodeStatusService + OverloadCommandService（H1）
│             + NodeIdentityHolder + ConsumerControl（接口倒置）、lifecycle/HeartbeatScheduler（时钟）+
│             NodeStateSynchronizer（库→内存，含指标三列）+ NodeOfflineHandler（下线）
├── modules/message/  传输：consumer/KafkaSubscriber + TaskConsumerGroup（消费线程池与位点提交）+ OffsetReporter、
│             producer/TaskReportPublisher（发 K2）
└── modules/web/  接入：controller/ControlController（H1~H7）、filter/ControlSecretFilter（X-Control-Secret）
```

**包依赖方向（改动前先看，不要制造反向依赖）**：

```
modules.web          ──▶ modules.node / modules.image / modules.subscription / common / config
modules.message      ──▶ modules.capture / modules.node / modules.subscription / modules.device.mapper
modules.capture      ──▶ modules.node / modules.image / modules.device.mapper / modules.ai / common
modules.node         ──▶ modules.image / modules.subscription / modules.device.mapper
                     （node 不依赖 message：靠 ConsumerControl 接口倒置）
modules.image        ──▶ modules.node.service（仅 H4 回显 nodeCode）/ modules.device.mapper / common / config
modules.subscription ──▶ modules.device / common / config
modules.ai           ──▶ modules.device.mapper / common
modules.stream       ──▶ modules.device.mapper / modules.node.service / common / config
```

- 谁需要下游能力，接口就定义在谁那边（例如 `modules/node/service/ConsumerControl` 由 `modules/message/consumer/TaskConsumerGroup` 实现），**禁止为了让调用方少写一个接口反过来依赖具体实现**。

**本仓库没有 DAO 层、没有 BO/VO、没有“Controller → Service → DAO”四层**。控制面那套若依分层的规范在这里不适用：

- Controller 只允许出现在 `modules/web/controller/`，只放 H1~H7 七个控制面接口，不写业务逻辑，不接前端调用。
- Service → `Mapper` 使用 MyBatis-Plus，**不额外包 DAO**；SQL 统一放 `resources/mapper/{MapperName}.xml`（与接口同名），接口只声明方法，**不在注解里写 SQL 文本**（2026-12-18 裁定，取代旧口径"复杂写库 SQL 写在 @Update/@Insert 文本块里"）。
- 查询返回直接给实体或 `record`，不做 DTO 包装；对外返回统一用 `R<T>`（`record R(int code, String msg, T data)`）。

## 3. 写代码的硬性要求

### 3.1 依赖注入与并发

- 一律**构造器注入**：字段 `private final`，构造器显式赋值。**禁止 `@Autowired` 字段注入**，**禁止 `@RequiredArgsConstructor`**（参数一多，AI 容易漏字段导致 NPE）。
- Bean 注解用 `@Component`（本工程不用 `@Service`/`@Repository`）。
- 日志用 Lombok `@Slf4j`，禁止手写 `LoggerFactory`。
- 共享状态放 `modules/node/domain/NodeRuntime` 及其分维度状态类（`AtomicInteger`/`volatile`/`ConcurrentHashMap`），**不要在 Service 里开 public static 可变字段**。
  - `NodeRuntime` 只做聚合与转发；实际字段落在 `NodeState`（停机/订阅/心跳快照）、`OverloadGuard`（熔断与过载）、`ConcurrencyQuota`（并发配额）、`DiskGuard`（磁盘水位）、`MetricSettings`（心跳与采集共用间隔及项，真源 `b_frame_node.metric_interval`，NULL 时心跳业务暂停、补值后随库同步自动恢复，不设默认值兜底）。这五个类是本工程唯一允许持有可变状态的地方，其余 Service 一律无状态。
  - 需要新状态字段时先判断归哪个维度，加到对应的状态类里，不要往 `NodeRuntime` 上直接堆。

### 3.2 禁止内联全限定名

```java
// ❌ 禁止：内联全限定名，读起来像长蛇，且和 import 混用后审计困难
new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<FrameTask>()
java.awt.image.BufferedImage image = javax.imageio.ImageIO.read(new java.io.ByteArrayInputStream(bytes));
} catch (org.apache.kafka.common.errors.WakeupException e) {

// ✅ 正确：顶部 import，下面用短名
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
...
new QueryWrapper<FrameTask>().eq("task_no", taskNo)
```

（唯一保留的内联全限定名在 `modules/node/service/ResourceProbe`：`com.sun.management` 与 `java.lang.management` 下的 `OperatingSystemMXBean` 同简称，import 化会冲突。其余文件看到内联写法随手清掉。）

### 3.3 常量与魔法值

- 失败码、任务状态、消息状态、调用类型、返回码、请求头名、信封长度上限，**只能来自 `common/FrameConstants`**。代码里出现 `status == 3`、`"1".equals(...)`、`"X-Control-Secret"` 这种字面量一律改成常量。
- 新增常量必须写中文 Javadoc，说明取值来源（例如“与 `b_frame_task.status` 字典一致，改这里要同步改控制面”）。
- 失败原因文案统一用 `FrameConstants.failReason(code, detail)` 拼“码 + 中文 + 详情”，长度 ≤500；解析用 `parseFailCode`。

### 3.4 配置

配置分层（与控制面一致，**不要把连接参数写回 `frame.*`**）：

| 配置前缀 | 承载内容 | 位置 |
| --- | --- | --- |
| `spring.datasource.*` | 数据库连接串、账号、Hikari 连接池 | `application-dev.yml` / `application-prod.yml` |
| `spring.kafka.bootstrap-servers` | Kafka 集群地址 | 同上，默认 `${KAFKA_BOOTSTRAP_SERVERS:192.168.100.53:9092}` |
| `mybatis-plus.*` | Mapper 扫描包、id 生成、驼峰映射、逻辑删除 | `application.yml` |
| `frame.*` | 节点身份、控制密钥、图片目录、抽帧兜底、算法网关、回写重试、清理 | `application.yml`（`FrameProperties`） |

- 新参数放进 `FrameProperties` 的对应子节并写中文注释；**单个参数需要读时，优先 `@Value("${...:默认值}")` + 构造器参数**，不要在业务代码里 `@Value` 字段注入。
- 禁止把 IP、端口、密钥、库名写死在 Java 代码里。
- **连接参数（数据库、Kafka 等）直接写在配置文件里**（`application-dev.yml` / `application-prod.yml`），按部署形态由部署脚本上门生成，**不强制走环境变量**、不加"缺失即拒绝启动"的闸门。2026-12-04 用户裁定，取代旧口径"生产口令一律 `${DB_PASSWORD:}` 留空"。
- 密钥、口令**一律不进日志**（这条不变，见 §9）。

### 3.5 时间与时区

- 统一 `LocalDateTime.now()`（JVM 时区由启动参数保证东八区），**禁止 `new Date()`**、禁止 `System.currentTimeMillis()` 直接落库。
- 时间格式化用类顶部 `DateTimeFormatter` 常量（如 `DAY`、`DAY_COMPACT`），不要在方法里反复 `ofPattern`。

## 4. Kafka 与消息语义（改这里等于改契约）

- 消费者：`enable.auto.commit=false`，**一页 poll 出来的任务全部执行完并写库提交后，才一起提交位点**。不允许单条异步提交。
- 消费组、订阅清单只认控制面 H3 下发；清单默认落盘在 `{frame.control.topic-dir}/topics.json`（未配置时为 jar 同级的 `node/topics.json`）；**不要用配置文件里的固定 topic 自行订阅**。
- 信封解析必须用 `KafkaSubscriber.parseEnvelope`（容错 ObjectMapper，忽略未知字段）；**控制面加字段不得让执行端解析失败**。
- 超过 `MAX_ENVELOPE_LENGTH`（2048 字节）或反序列化失败的消息：记日志、跳过、计入 `failedTotal`，**不要抛异常打断消费线程**。
- 上行的 K2 必须在**写库成功之后**发；发送失败只记日志，不回滚已写的库。
- 抽帧失败不重投是**业务策略**（失败码写回 `fail_reason`，由控制面决定是否重新生成任务），不要在执行端自建重试队列或死信补投。

## 5. 写库边界（最容易出事故的地方）

执行端只允许碰这 12 张表（只读：`b_ai_config`、`b_node_guard_policy`、`b_device_info`；`b_algorithm_asset` 已弃用、不再读取）：

| 表 | 允许操作 |
| --- | --- |
| `b_frame_task` | SELECT 全表；UPDATE **仅 11 列**：`status / begin_time / end_time / api_begin_time / api_end_time / cost_ms / fail_reason / node_name / grab_time / frame_no / update_time` |
| `b_frame_grab_record` | SELECT（复用源筛选：按设备+成功+真实抽帧+窗口）；INSERT（每帧一行）；UPDATE 仅 `ai_*` 回填列 |
| `b_frame_call_log` | INSERT（每个接口每次尝试一行，非帧级 `frame_no = -1`） |
| `b_ai_call_log` | INSERT（每个算法一行） |
| `b_mq_message` | SELECT；UPDATE 仅 5 列：`msg_status / consume_start_time / consume_time / fail_reason / node_id`（node_id 领取时写归属，2026-12-18 裁定） |
| `b_frame_node` | 启动 INSERT 一次（9 列）、SELECT、UPDATE 仅 `last_heartbeat_time` 等快照列 + `node_code`（补发场景，fillNodeCode） |
| `b_node_metric` | INSERT |
| `b_node_topic_sub` | INSERT/UPDATE（`upsert`，唯一键 `uk_node_topic`） |
| `b_ai_config` | SELECT（只读：`api_url` / `timeout` / `retry_times` / `status`，**不读 `app_key`**） |
| `b_algorithm_asset` | **已弃用**：执行端不再读取（地址真源已迁到 `b_ai_config`，2026-12-22 裁定）；实体标 `@Deprecated` |
| `b_node_guard_policy` | SELECT（只读过载策略） |
| `b_device_info` | SELECT（只读 `member_key`，取址用） |

硬性规则：

1. **参数列绝对不写**。`b_frame_task` 里的 `grab_count`、`algo_json`、`retry_count` 等全部是控制面写好的快照，执行端只读；`stream_url`/`video_api_url` 两个流地址快照列已废弃（执行端实体已删字段，拉流一律自管取址，2026-12-18 裁定）。
2. **不写节点管理列**：`run_status`、`enable_status`、`subscribe_topics` 一律不碰；`node_code` 唯一例外是 `fillNodeCode` 在控制面补发场景代写（2026-12-18 裁定），其余路径只读回内存。
3. 写库语句必须**显式列出列名**，禁止 `insert into x values (...)`、禁止 `update ... set *` 之类；`@Update` 文本块里不出现 `current_timestamp`（统一由调用方传参，便于补测）。
4. 原表若**没有 `is_deleted` 列**（例如 `b_frame_grab_record`），实体上也**不要加** `@TableLogic`，否则 SQL 会拼出不存在的列。
5. **领取先于执行**：`TaskStateService#claim(msgId)` 用一条条件 UPDATE（`msg_status in ('0','2')` → `'1'`）抢消息行，抢到才执行；抢不到直接跳过，什么都不写。**不要绕过 claim 直接抽帧**，也不要恢复任务级幂等判断——执行端不读 `b_frame_task.status` 做准入（2026-12-07 裁定：任务是否已被处理由控制面负责）。

## 6. 单任务链路（改 TaskService / TaskServiceImpl 时的正确顺序）

```
handle → claim（消息行 0/2 → 1，领不到就退出）
   → loadByTaskNo → markRunning
   → reuse()（task_type=2）或 grab()（task_type=1，含 STREAM 调用记录与退避重试）
   → persist()（落盘 yyyy/MM/dd/{deviceCode}/{taskNo}_{frameNo}.jpg + FILE 调用记录）
   → saveRecord()（b_frame_grab_record 每帧一行）
   → callAlgorithms()（AiClient → 写 b_ai_call_log + 回填 ai_* 列）
   → markFinished()（11 列回写）
   → log.info("task-result {}", json)
```

- 任何异常都转成失败结果、写 `fail_reason`，**不向消费线程抛**。
- 图片只落本地相对路径，库里存相对路径；跨节点不共享图片。
- 算法调用统一经控制面算法网关（地址来自 `b_ai_config.api_url`（仅"启用"行）或任务快照 `algo_json.apiUrl` 作为兜底，超时/重试同序），地址缺失就只抽帧不识别；**执行端不直连第三方算法平台**。

## 7. 图片落盘与访问

- 路径规则固定：`{jar}/frames/{yyyy}/{MM}/{dd}/{deviceCode}/{taskNo}_{frameNo}.jpg`，`deviceCode` 用 `safeSegment` 过滤非 `[A-Za-z0-9._-]` 字符。
- 写盘先写 `.part` 再原子改名，避免读到半张图。
- `LocalImageStore.resolve` 的安全校验**不能删**：绝对路径、Windows 盘符、`..`、`\0` 一律返回 `null`。
- H6 `/control/image?path=` 只放 `jpg/jpeg`，越界返回 403。
- 磁盘剩余低于 `b_frame_node.disk_warn_percent`（未下发默认 15）时 `NodeRuntime.setDiskExhausted` 置位、停止领新任务；清理任务每天按 `frame.clean.cron` 删过期日期目录，**不删库记录**。

## 8. 控制面指令（H1~H7）

| 编号 | 路径 | 作用 |
| --- | --- | --- |
| H1 | `POST /control/overload` | 过载：`fuseAction`、`maxConcurrency`、自保阈值 |
| H2 | `POST /control/stopSubscribe` | 停止订阅（从本地清单移除） |
| H3 | `POST /control/switchTopic` | 切换订阅（完整清单，先加后减） |
| H4 | `POST /control/imageConfig` | 只收 `diskWarnPercent`（1~99）；`rootDir`/`keepDays`/`accessBaseUrl` 已废弃，**下发即 400** |
| H5 | `GET /control/ping` | 存活与状态（不校验密钥也返回，便于排障口径统一；如改需同步控制面） |
| H6 | `GET /control/image?path=` | 本地图片访问 |
| H7 | `POST /control/metricConfig` | 指标采集项 / 间隔 / 保留天数（只写内存，`b_node_metric` 不受影响） |

- 除 H5/H6 外，全部经 `ControlSecretFilter` 校验 `X-Control-Secret`；**密钥未配置时一律 401**（契约“留空 = 拒绝一切下发”），不得放行、不得拿空串比对。
- 返回体统一 `R<T>`，控制面只认 `code = 0`。
- 指令只承载**运行参数**，不承载业务数据；新增字段要同步更新 `ControlCommand`。

## 9. 日志规范

- 关键事件固定文案，便于控制面/运维 grep：`启动自检 …`、`节点注册完成 …`、`节点注册失败：…`（register 建档失败，区别于写库失败）、`task-result {json}`、`拒绝下发：…`、`心跳写库失败：…`。
- `task-result` 一行 JSON，字段固定 `taskNo/taskId/nodeCode/nodeName/status/costMs/frames/failReason`；**用 Jackson 序列化，不要手工拼字符串**（新增字段时手工拼接很容易漏转义）。
- 业务失败用 `log.warn`（带参数 + 原因），系统异常用 `log.error`（带异常对象）。
- **密钥、账号、口令、Base64 图片、完整流地址不打日志**；日志里的 URL 只打主机与路径片段。

## 10. 编码与文件

- 所有源文件 **UTF-8 无 BOM、LF 换行**。批量改写后抽查首字节是否为 `EF BB BF`；出现 `java: 非法字符: '\ufeff'` 说明文件被写成了 BOM，按“删 BOM → 重编译 → 再检查其他文件”处理。
- 中文注释必须可读，禁止乱码（`锟斤拷`、`???`）。
- 不改 `pom.xml` 的 `javacv`/`ffmpeg` 版本，除非用户明确要求（native 包与运行环境强绑定）。
- 新增依赖前先在 `pom.xml` 注释说明用途；能用 JDK 原生就不引三方包。

## 11. 测试

- 单测放 `src/test/java/plus/fire/frame/` 下与被测类同包（`common/constant`、`config/retry`、`modules/capture/service/impl`、`modules/node/service`、`modules/message/consumer` 等），共用夹具在 `src/test/java/plus/fire/frame/support/TestSubscriptions`，JUnit 5 + AssertJ，**不启动 Spring 容器**，被测类直接 `new`（构造器注入的副作用：不需要 mock 框架）。
- 必须覆盖的点：消息领取（成功／影响行 0／缺 msgId）、失败码解析、`LocalImageStore.resolve` 越界、熔断/配额、订阅清单落盘。
- 提交前两条命令必须过：

```bash
mvn -o -q -DskipTests compile
mvn -o test          # 当前基线 156 个用例全绿
```

## 12. 文档

- 项目说明写进根目录 `README.md`（已有九节结构，按节扩展）。
- 规范与技能文件放在 `.claude/`、根目录 `AGENTS.md` / `CLAUDE.md`。
- 需求/方案类 `.md` 统一放 `docs/`（已有 `docs/控制面指令清单.md`，可继续建子目录）。**不要往根目录丢零散 md。**
- 排障经验写 `.claude/docs/experience/{yyyyMMdd-HHmm}-{主题}-exp-summary.md`，四段固定结构（现象/根因/处置/复现与验证），不覆盖旧文件。

## 13. 写完必做的自检清单

1. 有没有在业务代码里写死 IP/端口/口令/topic 名？
2. 有没有越界写库（非 11 列、非 12 张表、`node_code`/`run_status`/`enable_status`）？
3. 有没有把业务数据塞进 Kafka 信封？信封是否仍 ≤2KB？
4. 有没有内联全限定名、魔法数字、`@Autowired` 字段注入、`new Date()`？
5. 异常路径是否都转成失败结果并写 `fail_reason`，而不是抛给消费线程？
6. 密钥/口令/Base64 有没有进日志？
7. `mvn -o -q -DskipTests compile` 和 `mvn -o test` 是否都过？
8. 新增返回字段、新增配置项、新增失败码，是否同步改了 `FrameConstants` / `FrameProperties` / README？
