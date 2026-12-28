# 火情预警抽帧服务（fire-frame-extract）

数据采集面的执行端进程：**收任务信封 → 回库取参数 → 拉流抽帧 → 落本地图片 → 调算法 → 直写结果**。
控制面负责生成任务、下发订阅清单和运行参数；执行端只做被指派的那一帧。

`plus.fire:fire-frame-extract:1.0.0`，Spring Boot 3.5.12 / JDK 21 / JavaCV 1.5.11（FFmpeg 7.1）。

---

## 一、四个通道各管什么

| 通道 | 方向 | 传什么 | 不传什么 |
| --- | --- | --- | --- |
| Kafka `frame-task` | 控制面 → 执行端 | 信封：msgId、taskId、taskNo、deviceCode、secrets（deviceKey / memberKey / appKeys） | 业务参数、图片、任务明细 |
| Kafka `frame-task-report` | 执行端 → 控制面 | 信封：msgId、taskId、taskNo | 结果详情（在库里） |
| HTTP `/control/**` | 控制面 → 执行端 | 运行参数与指令：过载、停订阅、切订阅、图片配置 | 业务数据 |
| MySQL | 双向 | 任务参数、状态、帧记录、调用记录、心跳、消费位点 | 图片本体（只在本地磁盘） |

执行端到控制面**没有 HTTP 调用**，回写一律走 Kafka 报告消息或直接写库。

## 二、启动与运行顺序

```
启动
 ├─ 校验 frame.node.name，缺失直接拒绝启动；
 │  frame.control.secret 缺失只在 /control/** 一律 401（进程照常启动、照常消费）
 ├─ 启动注册：按 node_name 查 b_frame_node，查不到才 insert 一次自身信息（9 列）
 ├─ 打印 启动自检 nodeCode=… hostIp=…:… / db=ok|fail / kafka=ok|fail
 ├─ 首心跳：先 insert b_node_metric，再 update b_frame_node 快照列
 └─ 读本地订阅清单 {topic-dir}/topics.json
      ├─ 空  → 不启消费者，等控制面下发 switchTopic（H3）
      └─ 有  → 起消费线程，按清单订阅
```

每个 Topic 一条消费线程，每轮 `poll` 后把这一批交给固定线程池并行处理，处理完再手动提交位点。
并发取 `min(frame.node.max-concurrency, 控制面配额)`。

## 三、单个任务的处理链路

```
信封 → 领取：update b_mq_message set msg_status=1 where id=? and msg_status in (0,2)（影响行数 0 就直接退出）
  ├─ select * from b_frame_task where task_no=?（参数全部来自库）
  ├─ 置 status=2、写 begin_time
  ├─ task_type=2（复用）→ 解码 reuse_image_path，失败置 4「2 地址失效 + 复用图不存在」
  ├─ task_type=1（取流）→ 先定流地址：`frame.stream-cache.enabled=true` 时本地缓存 → 取址锁 → 锁内复查 Redis →
  │   都没有才调视频云取址（flvuri），写一条 VIDEO_CLOUD 调用记录；开关关闭时直接读任务快照 stream_url
  ├─ 拉流抽帧，按 grab_count 连拍；每次尝试写一条 STREAM 调用记录
  ├─ 落盘 {root-dir}/yyyy/MM/dd/{deviceCode}/{taskNo}_{frameNo}.jpg，库里只存相对路径
  ├─ 每帧一行 b_frame_grab_record；每调一个算法一行 b_ai_call_log
  ├─ 顺带回填帧记录的 ai_has_alarm / ai_alarm_type / ai_confidence / ai_success / ai_error_msg
  ├─ 置 status=3 或 4，只写 11 列：status、begin_time、end_time、api_begin_time、api_end_time、
  │   cost_ms、fail_reason、node_name、grab_time、frame_no、update_time
  ├─ 更新 b_mq_message：msg_status 1 消费中 → 3 已消费 / 4 最终失败
  └─ 全部提交后再发 frame-task-report（同一 taskNo 只发一次）
```

取址缓存命中率与等锁超时次数打在 H5 `/control/ping` 的 `cacheHitRatio` / `lockTimeoutCount` 上，用于判断缓存有没有真正挡掉取址。

一行 JSON 日志记录单个任务：`task-result {taskNo, nodeCode, 四段耗时, 结果, 失败原因}`，不含密钥与图片内容。

## 四、对外 HTTP 接口

全部要求请求头 `X-Control-Secret` 与控制面 `node.control.secret` 一致，不一致直接 401 并记「拒绝下发」；执行端未配置 `frame.control.secret` 时同样一律 401（进程照常运行，只是不接受任何指令）。

| 编号 | 方法 | 路径 | 用途 |
| --- | --- | --- | --- |
| H1 | POST | `/control/overload` | 过载自保：fuseAction 1 暂停领新 / 2 暂停消费 / 3 全停 |
| H2 | POST | `/control/stopSubscribe` | 停订阅指定 Topic（本地清单同步删掉） |
| H3 | POST | `/control/switchTopic` | 下发完整订阅清单（topics / consumerGroup / bootstrapServers / reason） |
| H4 | POST | `/control/imageConfig` | 图片参数：rootDir、keepDays、accessBaseUrl、diskWarnPercent |
| H5 | GET | `/control/ping` | 节点状态：nodeCode、runningTasks、subscribedTopics、cpuCores、memTotalMb 等 |
| H6 | GET | `/control/image?path=` | 读本地图片；路径必须落在 root-dir 内、只放 jpg，越界 403 |

## 五、配置与环境

配置分层与【火情预警平台】主工程一致：连接类参数不再写在 Java 里，全部落到配置文件。

| 层次 | 配置位置 | 说明 |
| --- | --- | --- |
| 数据库连接与连接池 | `spring.datasource.*` | Hikari 原生参数，由 Spring Boot 自动装配，不再手写 `DataSource` Bean |
| Kafka 集群地址 | `spring.kafka.bootstrap-servers` | 环境变量 `KAFKA_BOOTSTRAP_SERVERS`，主工程同名 |
| 持久层 | `mybatis-plus.*` | Mapper 包、XML 位置、驼峰映射、雪花 ID 等，由 Starter 自动装配 |
| 采集面运行参数 | `frame.*` | 节点身份、图片目录、消费参数、抽帧兜底、算法网关、回写重试 |

文件划分：

| 文件 | 内容 |
| --- | --- |
| `application.yml` | `spring.kafka`、`mybatis-plus`、`frame.*` 公共项、日志格式 |
| `application-dev.yml` | 开发库 `192.168.2.126:3307 / intelligent_fire_warning`（连接池 8）、开发 Kafka、图片目录 `./data/frames`、`plus.fire.frame` 开 debug |
| `application-prod.yml` | 生产库 `192.168.100.202:3306 / intelligent_fire_warning`（连接池 16）、生产 Kafka、图片目录 `/data/fire_capture/frames`、日志写 `logs/fire-frame-extract.log` |

```bash
mvn -o -DskipTests package            # 默认 dev，打进 jar 的是 dev 配置
mvn -o -DskipTests -Pprod package     # 生产包
java -jar fire-frame-extract.jar      # 按 jar 里激活的环境启动
java -jar fire-frame-extract.jar --spring.profiles.active=prod   # 临时切生产
```

两个环境不同的项：

| 配置 | dev | prod | 说明 |
| --- | --- | --- | --- |
| `spring.datasource.url` | `192.168.2.126:3307` | `192.168.100.202:3306` | 与控制管理应用对应环境同一个库 |
| `spring.datasource.hikari.maximum-pool-size` | 8 | 16 | 与控制面单机实例数匹配 |
| `spring.kafka.bootstrap-servers` | `192.168.100.53:9092` | 同左 | 实际订阅以 H3 下发为准 |
| `frame.image.root-dir` | `./data/frames` | `/data/fire_capture/frames` | 需可写，按天建目录 |

其余参数两个环境共用，均可用环境变量覆盖：

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `frame.control.secret` | 空 | 对应 `FRAME_CONTROL_SECRET`；留空时进程照常启动，但 H1~H6 一律 401，只打「拒绝下发」日志 |
| `frame.node.name` / `host-ip` / `host-port` | `frame-node-01` / 自动探测 / 8090 | 节点身份，hostIp 取不到时按网卡探测 |
| `frame.node.max-concurrency` | 48 | 本地并发上限，与控制面配额取小 |
| `frame.node.heartbeat-interval-seconds` | 30 | 心跳间隔，控制面 90 秒判离线 |
| `frame.image.keep-days` / `disk-warn-percent` | 7 / 15 | 每天 03:00 清理过期日期目录，不删库；低于水位拒新任务 |
| `frame.kafka.consumer-group` | `frame-node-group` | 实际以 H3 下发为准 |
| `frame.kafka.task-topic` / `report-topic` / `topic-prefix` | `frame-task` / `frame-task-report` / 空 | 短名与前缀拼成真实 Topic |
| `frame.kafka.max-poll-records` / `concurrency` | 20 / 8 | 单批条数、工作线程数 |
| `frame.kafka.admin-timeout-ms` | 3000 | 启动自检与心跳里探测 Kafka 的超时 |
| `frame.grab.default-connect-timeout-seconds` / `default-read-timeout-seconds` / `default-retry-backoff-seconds` | 10 / 10 / 10 | 任务没带这些参数时的兜底 |
| `frame.grab.fuse-minutes` | 5 | 连续失败后的本地熔断时长 |
| `frame.ai.gateway-url` | 空 | 算法网关地址；留空表示只抽帧不识别，不再做 Base64 编码 |
| `frame.ai.connect-timeout-seconds` / `retry-times` | 5 / 0 | 网关建连超时与重试次数 |
| `frame.report.retry-count` / `retry-backoff-seconds` / `send-timeout-ms` | 3 / 1 / 5000 | 回写信封的重试与超时 |
| `frame.self-protection.cpu-fuse` / `cpu-recover` / `mem-fuse` / `mem-recover` / `continuous-count` | 70 / 50 / 85 / 70 / 3 | H1 自保阈值默认值，控制面仍可下发覆盖 |
| `frame.clean.cron` / `enabled` | `0 0 3 * * ?` / true | 图片清理时间 |

环境变量：`DB_HOST` / `DB_PORT` / `DB_NAME` / `DB_USERNAME` / `DB_PASSWORD` / `DB_POOL_SIZE` / `KAFKA_BOOTSTRAP_SERVERS` / `KAFKA_TOPIC_PREFIX` / `FRAME_CONTROL_SECRET` / `FRAME_NODE_NAME` / `FRAME_NODE_HOST_IP` / `FRAME_NODE_MAX_CONCURRENCY` / `FRAME_IMAGE_ROOT_DIR` / `FRAME_IMAGE_BASE_URL` / `FRAME_AI_GATEWAY_URL` / `FRAME_LOG_FILE` / `SERVER_PORT`。

生产环境建议只用环境变量给口令，不要依赖仓库里的默认值：

```bash
export SPRING_PROFILES_ACTIVE=prod
export FRAME_CONTROL_SECRET='<与控制面约定>'
export FRAME_NODE_NAME='capture-node-01'
export DB_HOST='192.168.100.202'
export DB_PORT='3306'
export DB_NAME='intelligent_fire_warning'
export DB_USERNAME='root'
export DB_PASSWORD='<库口令>'
export KAFKA_BOOTSTRAP_SERVERS='192.168.100.53:9092'
export FRAME_IMAGE_ROOT_DIR='/data/fire_capture/frames'
java -jar fire-frame-extract.jar
```

## 六、失败码与状态

任务状态：0 已生成 / 1 已投递 / 2 执行中 / 3 已完成 / 4 已失败 / 5 已跳过。

失败码写在 `b_frame_task.fail_reason` 首段（`码 + 空格 + 一句话`），`b_mq_message.fail_reason` 只存这个码：

| 码 | 含义 |
| --- | --- |
| 1 | 拉流超时 |
| 2 | 地址失效 |
| 3 | 设备离线 |
| 4 | 消息体积超限 |
| 5 | 反序列化失败 |
| 6 | 处理异常 |

连续失败达到 `pause_after_fail`（默认 5）次，本地熔断 5 分钟；重试间隔按 `retry_backoff_seconds × 第几次` 递增。
CPU、内存或个人磁盘水位触发自保时，`fuseAction=1` 暂停领新任务但继续消费既有消息。

## 七、工程约定（改代码前先看）

- **任务参数一律从 `b_frame_task` 读**，消息里只有主键和密钥。
- **写库在前、发消息在后**；报告消息发送失败只记日志，不阻塞任务收尾。
- **只 UPDATE `b_frame_task` 的 11 列**，参数列一律不动。
- **不写 `b_frame_node` 的 `enable_status` / `run_status` / `subscribe_topics`**，那是控制面的列；心跳只写快照列。
- 密钥不进城、不进库、不进日志；调用记录里的请求体只留算法名、字节数和掩码。
- 订阅 Topic 只认 H3 下发，执行端不自己拼 Topic 名。
- 帧体走本地磁盘，库里只存相对路径；换 OSS 时只改 `IImageStore` 实现。
- 算法调用统一经控制面的算法网关（`frame.ai.gateway-url`），执行端不直连第三方算法平台。

## 八、本地开发

```bash
# 编译 + 单测（156 个用例）
mvn -o test

# 打包（默认 dev）
mvn -o -DskipTests package

# 打包（生产）
mvn -o -DskipTests -Pprod package
```

单测覆盖：消息领取（成功/影响行 0/缺 msgId）、消息状态回写、算法 JSON 解析、图片存储路径越界、订阅清单落盘、并发配额与自保熔断。

> 打包务必带 `clean`：Maven 增量编译会把已删除类的 class 留在 jar 里，启动时报“幽灵” Bean 异常。

## 九、AI 编码规范（写代码前必读）

本仓库带一套给 AI 编码代理用的强制规范，避免“凭记忆写代码”越过契约边界：

| 位置 | 作用 |
| --- | --- |
| `AGENTS.md` | 强制规范全文（13 节）：三条边界、目录职责、注入与常量、Kafka 语义、写库边界、自检清单 |
| `CLAUDE.md` | Claude Code 精简版：技能强制评估三步 + 高频禁令 + 开发前检查 |
| `.claude/settings.json` | 注册三个 hook：UserPromptSubmit 强制技能评估、PreToolUse 拦截危险命令、Stop 收尾 |
| `.claude/skills/` | 14 个技能：`execution-task`、`kafka-envelope`、`db-write-boundary`、`control-api`、`node-heartbeat`、`self-protection`、`image-storage`、`algorithm-client`、`config-properties`、`test-development`、`bug-detective`、`code-patterns`、`deployment-guide`、`exp-sediment` |
| `.claude/docs/` | 后端开发指南、数据库与写库边界规范、通信契约速查、`experience/` 经验沉淀 |
| `.claude/templates/` | 待办清单模板 |
| `.claude/agents/code-reviewer.md` | 代码评审清单（逐条给 file:line） |
| `.claude/hooks/` | 三个 hook 的实现：`skill-forced-eval.cjs`、`pre-tool-use.cjs`、`stop.cjs` |
| `docs/控制面指令清单.md` | H1~H6 的入参与返回、H5 状态字段、联调顺序 |

用法：任何 AI 代理接手改动，先读 `AGENTS.md`；涉及抽帧/消息/写库/配置等具体主题时，再读 `.claude/skills/` 下对应技能的 `SKILL.md`。

## 十、旁注

- 视频云取地址已改由控制面完成，解析后的 `stream_url` 直接写在 `b_frame_task` 里，执行端不再自己签名调视频云。
- 控制面已下线的老接口（`/frame/frameTask/reportTask`、`/node/node/heartbeat`、`/frame/frameTask/getTaskParam`、`/mq/message/getPayload`、`/tyDeviceMedia/mediaPlay`）执行端一律不再调用。
