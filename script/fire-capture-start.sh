#!/usr/bin/env bash
# =============================================================================
# 火情预警抽帧服务 - 一键启停脚本（单文件版，普通用户运行，无需 root）
#
# 用法:
#   ./fire-capture-start.sh start      启动（后台运行，重复执行不会重复拉起）
#   ./fire-capture-start.sh stop       停止
#   ./fire-capture-start.sh restart    重启
#   ./fire-capture-start.sh status     查看运行状态
#   ./fire-capture-start.sh logs       跟踪日志（Ctrl+C 退出）
#
# 环境变量（均可覆盖，默认值适用于本机部署）:
#   脚本启动时会自动 source 同目录的 fire-capture.env（见下方 ENV_FILE），
#   所以正常使用时直接 ./fire-capture-start.sh start 即可，不需要手工 set -a / source。
#
#   APP_HOME        服务根目录（默认取脚本所在目录）
#   SERVER_PORT     服务端口（默认 8090）
#   SPRING_PROFILES_ACTIVE   环境，dev / prod；不设则用 jar 里激活的环境（默认 dev）
#   KAFKA_BOOTSTRAP_SERVERS  Kafka 地址；不设则用 application-{env}.yml 里的默认值
#   FRAME_STORAGE_DIR        抽帧图片根目录，对应 frame.image.root-dir（默认 $APP_HOME/frames）
#   FRAME_CONTROL_SECRET     控制面下发指令的校验密钥；未配置时进程照常启动，但 H1~H6 一律 401
#   FRAME_NODE_NAME          节点名，控制面按它对账注册
#   FRAME_NODE_MAX_CONCURRENCY  本地并发上限（默认 48，与控制面配额取小）
#   EXTRA_ARGS               追加到 java 命令行的额外参数（空格分隔）
#   JAVA_HOME                指定 JDK 21 根目录（如 /usr/lib/jvm/java-21-openjdk-amd64）；
#                            指向非 21 的 JDK 会被自动跳过，脚本继续在常见路径里找 21。
#                            本服务的字节码是 class 65（JDK 21 编译），Java 17 启动会报
#                            UnsupportedClassVersionError，必须用 21。
#
# 说明:
#   1. 全部文件读写限定在 APP_HOME 之内，不需要 root 权限；
#   2. 采用用户级后台进程（nohup），与服务器上 Kafka 的运行方式保持一致；
#   3. 未配置开机自启，服务器重启后需手动执行 start。
# =============================================================================
set -euo pipefail

# ---------------------------------------------------------------- 路径探测
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_HOME="${APP_HOME:-$SCRIPT_DIR}"

# ---------------------------------------------------------------- 自动载入 env
# 不需要再手工 set -a / source：脚本自己读 $APP_HOME/fire-capture.env。
# 文件里的值即"现场配置"，会覆盖调用方 shell 里的同名变量。
ENV_FILE="${ENV_FILE:-$APP_HOME/fire-capture.env}"
if [[ -f "$ENV_FILE" ]]; then
    set -a
    # shellcheck disable=SC1090
    . "$ENV_FILE"
    set +a
fi

JAR_FILE="$APP_HOME/fire-frame-extract.jar"
PID_FILE="$APP_HOME/fire-capture.pid"
LOG_DIR="$APP_HOME/logs"
LOG_FILE="$LOG_DIR/fire-capture.log"
FRAMES_DIR="${FRAME_STORAGE_DIR:-$APP_HOME/frames}"

SERVER_PORT="${SERVER_PORT:-8090}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-}"
PROFILE_ARG=()
if [[ -n "${SPRING_PROFILES_ACTIVE:-}" ]]; then
    PROFILE_ARG+=("--spring.profiles.active=${SPRING_PROFILES_ACTIVE}")
fi
KAFKA_ARGS=()
if [[ -n "$KAFKA_BOOTSTRAP_SERVERS" ]]; then
    KAFKA_ARGS+=("--spring.kafka.bootstrap-servers=${KAFKA_BOOTSTRAP_SERVERS}")
fi
FRAME_STORAGE_DIR="${FRAME_STORAGE_DIR:-$FRAMES_DIR}"

# ---- Java 21 选择：按顺序挑第一个主版本 ≥21 的 java，不依赖调用方 PATH ----
# 本 jar 由 JDK 21 编译（class 65）。服务器 /etc/profile 把 PATH 指到 jdk-17.0.18，
# 所以即使 env 里的 JAVA_HOME 写错（指向 17），这里也会跳过它，继续找 21。
readonly JAVA_REQUIRED_MAJOR=21
JAVA_CMD=""
JAVA_SOURCE=""

java_major() {
    local bin="$1" out
    [[ -x "$bin" ]] || { printf ''; return 0; }
    out="$("$bin" -version 2>&1 | head -1 || true)"
    printf '%s' "$(printf '%s\n' "$out" | sed -E 's/.*version "([0-9]+).*/\1/')"
}

pick_java() {
    local c major cands=()
    [[ -n "${JAVA_HOME:-}" ]] && cands+=("$JAVA_HOME/bin/java")
    cands+=(
        /usr/lib/jvm/java-21-openjdk-amd64/bin/java
        /usr/lib/jvm/java-1.21.0-openjdk-amd64/bin/java
    )
    local glide
    for glide in /usr/lib/jvm/jdk-21*/bin/java; do
        [[ -e "$glide" ]] && cands+=("$glide")
    done
    local path_java
    path_java="$(command -v java 2>/dev/null || true)"
    [[ -n "$path_java" ]] && cands+=("$path_java")

    for c in "${cands[@]}"; do
        [[ -x "$c" ]] || continue
        major="$(java_major "$c")"
        if [[ "${major:-0}" -ge "$JAVA_REQUIRED_MAJOR" ]]; then
            JAVA_CMD="$c"
            if [[ -n "${JAVA_HOME:-}" && "$c" == "$JAVA_HOME/bin/java" ]]; then
                JAVA_SOURCE="JAVA_HOME"
            else
                JAVA_SOURCE="自动探测"
            fi
            return 0
        fi
    done
    return 1
}

if ! pick_java; then
    JAVA_CMD="$(command -v java 2>/dev/null || echo java)"
    JAVA_SOURCE="PATH（未找到 21，启动时会报错）"
fi

# ---- 订阅清单由控制面下发，脚本不再管 topic/分区数 ----
EXTRA_ARGS="${EXTRA_ARGS:-}"

# 并发上限是抽帧参数，不能塞进 KAFKA_ARGS，否则会被命令行里的 Kafka 地址覆盖掉
NODE_ARGS=()
if [[ -n "${FRAME_NODE_MAX_CONCURRENCY:-}" ]]; then
    NODE_ARGS+=("--frame.node.max-concurrency=${FRAME_NODE_MAX_CONCURRENCY}")
fi
if [[ -z "${FRAME_CONTROL_SECRET:-}" ]]; then
    echo "[WARN] 未设置 FRAME_CONTROL_SECRET，控制面下发指令会被一律拒绝（401）" >&2
fi

EXTRA_SPLIT=()
if [[ -n "$EXTRA_ARGS" ]]; then
    # shellcheck disable=SC2206
    EXTRA_SPLIT=($EXTRA_ARGS)
fi

cd "$APP_HOME"
mkdir -p "$LOG_DIR" "$FRAME_STORAGE_DIR"

# ---------------------------------------------------------------- 工具函数
log()  { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }
info() { echo "  $*"; }

check_env() {
    if [ ! -f "$JAR_FILE" ]; then
        echo "[ERROR] 未找到 jar 包: $JAR_FILE" >&2
        exit 1
    fi
    if [ ! -x "$JAVA_CMD" ]; then
        echo "[ERROR] 未找到可执行的 java: $JAVA_CMD" >&2
        echo "        设置了 JAVA_HOME 时用 \$JAVA_HOME/bin/java；请确认该路径存在，或安装 JDK 21。" >&2
        exit 1
    fi
    local verline major
    verline="$("$JAVA_CMD" -version 2>&1 | head -1)"
    major="$(printf '%s\n' "$verline" | sed -E 's/.*version "([0-9]+).*/\1/')"
    if [ "${major:-0}" -lt "$JAVA_REQUIRED_MAJOR" ]; then
        echo "[ERROR] 当前 java 是 ${major}（${verline}），本服务要求 Java ${JAVA_REQUIRED_MAJOR}+" >&2
        echo "        该 jar 为 JDK 21 编译产物（class 65），用低版本启动会抛 UnsupportedClassVersionError。" >&2
        echo "        处理办法：在 fire-capture.env 里加一行" >&2
        echo "            JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64" >&2
        echo "        再重启；本机 /etc/profile 会把 PATH 指到 jdk-17.0.18，因此只靠 PATH 不够。" >&2
        exit 1
    fi
}

running_pid() {
    [ -f "$PID_FILE" ] || return 1
    local pid
    pid="$(cat "$PID_FILE" 2>/dev/null || true)"
    [ -n "$pid" ] || return 1
    kill -0 "$pid" 2>/dev/null || return 1
    echo "$pid"
}

port_listening() {
    (ss -ltn 2>/dev/null || netstat -ltn 2>/dev/null) | grep -q ":${SERVER_PORT} "
}

# ---------------------------------------------------------------- 子命令
cmd_start() {
    local pid
    if pid="$(running_pid)"; then
        log "抽帧服务已在运行 (PID=$pid)，无需重复启动"
        cmd_status
        return 0
    fi

    check_env

    log "启动火情预警抽帧服务 ..."
    info "APP_HOME  = $APP_HOME"
    info "端口      = $SERVER_PORT"
    info "Java      = $JAVA_CMD（主版本 $(java_major "$JAVA_CMD")，来源：$JAVA_SOURCE）"
    info "环境      = ${SPRING_PROFILES_ACTIVE:-（jar 内默认）}"
    info "Kafka     = ${KAFKA_BOOTSTRAP_SERVERS:-（配置默认）}"
    info "抽帧目录  = $FRAME_STORAGE_DIR"
    info "日志文件  = $LOG_FILE"
    if [[ ${#KAFKA_ARGS[@]} -gt 0 ]]; then
        info "Kafka参数 = ${KAFKA_ARGS[*]}"
    fi
    if [[ ${#NODE_ARGS[@]} -gt 0 ]]; then
        info "节点参数  = ${NODE_ARGS[*]}"
    fi

    nohup "$JAVA_CMD" \
        -Dfile.encoding=UTF-8 \
        -Djava.awt.headless=true \
        -jar "$JAR_FILE" \
        --server.port="$SERVER_PORT" \
        --frame.image.root-dir="$FRAME_STORAGE_DIR" \
        --frame.node.name="${FRAME_NODE_NAME:-frame-node-01}" \
        ${PROFILE_ARG[@]+"${PROFILE_ARG[@]}"} \
        ${KAFKA_ARGS[@]+"${KAFKA_ARGS[@]}"} \
        ${NODE_ARGS[@]+"${NODE_ARGS[@]}"} \
        ${EXTRA_SPLIT[@]+"${EXTRA_SPLIT[@]}"} \
        > "$LOG_FILE" 2>&1 &
    echo $! > "$PID_FILE"

    # 等待端口就绪（最多 90 秒；Spring Boot 启动 + Kafka 连接分配分区）
    local i
    for i in $(seq 1 90); do
        sleep 1
        if port_listening; then
            log "抽帧服务启动成功 (PID=$(cat "$PID_FILE"))"
            cmd_status
            return 0
        fi
        if ! running_pid >/dev/null; then
            echo "[ERROR] 进程已退出，日志尾部：" >&2
            tail -30 "$LOG_FILE" >&2 || true
            rm -f "$PID_FILE"
            exit 1
        fi
    done

    echo "[ERROR] 等待 90 秒后端口 ${SERVER_PORT} 仍未就绪，日志尾部：" >&2
    tail -30 "$LOG_FILE" >&2 || true
    exit 1
}

cmd_stop() {
    local pid
    if ! pid="$(running_pid)"; then
        log "抽帧服务未在运行"
        rm -f "$PID_FILE"
        return 0
    fi

    log "停止抽帧服务 (PID=$pid) ..."
    kill "$pid" 2>/dev/null || true
    local i
    for i in $(seq 1 30); do
        sleep 1
        if ! kill -0 "$pid" 2>/dev/null; then
            rm -f "$PID_FILE"
            log "抽帧服务已停止"
            return 0
        fi
    done

    log "进程未响应 SIGTERM，强制结束"
    kill -9 "$pid" 2>/dev/null || true
    rm -f "$PID_FILE"
    log "抽帧服务已强制停止"
}

cmd_status() {
    local pid
    if pid="$(running_pid)"; then
        info "状态     : 运行中 (PID=$pid)"
        info "运行时长 : $(ps -o etime= -p "$pid" 2>/dev/null | tr -d ' ')"
        info "内存占用 : $(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ') KB"
        info "Java     : $(readlink -f "/proc/$pid/exe" 2>/dev/null || echo "未知")"
        info "端口     : ${SERVER_PORT}"
        info "Kafka    : ${KAFKA_BOOTSTRAP_SERVERS:-（配置默认）}"
        info "抽帧目录 : $FRAME_STORAGE_DIR"
        info "日志文件 : $LOG_FILE"
        local frames
        frames="$(find "$FRAME_STORAGE_DIR" -type f -name '*.jpg' 2>/dev/null | wc -l || true)"
        info "已存图片 : ${frames:-0} 张"
    else
        info "状态     : 未运行"
        info "启动命令 : $0 start"
    fi
}

cmd_logs() {
    [ -f "$LOG_FILE" ] || { echo "[ERROR] 日志文件不存在: $LOG_FILE" >&2; exit 1; }
    exec tail -f "$LOG_FILE"
}

# ---------------------------------------------------------------- 入口
case "${1:-status}" in
    start)   cmd_start ;;
    stop)    cmd_stop ;;
    restart) cmd_stop; cmd_start ;;
    status)  cmd_status ;;
    logs)    cmd_logs ;;
    *)
        echo "用法: $0 {start|stop|restart|status|logs}" >&2
        exit 2
        ;;
esac
