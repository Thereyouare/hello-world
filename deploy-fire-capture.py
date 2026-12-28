"""火情预警抽帧服务 - 部署脚本

通过 SSH 把抽帧服务部署到服务器指定目录，并以普通用户（user）后台进程方式运行。

用法：
    python deploy-fire-capture.py                          # 全流程：预检 + 上传 + 启动 + 冒烟验证
    python deploy-fire-capture.py --install-dir /data/fire_capture
    python deploy-fire-capture.py --port 8090
    python deploy-fire-capture.py --skip-upload             # jar 已在服务器上时跳过上传
    python deploy-fire-capture.py --status                  # 只看服务状态
    python deploy-fire-capture.py --stop                    # 停止服务
    python deploy-fire-capture.py --uninstall               # 停止并移除部署产物（保留抽帧图片）

说明：
    - 全程使用普通用户，不使用 sudo / root，不写系统目录；
    - 所有文件读写限定在安装目录（默认 /data/fire_capture）之内；
    - 采用用户级后台进程（nohup + PID 文件），与服务器上 Kafka 的运行方式一致；
    - 未配置开机自启，服务器重启后需手动执行 start。
"""

import argparse
import json
import os
import posixpath
import sys
import time

import paramiko

# Windows 控制台默认 GBK 码页，直接 print 中文会抛 UnicodeEncodeError。
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(PROJECT_ROOT, ".deploy-config.json")

DEFAULT_INSTALL_DIR = "/data/fire_capture"
DEFAULT_PORT = 8090
DEFAULT_KAFKA = "127.0.0.1:9092"
JAR_NAME = "fire-frame-extract.jar"
SCRIPT_NAME = "fire-capture-start.sh"


# ---------------------------------------------------------------- 打印工具
def print_step(msg):
    print("\n\033[1;36m==> %s\033[0m" % msg)


def print_ok(msg):
    print("  \033[1;32m[OK]\033[0m %s" % msg)


def print_warn(msg):
    print("  \033[1;33m[WARN]\033[0m %s" % msg)


def print_err(msg):
    print("  \033[1;31m[ERR]\033[0m %s" % msg)


# ---------------------------------------------------------------- SSH 封装
def connect(cfg):
    server = cfg["server"]
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    kwargs = {
        "hostname": server["host"],
        "port": server.get("port", 22),
        "username": server["username"],
        "timeout": 30,
    }
    if server.get("auth_type") == "password":
        kwargs["password"] = server["password"]
    elif server.get("key_file"):
        kwargs["key_filename"] = server["key_file"]
    client.connect(**kwargs)
    return client


def run_cmd(client, command, timeout=60):
    """执行远程命令（不使用 sudo）"""
    stdin, stdout, stderr = client.exec_command(command, timeout=timeout)
    out = stdout.read().decode("utf-8", "replace")
    err = stderr.read().decode("utf-8", "replace")
    rc = stdout.channel.recv_exit_status()
    return rc, out, err


def run_check(client, command, timeout=120, desc=None):
    rc, out, err = run_cmd(client, command, timeout)
    if rc != 0:
        print_err("%s 执行失败 (rc=%s)" % (desc or command, rc))
        if out.strip():
            print("       stdout: %s" % out.strip()[:800])
        if err.strip():
            print("       stderr: %s" % err.strip()[:800])
        raise SystemExit(1)
    return out


# ---------------------------------------------------------------- 预检
def preflight(client, install_dir, port, kafka):
    print_step("预检服务器环境")

    rc, out, _ = run_cmd(client, "id -un; id -u")
    user = out.strip().splitlines()[0].strip() if out.strip() else "?"
    uid = out.strip().splitlines()[1].strip() if len(out.strip().splitlines()) > 1 else "?"
    if uid == "0":
        print_err("当前是 root 身份，请改用普通用户执行本脚本")
        raise SystemExit(1)
    print_ok("运行账号: %s (uid=%s, 非 root)" % (user, uid))

    rc, out, _ = run_cmd(client, "java -version 2>&1 | head -1")
    print_ok("Java: %s" % out.strip())
    if "version \"17" not in out and "version \"21" not in out and "version \"1." not in out:
        print_warn("Java 版本需确认是否满足 17+")

    rc, out, _ = run_cmd(client, "df -h /data | tail -1")
    print_ok("磁盘 /data: %s" % out.strip())

    # 父目录可写性（创建安装目录需要）
    parent = posixpath.dirname(install_dir.rstrip("/")) or "/"
    rc, out, err = run_cmd(client, "test -w %s && echo WRITABLE || echo NOT_WRITABLE" % parent)
    if "WRITABLE" not in out:
        print_err("普通用户无权写入 %s，需要提权——请人工处理或申请权限" % parent)
        raise SystemExit(1)
    print_ok("安装目录父级 %s 可写" % parent)

    # 端口占用核对
    rc, out, _ = run_cmd(client,
                         "(ss -ltn 2>/dev/null || netstat -ltn 2>/dev/null) | grep -c ':%s ' || true" % port)
    if out.strip() not in ("0", ""):
        print_err("端口 %s 已被占用，请更换 --port" % port)
        raise SystemExit(1)
    print_ok("端口 %s 未被占用" % port)

    # Kafka 连通性（用 bash 内置 /dev/tcp，不依赖 kafka 客户端脚本）
    host, _, p = kafka.partition(":")
    rc, out, err = run_cmd(client, "timeout 5 bash -c 'cat < /dev/null > /dev/tcp/%s/%s' && echo OK || echo FAIL"
                           % (host, p))
    if "OK" not in out:
        print_warn("Kafka %s 连通性检查未通过（服务仍可启动，Kafka 侧日志会重试）" % kafka)
    else:
        print_ok("Kafka %s 连通" % kafka)


# ---------------------------------------------------------------- 上传
def upload(client, local_path, remote_path):
    size = os.path.getsize(local_path)
    sftp = client.open_sftp()
    last_pct = -1
    start = time.time()
    try:
        def progress(done, _total):
            nonlocal last_pct
            pct = int(done * 100 / size)
            if pct >= last_pct + 10:
                last_pct = pct
                sys.stdout.write("\r    上传中 %3d%%  (%.1f MB/s)" % (pct, done / max(time.time() - start, 0.1) / 1048576))
                sys.stdout.flush()

        sftp.putfo(open(local_path, "rb"), remote_path, callback=progress, confirm=True)
        sys.stdout.write("\r    上传完成 100%%                    \n")
    finally:
        sftp.close()

    out = run_check(client, "stat -c %%s %s" % remote_path, 30)
    remote_size = int(out.strip()) if out.strip().isdigit() else -1
    if remote_size != size:
        print_err("上传后大小校验不一致：本地 %d / 远端 %d" % (size, remote_size))
        raise SystemExit(1)
    print_ok("已上传并校验大小 %d 字节" % size)


# ---------------------------------------------------------------- 主流程
def deploy(cfg, args):
    client = connect(cfg)
    install_dir = args.install_dir.rstrip("/")
    try:
        preflight(client, install_dir, args.port, args.kafka)

        print_step("创建安装目录 %s" % install_dir)
        run_check(client, "mkdir -p %s %s/logs %s/frames"
                  % (install_dir, install_dir, install_dir), 30, "创建目录")
        print_ok("目录就绪（图片与日志均在安装目录内）")

        print_step("上传部署文件")
        if not args.skip_upload:
            jar_local = os.path.join(PROJECT_ROOT, "target", JAR_NAME)
            if not os.path.exists(jar_local):
                print_err("本地缺少 %s，请先执行 mvn clean package" % jar_local)
                raise SystemExit(1)
            upload(client, jar_local, posixpath.join(install_dir, JAR_NAME))

        script_local = os.path.join(PROJECT_ROOT, "script", SCRIPT_NAME)
        if os.path.exists(script_local):
            upload(client, script_local, posixpath.join(install_dir, SCRIPT_NAME))
            run_check(client, "chmod +x %s/%s" % (install_dir, SCRIPT_NAME), 30, "chmod")
            print_ok("启停脚本就绪: %s/%s" % (install_dir, SCRIPT_NAME))

        print_step("启动服务（普通用户后台进程）")
        run_check(client,
                  "cd %s && SERVER_PORT=%s KAFKA_BOOTSTRAP_SERVERS=%s FRAME_STORAGE_DIR=%s/frames "
                  "FRAME_CONTROL_SECRET=%s FRAME_NODE_NAME=%s "
                  "./%s start" % (install_dir, args.port, args.kafka, install_dir,
                                  args.control_secret, args.node_name, SCRIPT_NAME),
                  180, "启动服务")
        print_ok("服务已启动")

        print_step("冒烟验证")
        time.sleep(3)
        out = run_check(client, "cd %s && ./%s status" % (install_dir, SCRIPT_NAME), 60, "status")
        for line in out.splitlines():
            if line.strip():
                print("   %s" % line.strip())

        log_tail = run_cmd(client, "tail -40 %s/logs/fire-capture.log" % install_dir, 30)[1]
        if "Started FrameExtractApplication" in log_tail:
            print_ok("Spring Boot 启动完成")
        else:
            print_warn("日志中未出现启动完成标记，请检查完整日志")
        if "启动自检" in log_tail:
            print_ok("启动自检已输出（db / kafka 状态见上方日志）")
        if "本地无订阅清单" in log_tail:
            print_warn("本地无订阅清单，等待控制面下发 switchTopic（H3）后再订阅")
        print("\n最近日志：")
        for line in log_tail.splitlines()[-15:]:
            print("   %s" % line)
        print("\n\033[1;32m部署完成。\033[0m")
        print("  目录     : %s" % install_dir)
        print("  状态     : cd %s && ./%s status" % (install_dir, SCRIPT_NAME))
        print("  日志     : cd %s && ./%s logs" % (install_dir, SCRIPT_NAME))
        print("  停止     : cd %s && ./%s stop" % (install_dir, SCRIPT_NAME))
    finally:
        client.close()


def show_status(cfg, install_dir):
    client = connect(cfg)
    try:
        out = run_cmd(client, "cd %s && ./%s status" % (install_dir.rstrip("/"), SCRIPT_NAME), 60)[1]
        print(out)
    finally:
        client.close()


def stop_service(cfg, install_dir):
    client = connect(cfg)
    try:
        out = run_check(client, "cd %s && ./%s stop" % (install_dir.rstrip("/"), SCRIPT_NAME), 90, "停止")
        print(out)
    finally:
        client.close()


def uninstall(cfg, install_dir):
    client = connect(cfg)
    d = install_dir.rstrip("/")
    try:
        print_step("停止服务")
        run_cmd(client, "cd %s && ./%s stop" % (d, SCRIPT_NAME), 90)
        print_step("移除部署产物（保留抽帧图片目录 frames/）")
        run_check(client, "rm -f %s/%s %s/%s && rm -rf %s/logs" % (d, JAR_NAME, d, SCRIPT_NAME, d), 60, "清理")
        print_ok("已清理 %s（frames 目录保留）" % d)
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description="火情预警抽帧服务部署脚本")
    parser.add_argument("--install-dir", default=DEFAULT_INSTALL_DIR, help="安装目录（默认 %s）" % DEFAULT_INSTALL_DIR)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="服务端口（默认 %d）" % DEFAULT_PORT)
    parser.add_argument("--kafka", default=DEFAULT_KAFKA, help="Kafka 地址（默认 %s）" % DEFAULT_KAFKA)
    parser.add_argument("--control-secret", required=True, help="控制面指令校验密钥（X-Control-Secret）")
    parser.add_argument("--node-name", default="frame-node-01", help="节点名（默认 frame-node-01）")
    parser.add_argument("--skip-upload", action="store_true", help="跳过上传")
    parser.add_argument("--status", action="store_true", help="查看状态")
    parser.add_argument("--stop", action="store_true", help="停止服务")
    parser.add_argument("--uninstall", action="store_true", help="卸载（保留抽帧图片）")
    args = parser.parse_args()

    if not os.path.exists(CONFIG_FILE):
        print_err("缺少配置文件 %s，请参考 .deploy-config.example.json 创建" % CONFIG_FILE)
        raise SystemExit(1)
    with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
        cfg = json.load(fh)

    if args.status:
        show_status(cfg, args.install_dir)
    elif args.stop:
        stop_service(cfg, args.install_dir)
    elif args.uninstall:
        uninstall(cfg, args.install_dir)
    else:
        deploy(cfg, args)


if __name__ == "__main__":
    main()
