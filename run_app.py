#!/usr/bin/env python3
"""
全链路系统一键启动脚本
======================

功能:
  1. 环境自检: 检查数据库文件、前端页面、端口占用
  2. 异步进程管理: 启动 FastAPI 仪表盘服务 (uvicorn)
  3. 自动浏览器唤起: 服务就绪后自动打开前端页面
  4. 优雅终止: Ctrl+C 时安全关闭所有子进程

数据链路拓扑:
  实时日志 Producer → 内存队列 → 流式消费 Worker (ML/LLM)
       → DuckDB/Parquet 存储 → FastAPI 服务端 → ECharts 交互前端

使用方式:
  python run_app.py                          # 一键启动 (仪表盘 + 可选管道)
  python run_app.py --with-pipeline           # 同时启动实时管道
  python run_app.py --port 8000               # 指定端口
  python run_app.py --no-browser              # 不自动打开浏览器
  python run_app.py --pipeline-qps 100        # 管道生产速率
"""

import os
import sys
import io
import time
import signal
import socket
import subprocess
import argparse
import webbrowser
import threading
import urllib.request
import urllib.error
from pathlib import Path

# ── Windows 终端 UTF-8 支持 ──────────────────────────────────
if sys.platform == "win32":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")

# ── 项目根目录 (脚本所在目录) ──────────────────────────────────
ROOT_DIR = Path(__file__).resolve().parent

# ── 路径常量 ──────────────────────────────────────────────────
DASHBOARD_DIR = ROOT_DIR / "9" / "dashboard"
SERVER_SCRIPT = DASHBOARD_DIR / "server.py"
FRONTEND_DIR = DASHBOARD_DIR / "frontend"
FRONTEND_INDEX = FRONTEND_DIR / "index.html"

PIPELINE_DIR = ROOT_DIR / "6"
PIPELINE_SCRIPT = PIPELINE_DIR / "run_pipeline.py"

# 数据文件检查清单
REQUIRED_DATA_FILES = [
    DASHBOARD_DIR.parent / "batch_1000_features.csv",
    DASHBOARD_DIR.parent / "online_shopping_10_cats.csv",
]

OPTIONAL_DATA_FILES = [
    ROOT_DIR / "m1_final_clean.parquet",
    PIPELINE_DIR / "UserBehavior.csv",
    ROOT_DIR / "7" / "model.pkl",
]

# 大模型 API Key 环境变量名清单
LLM_KEY_ENV_NAMES = [
    "SILICONFLOW_API_KEY",
    "DASHSCOPE_API_KEY",
    "OPENAI_API_KEY",
]

# ── 颜色输出 ──────────────────────────────────────────────────
class Colors:
    """终端 ANSI 颜色"""

    RESET = "\033[0m"
    BOLD = "\033[1m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    CYAN = "\033[96m"
    BLUE = "\033[94m"

    @staticmethod
    def enable():
        if sys.platform == "win32":
            try:
                import ctypes
                kernel32 = ctypes.windll.kernel32
                kernel32.SetConsoleMode(kernel32.GetStdHandle(-11), 7)
            except Exception:
                pass


def print_header(text: str) -> None:
    print(f"\n{Colors.BOLD}{Colors.CYAN}{'=' * 70}{Colors.RESET}")
    print(f"{Colors.BOLD}{Colors.CYAN}  {text}{Colors.RESET}")
    print(f"{Colors.BOLD}{Colors.CYAN}{'=' * 70}{Colors.RESET}\n")


def print_ok(msg: str) -> None:
    print(f"  {Colors.GREEN}✓{Colors.RESET} {msg}")


def print_warn(msg: str) -> None:
    print(f"  {Colors.YELLOW}⚠{Colors.RESET} {msg}")


def print_err(msg: str) -> None:
    print(f"  {Colors.RED}✗{Colors.RESET} {msg}")


def print_info(msg: str) -> None:
    print(f"  {Colors.BLUE}→{Colors.RESET} {msg}")


# ── 大模型 API Key 检测 ──────────────────────────────────────
def check_llm_api_key() -> dict:
    """
    检测大模型 API Key 是否已配置。
    返回 {"active": bool, "provider": str|None, "warning": str|None}
    """
    # 过滤掉明显的占位符值
    placeholder_values = {"", "sk-your-key-here", "your-api-key-here", "sk-xxxxxxxx", "sk-xxxxxx"}
    for key_name in LLM_KEY_ENV_NAMES:
        val = os.environ.get(key_name, "")
        if val and val.strip() not in placeholder_values:
            return {
                "active": True,
                "provider": key_name,
                "warning": None,
            }
    return {
        "active": False,
        "provider": None,
        "warning": (
            f"大模型 API Key 未配置! 请设置以下任一环境变量:\n"
            f"  • SILICONFLOW_API_KEY (推荐, SiliconFlow)\n"
            f"  • DASHSCOPE_API_KEY (阿里云百炼)\n"
            f"  • OPENAI_API_KEY (OpenAI)\n"
            f"配置后 LLM 特征提取功能将自动激活。"
        ),
    }


# ── 环境自检 ──────────────────────────────────────────────────
def check_environment(port: int, with_pipeline: bool) -> bool:
    """
    启动前环境自检:
      1. 检查必要的数据文件是否存在
      2. 检查前端页面是否存在
      3. 检测目标端口是否被占用
      4. (可选) 检查管道所需文件
    返回 True 表示检查通过, False 表示存在阻塞性问题。
    """
    print_header("🔍 环境自检")

    all_ok = True

    # ── 1. 数据文件检查 ──
    print_info("检查数据文件...")
    found_any = False
    for f in REQUIRED_DATA_FILES:
        if f.exists():
            print_ok(f"数据文件存在: {f.name} ({f.stat().st_size / 1024:.0f} KB)")
            found_any = True
        else:
            print_warn(f"数据文件缺失: {f.name} (服务将尝试回退加载)")

    if not found_any:
        print_warn("未找到任何 LLM 特征数据文件, 仪表盘将以回退模式运行")

    for f in OPTIONAL_DATA_FILES:
        if f.exists():
            print_ok(f"可选数据就绪: {f.relative_to(ROOT_DIR)}")
        else:
            print_warn(f"可选数据缺失: {f.relative_to(ROOT_DIR)} (相关功能可能不可用)")

    # ── 2. 前端文件检查 ──
    print_info("检查前端页面...")
    if FRONTEND_INDEX.exists():
        print_ok(f"前端页面存在: {FRONTEND_INDEX.relative_to(ROOT_DIR)}")
    else:
        print_err(f"前端页面缺失: {FRONTEND_INDEX}")
        all_ok = False

    # ── 3. 服务端脚本检查 ──
    if SERVER_SCRIPT.exists():
        print_ok(f"服务端脚本存在: {SERVER_SCRIPT.relative_to(ROOT_DIR)}")
    else:
        print_err(f"服务端脚本缺失: {SERVER_SCRIPT}")
        all_ok = False

    # ── 4. 端口占用检查 ──
    print_info(f"检查端口 {port} 占用状态...")
    if is_port_in_use(port):
        print_err(f"端口 {port} 已被占用! 请先释放该端口, 或使用 --port 指定其他端口")
        print_info("提示: 使用 'netstat -ano | findstr :{port}' 查看占用进程 (Windows)")
        print_info("      使用 'lsof -i :{port}' 查看占用进程 (Linux/Mac)")
        all_ok = False
    else:
        print_ok(f"端口 {port} 空闲, 可以使用")

    # ── 5. 管道脚本检查 (可选) ──
    if with_pipeline:
        print_info("检查实时管道...")
        if PIPELINE_SCRIPT.exists():
            print_ok(f"管道脚本存在: {PIPELINE_SCRIPT.relative_to(ROOT_DIR)}")
        else:
            print_err(f"管道脚本缺失: {PIPELINE_SCRIPT}")
            all_ok = False

        pipeline_data = PIPELINE_DIR / "UserBehavior.csv"
        if pipeline_data.exists():
            print_ok(f"管道数据就绪: {pipeline_data.relative_to(ROOT_DIR)}")
        else:
            print_warn(f"管道数据缺失: {pipeline_data.relative_to(ROOT_DIR)} (管道可能无法启动)")

    # ── 6. 大模型 API Key 检测 ──
    print_info("检测大模型 API Key...")
    llm_status = check_llm_api_key()
    if llm_status["active"]:
        print_ok(f"大模型 API Key 已就绪 (来源: {llm_status['provider']})")
    else:
        print_warn("大模型 API Key 未配置!")
        print_warn("  ┌─────────────────────────────────────────────────────┐")
        print_warn("  │  LLM 功能已降级为内置规则库计算                       │")
        print_warn("  │                                                       │")
        print_warn("  │  配置方法:                                             │")
        print_warn("  │    set SILICONFLOW_API_KEY=sk-你的密钥                 │")
        print_warn("  │                                                       │")
        print_warn("  │  仪表盘仍可正常使用基础功能, 但大模型增强特性不可用。    │")
        print_warn("  └─────────────────────────────────────────────────────┘")

    # ── 汇总 ──
    print()
    if all_ok:
        print_ok("环境自检通过, 可以启动服务")
    else:
        print_err("环境自检未通过, 请修复上述问题后重试")
    return all_ok


def is_port_in_use(port: int) -> bool:
    """检测指定端口是否已被占用"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(1)
        try:
            sock.bind(("127.0.0.1", port))
            sock.listen(1)
            return False
        except OSError:
            return True
        finally:
            try:
                sock.close()
            except Exception:
                pass


# ── 健康检查轮询 ──────────────────────────────────────────────
class HealthChecker:
    """轮询检测服务是否就绪"""

    def __init__(self, port: int, max_wait: float = 30.0, interval: float = 0.5):
        self.url = f"http://127.0.0.1:{port}/api/health"
        self.max_wait = max_wait
        self.interval = interval

    def wait_until_ready(self) -> bool:
        """
        轮询等待服务就绪。
        返回 True 表示服务已就绪, False 表示超时。
        """
        print_info(f"等待服务就绪 (最多 {self.max_wait:.0f} 秒)...")
        start = time.time()
        dots = 0

        while time.time() - start < self.max_wait:
            try:
                req = urllib.request.Request(self.url)
                with urllib.request.urlopen(req, timeout=2) as resp:
                    if resp.status == 200:
                        print()
                        print_ok(f"服务已就绪! (耗时 {time.time() - start:.1f} 秒)")
                        return True
            except (urllib.error.URLError, ConnectionRefusedError, OSError):
                pass

            dots += 1
            if dots % 10 == 0:
                print(f"\n  {Colors.BLUE}→{Colors.RESET} 仍在等待... ({time.time() - start:.0f}s)")
            else:
                print(".", end="", flush=True)
            time.sleep(self.interval)

        print()
        print_err(f"服务启动超时! ({self.max_wait:.0f} 秒内未响应)")
        return False


# ── 进程管理器 ────────────────────────────────────────────────
class ProcessManager:
    """管理子进程的生命周期"""

    def __init__(self):
        self.processes: list[subprocess.Popen] = []
        self._lock = threading.Lock()

    def spawn(self, args: list[str], cwd: str | Path = None, label: str = "") -> subprocess.Popen:
        """
        启动一个子进程。
        - args: 命令行参数列表, 如 ["uvicorn", "server:app", "--port", "8000"]
        - cwd: 工作目录
        - label: 进程标签, 用于日志
        """
        cwd = Path(cwd) if cwd else ROOT_DIR
        print_info(f"启动进程 [{label}]: {' '.join(args)}")
        print_info(f"  工作目录: {cwd}")

        proc = subprocess.Popen(
            args,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0,
        )

        with self._lock:
            self.processes.append(proc)

        # 启动日志读取线程
        prefix = f"[{label}]" if label else ""
        t = threading.Thread(target=self._read_output, args=(proc, prefix), daemon=True)
        t.start()

        return proc

    def _read_output(self, proc: subprocess.Popen, prefix: str = "") -> None:
        """读取子进程输出并打印到控制台"""
        try:
            assert proc.stdout is not None
            for line in iter(proc.stdout.readline, ""):
                if line:
                    print(f"  {Colors.CYAN}{prefix}{Colors.RESET} {line.rstrip()}", flush=True)
        except (ValueError, OSError):
            pass

    def shutdown_all(self) -> None:
        """优雅关闭所有子进程"""
        print()
        print_info("正在关闭所有子进程...")

        with self._lock:
            procs = list(self.processes)

        for i, proc in enumerate(procs):
            label = f"进程 {i+1}/{len(procs)}"
            try:
                if proc.poll() is None:
                    # 进程仍在运行
                    print_info(f"终止 {label} (PID: {proc.pid})...")
                    if sys.platform == "win32":
                        # Windows: 发送 Ctrl+C 信号给进程组
                        try:
                            proc.send_signal(signal.CTRL_BREAK_EVENT)
                        except Exception:
                            proc.terminate()
                    else:
                        proc.terminate()

                    # 等待优雅退出
                    try:
                        proc.wait(timeout=5)
                        print_ok(f"{label} 已优雅退出")
                    except subprocess.TimeoutExpired:
                        print_warn(f"{label} 未响应, 强制终止...")
                        proc.kill()
                        proc.wait(timeout=2)
                        print_ok(f"{label} 已强制终止")
                else:
                    print_info(f"{label} 已退出 (返回码: {proc.returncode})")
            except Exception as e:
                print_err(f"关闭 {label} 时出错: {e}")

        with self._lock:
            self.processes.clear()

        print_ok("所有子进程已关闭")


# ── 主启动逻辑 ────────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    """解析命令行参数"""
    parser = argparse.ArgumentParser(
        description="全链路大数据分析系统 - 一键启动脚本",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python run_app.py                              # 一键启动仪表盘
  python run_app.py --with-pipeline               # 同时启动实时管道
  python run_app.py --port 8080 --no-browser      # 自定义端口, 不打开浏览器
  python run_app.py --pipeline-qps 100 --pipeline-threads 8   # 管道高吞吐配置
  python run_app.py --skip-check                  # 跳过环境自检
        """,
    )

    # ── 服务配置 ──
    server_group = parser.add_argument_group("服务配置")
    server_group.add_argument("--port", type=int, default=8000,
                              help="FastAPI 服务端口 (默认: 8000)")
    server_group.add_argument("--host", type=str, default="127.0.0.1",
                              help="FastAPI 绑定地址 (默认: 127.0.0.1)")
    server_group.add_argument("--no-browser", action="store_true",
                              help="不自动打开浏览器")
    server_group.add_argument("--no-reload", action="store_true",
                              help="禁用 uvicorn 热重载 (生产环境建议开启)")
    server_group.add_argument("--browser-delay", type=float, default=1.0,
                              help="服务就绪后延迟打开浏览器的秒数 (默认: 1.0)")

    # ── 管道配置 ──
    pipeline_group = parser.add_argument_group("实时管道配置 (需 --with-pipeline)")
    pipeline_group.add_argument("--with-pipeline", action="store_true",
                                help="同时启动实时事件流处理管道")
    pipeline_group.add_argument("--pipeline-mode", type=str, default="coordinator",
                                choices=["coordinator", "producer", "consumer"],
                                help="管道运行模式 (默认: coordinator)")
    pipeline_group.add_argument("--pipeline-qps", type=int, default=30,
                                help="管道生产速率: 每秒事件数 (默认: 30)")
    pipeline_group.add_argument("--pipeline-threads", type=int, default=4,
                                help="管道消费者线程数 (默认: 4)")
    pipeline_group.add_argument("--pipeline-queue-size", type=int, default=1000,
                                help="管道队列大小 (默认: 1000)")
    pipeline_group.add_argument("--pipeline-batch-size", type=int, default=50,
                                help="Micro-Batch 大小 (默认: 50)")
    pipeline_group.add_argument("--pipeline-data", type=str, default=None,
                                help="管道数据文件路径 (默认: 6/UserBehavior.csv)")
    pipeline_group.add_argument("--pipeline-max-seconds", type=int, default=0,
                                help="管道最大运行秒数 (0=无限, 默认: 0)")
    pipeline_group.add_argument("--pipeline-with-ml", action="store_true",
                                help="管道启用 ML 模型预测")

    # ── 其他 ──
    other_group = parser.add_argument_group("其他选项")
    other_group.add_argument("--skip-check", action="store_true",
                             help="跳过环境自检 (不推荐)")

    return parser.parse_args()


def build_pipeline_command(args: argparse.Namespace) -> list[str]:
    """根据参数构建管道启动命令"""
    pipeline_data = args.pipeline_data
    if not pipeline_data:
        default_data = PIPELINE_DIR / "UserBehavior.csv"
        pipeline_data = str(default_data) if default_data.exists() else None

    cmd = [
        sys.executable,
        str(PIPELINE_SCRIPT),
        "--mode", args.pipeline_mode,
        "--qps", str(args.pipeline_qps),
        "--threads", str(args.pipeline_threads),
        "--queue-size", str(args.pipeline_queue_size),
        "--batch-size", str(args.pipeline_batch_size),
        "--monitor-output", str(ROOT_DIR / "experiment_metrics.csv"),
    ]

    if pipeline_data:
        cmd.extend(["--data-file", pipeline_data])

    if args.pipeline_max_seconds > 0:
        cmd.extend(["--max-seconds", str(args.pipeline_max_seconds)])

    if args.pipeline_with_ml:
        model_path = ROOT_DIR / "7" / "model.pkl"
        if model_path.exists():
            cmd.extend(["--load-model", str(model_path)])
            cmd.extend(["--scored-output", str(ROOT_DIR / "scored_events.csv")])
        else:
            print_warn(f"ML 模型文件不存在: {model_path}, 管道将以无模型模式运行")

    return cmd


def main() -> None:
    """主入口"""
    Colors.enable()
    args = parse_args()

    # ── 打印启动横幅 ──
    print()
    print(f"{Colors.BOLD}{Colors.CYAN}╔{'═' * 68}╗{Colors.RESET}")
    print(f"{Colors.BOLD}{Colors.CYAN}║{Colors.RESET}  {Colors.BOLD}大数据分析全链路系统 - 一键启动{Colors.RESET}" + " " * 26 + f"{Colors.BOLD}{Colors.CYAN}║{Colors.RESET}")
    print(f"{Colors.BOLD}{Colors.CYAN}║{Colors.RESET}  数据模拟器 → 内存队列 → 流式消费 → Parquet/DB → FastAPI → ECharts  " + f"{Colors.BOLD}{Colors.CYAN}║{Colors.RESET}")
    print(f"{Colors.BOLD}{Colors.CYAN}╚{'═' * 68}╝{Colors.RESET}")

    # ── 环境自检 ──
    if not args.skip_check:
        if not check_environment(args.port, args.with_pipeline):
            print_err("环境自检失败, 退出启动")
            print_info("提示: 使用 --skip-check 可跳过自检 (不推荐)")
            sys.exit(1)
    else:
        print_warn("已跳过环境自检 (--skip-check)")

    # ── 进程管理器 ──
    pm = ProcessManager()

    try:
        # ══════════════════════════════════════════════════════
        # 1. 启动 FastAPI 仪表盘服务
        # ══════════════════════════════════════════════════════
        print_header("🚀 启动 FastAPI 仪表盘服务")

        uvicorn_cmd = [
            sys.executable, "-m", "uvicorn",
            "server:app",
            "--host", args.host,
            "--port", str(args.port),
        ]
        if not args.no_reload:
            uvicorn_cmd.append("--reload")

        dashboard_proc = pm.spawn(
            uvicorn_cmd,
            cwd=DASHBOARD_DIR,
            label="仪表盘",
        )

        # ══════════════════════════════════════════════════════
        # 2. (可选) 启动实时管道
        # ══════════════════════════════════════════════════════
        pipeline_proc = None
        if args.with_pipeline:
            print_header("🔧 启动实时事件流管道")
            pipeline_cmd = build_pipeline_command(args)
            pipeline_proc = pm.spawn(
                pipeline_cmd,
                cwd=PIPELINE_DIR,
                label="管道",
            )

        # ══════════════════════════════════════════════════════
        # 3. 等待服务就绪
        # ══════════════════════════════════════════════════════
        print_header("⏳ 等待服务就绪")

        # 检查仪表盘进程是否已异常退出
        if dashboard_proc.poll() is not None:
            print_err(f"仪表盘进程异常退出! (返回码: {dashboard_proc.returncode})")
            print_err("请检查上方日志排查错误")
            pm.shutdown_all()
            sys.exit(1)

        checker = HealthChecker(args.port, max_wait=30.0, interval=0.5)
        if not checker.wait_until_ready():
            print_err("仪表盘服务启动超时, 终止启动")
            pm.shutdown_all()
            sys.exit(1)

        # ══════════════════════════════════════════════════════
        # 4. 自动打开浏览器
        # ══════════════════════════════════════════════════════
        frontend_url = f"http://127.0.0.1:{args.port}"

        if not args.no_browser:
            print()
            print_info(f"即将在默认浏览器中打开: {frontend_url}")
            if args.browser_delay > 0:
                print_info(f"等待 {args.browser_delay:.0f} 秒...")
                time.sleep(args.browser_delay)
            webbrowser.open(frontend_url)
            print_ok("浏览器已打开")

        # ══════════════════════════════════════════════════════
        # 5. 就绪汇总
        # ══════════════════════════════════════════════════════
        print_header("✅ 系统就绪")
        print(f"  {Colors.GREEN}仪表盘地址:{Colors.RESET}    {frontend_url}")
        print(f"  {Colors.GREEN}API 文档:{Colors.RESET}      {frontend_url}/docs")
        print(f"  {Colors.GREEN}健康检查:{Colors.RESET}     {frontend_url}/api/health")

        # LLM 状态
        llm_status = check_llm_api_key()
        if llm_status["active"]:
            print(f"  {Colors.GREEN}大模型状态:{Colors.RESET}    已就绪 ({llm_status['provider']})")
        else:
            print(f"  {Colors.YELLOW}大模型状态:{Colors.RESET}    已降级 (API Key 未配置, 使用内置规则库)")

        if args.with_pipeline:
            print(f"  {Colors.GREEN}实时管道:{Colors.RESET}     已启动 (模式: {args.pipeline_mode})")
            print(f"  {Colors.GREEN}管道输出:{Colors.RESET}     {ROOT_DIR / 'experiment_metrics.csv'}")
        print()
        print(f"  {Colors.YELLOW}按 Ctrl+C 停止所有服务{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}{'─' * 70}{Colors.RESET}")

        # ══════════════════════════════════════════════════════
        # 6. 主循环: 等待用户中断
        # ══════════════════════════════════════════════════════
        while True:
            # 检查子进程是否意外退出
            if dashboard_proc.poll() is not None:
                print()
                print_err(f"仪表盘进程意外退出! (返回码: {dashboard_proc.returncode})")
                break

            if pipeline_proc and pipeline_proc.poll() is not None:
                print()
                print_warn(f"管道进程已退出 (返回码: {pipeline_proc.returncode}), 仪表盘仍在运行")
                pipeline_proc = None  # 不再跟踪

            time.sleep(1)

    except KeyboardInterrupt:
        print()
        print(f"\n{Colors.YELLOW}收到中断信号 (Ctrl+C), 正在优雅退出...{Colors.RESET}")

    except Exception as e:
        print()
        print_err(f"发生未预期的异常: {e}")
        import traceback
        traceback.print_exc()

    finally:
        # ══════════════════════════════════════════════════════
        # 7. 优雅终止
        # ══════════════════════════════════════════════════════
        pm.shutdown_all()
        print()
        print_ok("系统已安全退出, 再见! 👋")
        print()


if __name__ == "__main__":
    main()
