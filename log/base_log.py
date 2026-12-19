"""业务日志底座（单共享非阻塞写队列 + 按 logger 名路由到各自的文件）。

历史实现是「每个用途一个 sink」：``UserMap`` 里 20+ 个 logger 各自调用
``logger.add(..., enqueue=True, rotation="10MB", compression="zip")``，
每个 sink 都会起一条 loguru-writer 线程 + 一个 ``multiprocessing.SimpleQueue``。
线上 ``event=event_loop_stall`` 的栈直接停在 ``bapi_log.warning → loguru emit →
multiprocessing.Queue.put → connection._send_bytes``：日志写线程被压缩 / 保留清理
占住时管道写满，事件循环里的日志调用会被同步阻塞数秒。

本模块改成：

1. **一个共享 handler + 一条写线程**：所有文件 logger 都绑定 ``user=<UserMap.value>``，
   唯一的 sink 在调用线程里只做一次 ``queue.put_nowait``（纯内存，不会阻塞事件循环），
   按 ``user`` 路由到 ``error_<user>_log.log``，文件名 / 行格式 / 级别与历史完全一致；
2. **rotation 只切文件**：达到 ``LOG_FILE__ROTATION_BYTES``（默认 10MB）时只做
   close + rename + 重开，压缩任务丢给独立的低优先级维护线程；
3. **compression / retention 移出写线程**：维护线程分块压缩 rotated ``.log`` 为
   ``.zip``（每块 ``sleep`` 让出 GIL），并按 ``LOG_FILE__RETENTION_DAYS``（默认 15 天）
   清理已轮转的旧归档；
4. **stdout sink 同样非阻塞**：入口统一调用 :func:`add_stdout_sink`，
   不再在事件循环里同步写 ``sys.stdout``。

所有新增行为可用环境变量覆盖（此处不走 ``CONFIG.settings``：``base_log`` 在 CONFIG
的导入链里，读取 ``os.environ`` 可避免循环依赖；默认值与历史行为对齐）：

- ``LOG_FILE__PATH``：日志目录（默认 ``be-bilibili-crawler/scripts/log``）
- ``LOG_FILE__ROTATION_BYTES``：单文件轮转阈值（默认 ``10485760`` = 10MB）
- ``LOG_FILE__RETENTION_DAYS``：归档保留天数（默认 ``15``）
- ``LOG_FILE__COMPRESSION``：压缩格式（默认 ``zip``；``none`` / 空串关闭压缩）
- ``LOG_FILE__QUEUE_MAX_SIZE``：共享队列上限（默认 ``20000``，满了丢弃并计数）
- ``LOG_FILE__MAINTENANCE_INTERVAL_SECONDS``：维护线程清理间隔（默认 ``300``）
"""

from __future__ import annotations

import atexit
import os
import queue
import re
import sys
import threading
import time
import zipfile
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from bili_common.core import StrEnumAutoDoc
from loguru import logger

if TYPE_CHECKING:
    from loguru import Logger


class UserMap(StrEnumAutoDoc):
    samsclub_logger = "samsclub_logger"
    httpx = "httpx"
    background_task = "background_task"
    live_monitor_logger = "live_monitor_logger"
    request_with_proxy_logger = "request_with_proxy_logger"
    pushme_logger = "pushme"
    reserve_lot_logger = "预约抽奖"
    official_lot_logger = "官方抽奖"
    topic_lot_logger = "话题抽奖"

    Voucher352_logger = "Voucher352_logger"
    get_rm_following_list_logger = "获取取关对象列表日志"
    bapi_log = "BAPI日志"
    fastapi = "fastapi"
    MQ_logger = "MQ_logger"
    redis_logger = "redis_logger"
    get_others_lot_logger = "get_others_lot_logger"
    MysqlProxy = "MysqlProxy"

    BiliGrpcClient_logger = "BiliGrpcClient_logger"
    BiliGrpcUtils_logger = "BiliGrpcUtils_logger"
    BiliGrpcApi_logger = "BiliGrpcApi_logger"

    zhihu_api_logger = "zhihu_api_logger"
    toutiao_api_logger = "toutiao_api_logger"
    ipv6_monitor_logger = "ipv6_monitor_logger"
    activeExclimbWuzhi_logger = "激活cookie日志"

    milvus_db_logger = "milvus_db_logger"


# ---------------------------------------------------------------------- 环境配置
def _env_str(name: str, default: str) -> str:
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env_str(name, str(default)))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(_env_str(name, str(default)))
    except ValueError:
        return default


_DEFAULT_LOG_DIR = os.path.abspath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "../scripts/log")
)

LOG_DIR = _env_str("LOG_FILE__PATH", _DEFAULT_LOG_DIR)
LOG_ROTATION_BYTES = max(1024, _env_int("LOG_FILE__ROTATION_BYTES", 10 * 1024 * 1024))
LOG_RETENTION_DAYS = max(0.0, _env_float("LOG_FILE__RETENTION_DAYS", 15.0))
LOG_COMPRESSION = _env_str("LOG_FILE__COMPRESSION", "zip").strip().lower()
if LOG_COMPRESSION in {"none", "off", "false", "0"}:
    LOG_COMPRESSION = ""
LOG_QUEUE_MAX_SIZE = max(100, _env_int("LOG_FILE__QUEUE_MAX_SIZE", 20000))
LOG_MAINTENANCE_INTERVAL_SECONDS = max(
    5.0, _env_float("LOG_FILE__MAINTENANCE_INTERVAL_SECONDS", 300.0)
)
#: 单次从队列取出的最大条数：批量写入后再统一 flush，减少 syscall
_WRITER_BATCH_SIZE = 256
#: 压缩时每次读取 / 写入的块大小；块间让出 GIL，避免长时间占住事件循环
_COMPRESS_CHUNK_BYTES = 256 * 1024
_COMPRESS_YIELD_SECONDS = 0.01
_STDOUT_TARGET = "__stdout__"
#: 轮转文件名格式与 loguru 的 generate_rename_path 一致：
#: error_<name>_log.<YYYY-MM-DD_HH-MM-SS_ffffff>[.<counter>].log[.zip]
_ROTATED_FILE_RE = re.compile(
    r"^error_.+_log\.\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}_\d{6}"
    r"(?:\.\d+)?\.log(?:\.zip)?$"
)
_USER_TARGETS: frozenset[str] = frozenset(user.value for user in UserMap)


def log_file_name(user: str) -> str:
    """logger 用途 → 文件名（保持历史命名：``error_<value>_log.log``）。"""
    return f"error_{user}_log.log"


class _OpenLogFile:
    __slots__ = ("path", "handle", "size")

    def __init__(self, path: str) -> None:
        self.path = path
        self.handle = open(path, "ab", buffering=0)
        try:
            self.size = os.path.getsize(path)
        except OSError:
            self.size = 0

    def close(self) -> None:
        try:
            self.handle.close()
        except OSError:
            pass


class LogFileWriter:
    """共享的非阻塞日志写线程。

    - 调用线程只 ``put_nowait``，永不阻塞在磁盘 / 管道 I/O 上；
    - 队列满时丢日志并累计 ``dropped``，避免用背压反过来卡事件循环；
    - 单线程按 ``target`` 维护文件句柄，rotation 只做 close+rename+reopen；
    - 独立维护线程负责压缩与 retention 清理（低优先级、分块让出 GIL）。
    """

    def __init__(
        self,
        log_dir: str,
        *,
        rotation_bytes: int = LOG_ROTATION_BYTES,
        retention_days: float = LOG_RETENTION_DAYS,
        compression: str = LOG_COMPRESSION,
        max_queue_size: int = LOG_QUEUE_MAX_SIZE,
        maintenance_interval: float = LOG_MAINTENANCE_INTERVAL_SECONDS,
    ) -> None:
        self.log_dir = os.path.abspath(log_dir)
        self.rotation_bytes = max(1024, int(rotation_bytes))
        self.retention_days = max(0.0, float(retention_days))
        self.compression = (compression or "").strip().lower()
        self.maintenance_interval = max(5.0, float(maintenance_interval))
        self._queue: queue.Queue[tuple[str, str]] = queue.Queue(
            maxsize=max(100, int(max_queue_size))
        )
        self._rotated: queue.Queue[str] = queue.Queue()
        self._dropped = 0
        self._reported_dropped = 0
        self._dropped_lock = threading.Lock()
        self._open_files: dict[str, _OpenLogFile] = {}
        self._dirty: set[str] = set()
        self._start_lock = threading.Lock()
        self._started = False
        self._closed = False
        self._writer_thread: threading.Thread | None = None
        self._maintenance_thread: threading.Thread | None = None

    # ------------------------------------------------------------------ 生命周期
    def start(self) -> None:
        if self._started:
            return
        with self._start_lock:
            if self._started:
                return
            os.makedirs(self.log_dir, exist_ok=True)
            writer = threading.Thread(
                target=self._writer_loop,
                name="log-file-writer",
                daemon=True,
            )
            maintenance = threading.Thread(
                target=self._maintenance_loop,
                name="log-file-maintenance",
                daemon=True,
            )
            self._writer_thread = writer
            self._maintenance_thread = maintenance
            writer.start()
            maintenance.start()
            self._started = True

    def write(self, target: str, text: str) -> None:
        """非阻塞入队：调用线程只碰内存队列，队列满直接丢弃并累计计数。

        注意：这里绝不做任何同步 I/O（包括写丢弃告警）——丢弃标记由写线程
        :meth:`_report_dropped_if_needed` 异步落盘，保证事件循环不被日志反压。
        """
        self.start()
        try:
            self._queue.put_nowait((target, text))
        except queue.Full:
            with self._dropped_lock:
                self._dropped += 1

    def flush(self, timeout: float = 2.0) -> bool:
        """等待队列中的日志全部落盘（单测 / 退出时用，事件循环热路径不要调）。"""
        if not self._started:
            return True
        deadline = time.monotonic() + max(0.0, timeout)
        with self._queue.all_tasks_done:
            while self._queue.unfinished_tasks:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._queue.all_tasks_done.wait(remaining)
        return True

    def close(self, timeout: float = 2.0) -> None:
        if self._closed:
            return
        if self._started:
            # 先等写线程把队列里的日志落盘，再置关闭标记（否则写线程可能提前退出丢尾部日志）
            self.flush(timeout)
        self._closed = True
        if not self._started:
            return
        for state in list(self._open_files.values()):
            state.close()
        self._open_files.clear()

    @property
    def dropped(self) -> int:
        with self._dropped_lock:
            return self._dropped

    # ------------------------------------------------------------------ 写线程
    def _writer_loop(self) -> None:
        while not self._closed:
            try:
                first = self._queue.get(timeout=0.5)
            except queue.Empty:
                self._flush_dirty()
                self._report_dropped_if_needed()
                continue
            batch = [first]
            while len(batch) < _WRITER_BATCH_SIZE:
                try:
                    batch.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            try:
                for target, text in batch:
                    self._write_one(target, text)
                self._flush_dirty()
            except Exception as exc:  # noqa: BLE001 写线程不能因为单条坏日志退出
                self._write_emergency_line(
                    _STDOUT_TARGET, f"log writer error: {type(exc).__name__}: {exc}"
                )
            finally:
                for _ in batch:
                    try:
                        self._queue.task_done()
                    except ValueError:
                        pass
                self._report_dropped_if_needed()

    def _report_dropped_if_needed(self) -> None:
        """由写线程异步落盘「队列满丢弃」标记（调用线程只做 put_nowait）。"""
        with self._dropped_lock:
            dropped = self._dropped
        if dropped <= self._reported_dropped:
            return
        self._reported_dropped = dropped
        self._write_emergency_line(log_file_name(UserMap.fastapi.value), dropped)

    def _write_one(self, target: str, text: str) -> None:
        if target == _STDOUT_TARGET:
            self._write_builtin_stream(sys.stdout, text)
            return
        state = self._open_files.get(target)
        if state is None:
            path = os.path.join(self.log_dir, target)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            state = _OpenLogFile(path)
            self._open_files[target] = state
        data = text.encode("utf-8", errors="replace")
        if state.size > 0 and state.size + len(data) > self.rotation_bytes:
            self._rotate(target, state)
            state = self._open_files.get(target)
            if state is None:
                path = os.path.join(self.log_dir, target)
                state = _OpenLogFile(path)
                self._open_files[target] = state
        state.handle.write(data)
        state.size += len(data)
        self._dirty.add(target)

    @staticmethod
    def _write_builtin_stream(stream, text: str) -> None:
        if stream is None:
            return
        try:
            stream.write(text)
            stream.flush()
        except Exception:
            pass

    def _flush_dirty(self) -> None:
        for target in list(self._dirty):
            state = self._open_files.get(target)
            if state is not None:
                try:
                    state.handle.flush()
                except OSError:
                    pass
        self._dirty.clear()

    def _rotate(self, target: str, state: _OpenLogFile) -> None:
        old_path = state.path
        state.close()
        root, ext = os.path.splitext(old_path)
        stamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S_%f")
        new_path = f"{root}.{stamp}{ext}"
        counter = 1
        while os.path.exists(new_path):
            new_path = f"{root}.{stamp}.{counter}{ext}"
            counter += 1
        try:
            os.rename(old_path, new_path)
        except OSError:
            # 重命名失败不丢日志：重新以追加方式打开原文件继续写
            self._open_files[target] = _OpenLogFile(old_path)
            return
        self._open_files.pop(target, None)
        self._rotated.put_nowait(new_path)

    def _write_emergency_line(self, target: str, dropped: int) -> None:
        """队列打满时写一行兜底标记（只写目标文件 / stderr，不经过队列）。"""
        line = (
            f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]} | WARNING  | "
            f"log.base_log:write:0 - event=log_queue_dropped dropped={dropped} "
            f"（日志队列已满，部分日志被丢弃；请检查磁盘 / 日志量）\n"
        )
        if target == _STDOUT_TARGET:
            self._write_builtin_stream(sys.stderr, line)
            return
        try:
            path = os.path.join(self.log_dir, target)
            with open(path, "ab", buffering=0) as handle:
                handle.write(line.encode("utf-8", errors="replace"))
        except OSError:
            self._write_builtin_stream(sys.stderr, line)

    # ------------------------------------------------------------------ 维护线程
    def _maintenance_loop(self) -> None:
        last_cleanup = 0.0
        try:
            self._compress_existing_rotated()
            self._cleanup_retention()
            last_cleanup = time.monotonic()
        except Exception:
            pass
        while not self._closed:
            try:
                path = self._rotated.get(timeout=self.maintenance_interval)
            except queue.Empty:
                path = None
            if path is not None:
                try:
                    self._compress_file(path)
                except Exception:
                    pass
                finally:
                    try:
                        self._rotated.task_done()
                    except ValueError:
                        pass
            now = time.monotonic()
            if now - last_cleanup >= self.maintenance_interval:
                try:
                    self._cleanup_retention()
                except Exception:
                    pass
                last_cleanup = now

    def _compress_existing_rotated(self) -> None:
        if not self.compression:
            return
        try:
            entries = sorted(os.scandir(self.log_dir), key=lambda e: e.name)
        except OSError:
            return
        for entry in entries:
            if entry.is_file() and _ROTATED_FILE_RE.match(entry.name):
                if entry.name.endswith(".log"):
                    self._compress_file(entry.path)

    def _compress_file(self, path: str) -> None:
        if self.compression != "zip" or not path.endswith(".log"):
            return
        if not os.path.isfile(path):
            return
        out_path = f"{path}.zip"
        if os.path.exists(out_path):
            root, ext = os.path.splitext(out_path)
            counter = 1
            while os.path.exists(f"{root}.{counter}{ext}"):
                counter += 1
            out_path = f"{root}.{counter}{ext}"
        tmp_path = f"{out_path}.tmp-{os.getpid()}"
        try:
            with zipfile.ZipFile(
                tmp_path, "w", compression=zipfile.ZIP_DEFLATED
            ) as archive:
                with open(path, "rb") as source:
                    with archive.open(os.path.basename(path), "w") as target:
                        while True:
                            chunk = source.read(_COMPRESS_CHUNK_BYTES)
                            if not chunk:
                                break
                            target.write(chunk)
                            # 压缩块之间让出 GIL，低优先级完成，避免形成新的事件循环停顿
                            time.sleep(_COMPRESS_YIELD_SECONDS)
            os.replace(tmp_path, out_path)
            os.remove(path)
        except Exception:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass

    def _cleanup_retention(self) -> None:
        if self.retention_days <= 0:
            return
        cutoff = time.time() - self.retention_days * 86400
        try:
            entries = list(os.scandir(self.log_dir))
        except OSError:
            return
        for entry in entries:
            if not entry.is_file() or not _ROTATED_FILE_RE.match(entry.name):
                continue
            try:
                if entry.stat(follow_symlinks=False).st_mtime <= cutoff:
                    os.remove(entry.path)
            except OSError:
                continue


#: 进程级共享写线程（所有文件 logger + 入口 stdout sink 共用）
_LOG_FILE_WRITER = LogFileWriter(
    LOG_DIR,
    rotation_bytes=LOG_ROTATION_BYTES,
    retention_days=LOG_RETENTION_DAYS,
    compression=LOG_COMPRESSION,
    max_queue_size=LOG_QUEUE_MAX_SIZE,
    maintenance_interval=LOG_MAINTENANCE_INTERVAL_SECONDS,
)
_LOG_FILE_WRITER.start()


class _FileSink:
    """loguru 的 callable sink：唯一职责是把格式化后的行非阻塞交给共享写线程。

    接收的是 loguru 的 ``Message``（str 子类，携带 ``.record``），按
    ``extra["user"]`` 路由到对应文件；格式化 / 堆栈 / 异常格式仍由 loguru 负责，
    所以日志行格式与历史完全一致。
    """

    def write(self, message) -> None:  # noqa: ANN001 loguru 回调签名
        record = getattr(message, "record", None)
        if record is None:
            return
        user = record.get("extra", {}).get("user")
        if user not in _USER_TARGETS:
            return
        _LOG_FILE_WRITER.write(log_file_name(str(user)), str(message))

    def stop(self) -> None:
        return None


class _StdoutSink:
    """非阻塞的 stdout sink：入口使用，避免事件循环同步写管道。"""

    def write(self, message) -> None:  # noqa: ANN001 loguru 回调签名
        _LOG_FILE_WRITER.write(_STDOUT_TARGET, str(message))

    def stop(self) -> None:
        return None


_FILE_SINK = _FileSink()
_STDOUT_SINK = _StdoutSink()
_STDOUT_HANDLER_IDS: list[int] = []
_HANDLER_LOCK = threading.Lock()


def _accept_file_record(record) -> bool:  # noqa: ANN001 loguru filter 签名
    return record.get("extra", {}).get("user") in _USER_TARGETS


# 唯一文件 handler：所有文件 logger 共用一条队列 / 一个写线程 / 一次 filter 判定。
_HANDLER_ID = logger.add(
    _FILE_SINK,
    level="WARNING",
    # enqueue 交给本模块自己的非阻塞写线程（不用 loguru 的 multiprocessing 管道队列，
    # 避免写线程慢时 SimpleQueue.put 在事件循环里阻塞）
    enqueue=False,
    # 关闭变量注解式堆栈：业务日志文件只需要「调用链 + 异常」，
    # 且 diagnose 会把局部变量值（可能含 cookie/密码）写进日志文件。
    backtrace=False,
    diagnose=False,
    filter=_accept_file_record,
)


def add_stdout_sink(*, level: str = "WARNING", colorize: bool = True) -> int:
    """注册非阻塞 stdout sink（替代各入口的 ``logger.add(sink=sys.stdout, ...)``）。

    重复调用会复用同一个 handler（入口里 CONFIG / 日志配置被多次触发的场景），
    避免同一行 stdout 日志重复输出。
    """
    with _HANDLER_LOCK:
        if _STDOUT_HANDLER_IDS:
            return _STDOUT_HANDLER_IDS[0]
        handler_id = logger.add(
            _STDOUT_SINK,
            level=level,
            colorize=colorize,
            backtrace=False,
            diagnose=False,
        )
        _STDOUT_HANDLER_IDS.append(handler_id)
        return handler_id


def create_logger(user: UserMap) -> "Logger":
    """返回绑定到指定用途文件的 logger（所有用途共享同一个非阻塞文件 handler）。"""
    return logger.opt(lazy=True).bind(user=user.value)


def _shutdown_log_writer() -> None:
    try:
        _LOG_FILE_WRITER.close(timeout=1.0)
    except Exception:
        pass


atexit.register(_shutdown_log_writer)


sql_log: "Logger" = create_logger(UserMap.MysqlProxy)
myfastapi_logger: "Logger" = create_logger(UserMap.fastapi)
MQ_logger: "Logger" = create_logger(UserMap.MQ_logger)
redis_logger: "Logger" = create_logger(UserMap.redis_logger)
get_others_lot_logger: "Logger" = create_logger(UserMap.get_others_lot_logger)

BiliGrpcClient_logger: "Logger" = create_logger(UserMap.BiliGrpcClient_logger)
BiliGrpcApi_logger: "Logger" = create_logger(UserMap.BiliGrpcApi_logger)
BiliGrpcUtils_logger: "Logger" = create_logger(UserMap.BiliGrpcUtils_logger)

zhihu_api_logger: "Logger" = create_logger(UserMap.zhihu_api_logger)
toutiao_api_logger: "Logger" = create_logger(UserMap.toutiao_api_logger)
ipv6_monitor_logger: "Logger" = create_logger(UserMap.ipv6_monitor_logger)
live_monitor_logger: "Logger" = create_logger(UserMap.live_monitor_logger)
bapi_log: "Logger" = create_logger(UserMap.bapi_log)
activeExclimbWuzhi_logger: "Logger" = create_logger(UserMap.activeExclimbWuzhi_logger)
get_rm_following_list_logger: "Logger" = create_logger(
    UserMap.get_rm_following_list_logger
)
Voucher352_logger: "Logger" = create_logger(UserMap.Voucher352_logger)

topic_lot_logger: "Logger" = create_logger(UserMap.topic_lot_logger)
official_lot_logger: "Logger" = create_logger(UserMap.official_lot_logger)
reserve_lot_logger: "Logger" = create_logger(UserMap.reserve_lot_logger)
milvus_db_logger: "Logger" = create_logger(UserMap.milvus_db_logger)
sams_club_logger: "Logger" = create_logger(UserMap.samsclub_logger)

pushme_logger: "Logger" = create_logger(UserMap.pushme_logger)
request_with_proxy_logger: "Logger" = create_logger(UserMap.request_with_proxy_logger)
background_task_logger: "Logger" = create_logger(UserMap.background_task)

httpx_logger: "Logger" = create_logger(UserMap.httpx)

__all__ = [
    "LOG_DIR",
    "LogFileWriter",
    "UserMap",
    "add_stdout_sink",
    "create_logger",
    "log_file_name",
    "sql_log",
    "myfastapi_logger",
    "MQ_logger",
    "redis_logger",
    "get_others_lot_logger",
    "BiliGrpcClient_logger",
    "BiliGrpcApi_logger",
    "BiliGrpcUtils_logger",
    "zhihu_api_logger",
    "toutiao_api_logger",
    "ipv6_monitor_logger",
    "live_monitor_logger",
    "bapi_log",
    "activeExclimbWuzhi_logger",
    "get_rm_following_list_logger",
    "Voucher352_logger",
    "topic_lot_logger",
    "official_lot_logger",
    "reserve_lot_logger",
    "milvus_db_logger",
    "sams_club_logger",
    "pushme_logger",
    "request_with_proxy_logger",
    "background_task_logger",
    "httpx_logger",
]
