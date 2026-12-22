"""将运行日志写入项目根目录 log，文件滚动时最多保留十四份。"""
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import re
from threading import RLock

from server.core.result_code import ResultCode

LOG_DIRECTORY = Path(__file__).resolve().parents[2] / "log"
_lock = RLock()


class CodeFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        # 不修改原始记录，避免影响其他 handler 的输出。
        record = logging.makeLogRecord(record.__dict__.copy())
        message = record.getMessage().replace("\r", " ").replace("\n", " ")
        if not re.match(r"^\d+[：:]", message):
            code = 500 if record.levelno >= logging.ERROR else 400 if record.levelno >= logging.WARNING else 200
            message = f"{code}：{message}"
        record.msg, record.args = message, ()
        return super().format(record)


def configure_logging() -> None:
    with _lock:
        root = logging.getLogger()
        if not any(getattr(handler, "_avr_file", False) for handler in root.handlers):
            LOG_DIRECTORY.mkdir(parents=True, exist_ok=True)
            formatter = CodeFormatter("%(asctime)s %(levelname)-5s [%(name)s] %(message)s")
            handler = RotatingFileHandler(
                LOG_DIRECTORY / "python.log", maxBytes=10 * 1024 * 1024, backupCount=14, encoding="utf-8"
            )
            handler.setFormatter(formatter)
            handler._avr_file = True
            root.addHandler(handler)
            if not any(isinstance(item, logging.StreamHandler) and not isinstance(item, logging.FileHandler)
                       for item in root.handlers):
                console = logging.StreamHandler()
                console.setFormatter(formatter)
                root.addHandler(console)
        root.setLevel(logging.INFO)
        # Uvicorn 默认有独立 handler，统一交给 root，同时保留控制台输出。
        for name in ("uvicorn", "uvicorn.error"):
            logger = logging.getLogger(name)
            logger.handlers.clear()
            logger.propagate = True
        # 接口访问由 trace 中间件记录，避免默认 access 日志重复输出原始查询参数。
        access = logging.getLogger("uvicorn.access")
        access.handlers.clear()
        access.propagate = False
        access.disabled = True
        # HTTP 客户端的 INFO 日志含原始 URL；业务日志只记录安全的路由模板。
        logging.getLogger("httpx").setLevel(logging.WARNING)
        logging.getLogger("httpcore").setLevel(logging.WARNING)


def operation_log(logger: logging.Logger, result: ResultCode, detail: str = "") -> None:
    status = result.code // 100 if result.code >= 10000 else result.code
    level = logging.ERROR if status >= 500 else logging.WARNING if status >= 400 else logging.INFO
    detail = str(detail).replace("\r", " ").replace("\n", " ")
    logger.log(level, "%s：%s%s", result.code, result.message, f" | {detail}" if detail else "")
