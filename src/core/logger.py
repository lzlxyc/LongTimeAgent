import sys

from loguru import logger

from src.config import settings

# ==================== 日志初始化 ====================
logger.remove()

# 设置默认 extra，确保格式中 {extra[trace_id]} / {extra[task_id]} 始终有值
logger.configure(extra={"trace_id": "-", "task_id": "-"})

log_format = (
    "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
    "<level>{level: <8}</level> | "
    "<magenta>{extra[trace_id]}</magenta> | "
    "<blue>{extra[task_id]}</blue> | "
    "<cyan>{name}</cyan>:<cyan>{line}</cyan> | "
    "<level>{message}</level>"
)

# ==================== stdout 输出 ====================
logger.add(
    sys.stdout,
    format=log_format,
    level=settings.LOG_LEVEL.upper(),
)

# ==================== 文件输出（可选） ====================
# 策略说明：
#   - 通过环境变量 LOG_FILE 配置日志文件路径，为空则仅输出到 stdout
#   - 文件日志与 stdout 保持相同的格式和级别
#   - rotation="100 MB" 单文件达到 100MB 自动轮转
#   - retention="7 days" 保留最近 7 天的日志文件
if settings.LOG_FILE:
    logger.add(
        settings.LOG_FILE,
        format=log_format,
        level=settings.LOG_LEVEL.upper(),
        rotation="100 MB",
        retention="7 days",
        encoding="utf-8",
    )

__all__ = ["logger"]
