import os
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

# ==================== 环境加载 ====================

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_DIR = PROJECT_ROOT / "envs"
RUN_ENV = os.getenv("RUN_ENV", "example").lower().strip()
ENV_FILE_PATH = ENV_DIR / f".env.{RUN_ENV}"


# ==================== Redis 连接配置 ====================
class RedisSettings(BaseSettings):
    """Redis 连接参数，通过 REDIS_ 前缀映射环境变量"""

    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE_PATH),
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
        env_prefix="REDIS_",
    )
    HOST: str = "127.0.0.1"
    PORT: int = 6379
    DB: int = 0
    PASSWORD: str = ""
    DECODE_RESPONSES: bool = True
    PROTOCOL: int = 2
    # 连接保活参数：解决小时级长耗时任务中的网络抖动 / 中间设备超时断开问题
    SOCKET_KEEPALIVE: bool = True  # 启用 TCP 层 keepalive，应对负载均衡 / NAT 超时
    HEALTH_CHECK_INTERVAL: int = 30  # redis-py 自动 PING 探测间隔（秒），0 为禁用


# ==================== 任务队列配置 ====================
class TaskQueueSettings(BaseSettings):
    """Redis Stream 队列参数，通过 TASK_QUEUE_ 前缀映射环境变量"""

    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE_PATH),
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
        env_prefix="TASK_QUEUE_",
    )
    STREAM_KEY: str = f"{RUN_ENV}:task:stream"  # Stream 队列名称
    CONSUMER_GROUP: str = f"{RUN_ENV}:task:group"  # 消费者组名称
    PENDING_TIMEOUT_MS: int = 60 * 1000  # 消息超时阈值（毫秒），超时视为 Worker 宕机
    RECLAIM_INTERVAL_SEC: int = 10  # 回收检查周期（秒）
    BATCH_SIZE: int = 1  # 正常消费单次拉取数量（设为 1 保证多协程间公平调度）
    RECLAIM_BATCH_SIZE: int = 100  # 回收协程单次查询 pending 消息数（需足够大以一次性发现所有超时消息）
    BLOCK_MS: int = 2 * 1000  # 阻塞等待时间（毫秒）
    CONCURRENCY: int = 4  # 每个 Worker 实例的并发协程数
    STREAM_MAXLEN: int = 10000  # Stream 最大长度（超出自动裁剪旧消息）
    STATE_RUNNING_EXPIRE_SEC: int = 3 * 24 * 60 * 60  # 运行中 / 待执行状态过期时间（秒）：3 天
    STATE_FINISHED_EXPIRE_SEC: int = 1 * 24 * 60 * 60  # 已完成 / 已取消 / 已失败状态过期时间（秒）：1 天
    TASK_EXPIRE_SEC: int = 3 * 24 * 60 * 60  # 任务排队最大存活时间（秒），超期自动放弃
    STREAM_EXPIRE_SEC: int = 7 * 24 * 60 * 60  # Stream key 过期时间（秒），服务停用后自动清理
    TASK_EXEC_TIMEOUT: int = 5 * 60 * 60  # 单任务业务执行超时时间（秒）：默认 5 小时


# ==================== 配置主类 ====================
class Settings(BaseSettings):
    """应用配置聚合入口"""

    RUN_ENV: str = RUN_ENV
    LOG_LEVEL: str = "INFO"  # 日志级别，支持 DEBUG/INFO/WARNING/ERROR
    LOG_FILE: str = ""  # 日志文件路径，为空则仅输出到 stdout；非空时额外写入文件
    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE_PATH),
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
    )
    redis: RedisSettings = RedisSettings()
    task_queue: TaskQueueSettings = TaskQueueSettings()


# 全局单例
settings = Settings()
