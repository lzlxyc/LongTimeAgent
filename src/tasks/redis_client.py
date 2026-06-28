import redis.asyncio as aioredis

from src.config import settings
from src.core.logger import logger


class RedisBase:
    """全局 Redis 异步客户端管理器（懒加载单例）"""

    _client: aioredis.Redis | None = None

    @classmethod
    async def get_client(cls) -> aioredis.Redis:
        """获取 Redis 客户端，首次调用时建立连接池"""
        if cls._client is None:
            cfg = settings.redis
            cls._client = aioredis.Redis(
                host=cfg.HOST,
                port=cfg.PORT,
                db=cfg.DB,
                password=cfg.PASSWORD or None,
                decode_responses=cfg.DECODE_RESPONSES,
                protocol=cfg.PROTOCOL,
                # 连接保活：防止小时级任务中连接被中间设备 / 云 Redis idle timeout 静默断开
                socket_keepalive=cfg.SOCKET_KEEPALIVE,
                health_check_interval=cfg.HEALTH_CHECK_INTERVAL,
            )
            logger.info(
                f"Redis 连接已建立 -> {cfg.HOST}:{cfg.PORT}/{cfg.DB} "
                f"(keepalive={cfg.SOCKET_KEEPALIVE}, health_check={cfg.HEALTH_CHECK_INTERVAL}s)"
            )
        return cls._client

    @classmethod
    async def close(cls):
        """优雅关闭 Redis 连接"""
        if cls._client:
            await cls._client.aclose()
            cls._client = None
            logger.info("Redis 连接已关闭")


redis_base = RedisBase()
