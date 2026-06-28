from contextlib import asynccontextmanager

from fastapi import FastAPI

from src.core.logger import logger
from src.tasks.redis_client import redis_base


@asynccontextmanager
async def lifespan(app: FastAPI):
    """启动时初始化资源并验证 Redis 连接，关闭时释放连接"""
    # 启动时验证 Redis 连接可用
    try:
        client = await redis_base.get_client()
        await client.ping()
        logger.info("Redis 连接验证通过")
    except Exception as e:
        logger.error(f"Redis 连接验证失败: {e}")
        raise RuntimeError(f"Redis 连接不可用，API 服务无法启动: {e}") from e

    logger.info("API 服务已就绪")
    yield
    await redis_base.close()
    logger.info("API 服务已关闭")
