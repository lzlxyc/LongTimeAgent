"""
Worker 服务入口：启动 Redis Stream 消费者协程组，不启动 HTTP 服务
启动方式：
    uv run worker
    python -m src.worker_api
"""

import asyncio
import signal

from src.core.logger import logger
from src.tasks.redis_client import redis_base
from src.tasks.task_worker import TaskWorker


async def _amain():
    """Worker 异步主入口"""
    logger.info("Worker 服务启动中...")

    stop_event = asyncio.Event()

    # 注册退出信号
    def _shutdown():
        if not stop_event.is_set():
            logger.info("收到退出信号，准备关闭...")
            stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown)
        except (ValueError, NotImplementedError):
            # Windows 不支持 add_signal_handler，用备用方案
            signal.signal(sig, lambda *_: _shutdown())

    # 启动 Worker 并阻塞等待退出
    worker = TaskWorker(stop_event)
    await worker.start()

    # 优雅关闭 Redis 连接
    await redis_base.close()
    logger.info("Worker 服务已关闭")


def main():
    """console_scripts 同步入口"""
    try:
        asyncio.run(_amain())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
