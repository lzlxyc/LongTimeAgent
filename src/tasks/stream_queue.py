"""
Redis Stream 任务队列

选择 Redis Streams 而非 List/Pub-Sub 的核心原因：
1. 消费者组机制保证每条消息只被一个 Worker 处理，天然支持多实例水平扩展
2. Pending 列表 + XCLAIM 实现宕机自动回收，避免任务丢失
3. 消息持久化 + ACK 语义确保“至少一次”投递，配合业务幂等实现“恰好一次”效果
4. MAXLEN 近似裁剪 + TTL 过期双重机制防止历史消息堆积占用内存
"""

import time

from src.config import settings
from src.core.logger import logger
from src.tasks.redis_client import redis_base


class RedisStreamQueue:
    """基于 Redis Streams 的任务消息队列，支持消费者组、消息 ACK、宕机回收"""

    def __init__(self):
        self._cfg = settings.task_queue
        self.stream_key = self._cfg.STREAM_KEY
        self.group_name = self._cfg.CONSUMER_GROUP

    async def init_consumer_group(self):
        """初始化消费者组（幂等操作，已存在则跳过）并设置 Stream key TTL"""
        client = await redis_base.get_client()
        try:
            await client.xgroup_create(
                name=self.stream_key,
                groupname=self.group_name,
                id="0",
                mkstream=True,
            )
            logger.info(f"消费者组 [{self.group_name}] 创建成功")
        except Exception as e:
            if "BUSYGROUP" in str(e):
                logger.info(f"消费者组 [{self.group_name}] 已存在")
            else:
                raise
        # 初始化时即设置 Stream key TTL，服务停用后自动清理
        await client.expire(self.stream_key, self._cfg.STREAM_EXPIRE_SEC)

    async def produce(self, task_id: str, payload: dict) -> str:
        """生产任务到 Stream，返回消息 ID"""
        client = await redis_base.get_client()
        msg_id = await client.xadd(
            name=self.stream_key,
            fields={"task_id": task_id, "created_at": str(time.time()), **payload},
            maxlen=self._cfg.STREAM_MAXLEN,
            approximate=True,  # 近似裁剪，性能更优
        )
        logger.info(f"任务 {task_id} 入队，消息 ID: {msg_id}")
        return msg_id

    async def consume(self, consumer_name: str) -> list[tuple[str, str, dict]]:
        """
        阻塞消费新任务
        返回: [(msg_id, task_id, payload), ...]
        """
        client = await redis_base.get_client()
        res = await client.xreadgroup(
            groupname=self.group_name,
            consumername=consumer_name,
            streams={self.stream_key: ">"},
            count=self._cfg.BATCH_SIZE,
            block=self._cfg.BLOCK_MS,
        )
        if not res:
            return []
        tasks = []
        for _, msg_list in res:
            for msg_id, fields in msg_list:
                task_id = fields.pop("task_id")
                tasks.append((msg_id, task_id, fields))
        return tasks

    async def ack(self, msg_id: str):
        """确认消息已处理完成"""
        client = await redis_base.get_client()
        await client.xack(self.stream_key, self.group_name, msg_id)

    async def trim(self) -> int:
        """主动裁剪 Stream 至 STREAM_MAXLEN，清理已 ACK 的历史消息，防止内存堆积；同时刷新 Stream key TTL"""
        client = await redis_base.get_client()
        deleted = await client.xtrim(
            name=self.stream_key,
            maxlen=self._cfg.STREAM_MAXLEN,
            approximate=True,
        )
        if deleted:
            logger.info(f"Stream 裁剪清理 {deleted} 条历史消息")
        # 服务活跃期间持续刷新 Stream key TTL，停用后自动过期清理
        await client.expire(self.stream_key, self._cfg.STREAM_EXPIRE_SEC)
        return deleted

    async def reclaim_pending(self, consumer_name: str) -> list[tuple[str, str, dict]]:
        """
        回收超时未 ACK 的 pending 消息（Worker 宕机容错）
        将超时消息转移给当前消费者并返回
        """
        client = await redis_base.get_client()
        pending = await client.xpending_range(
            name=self.stream_key,
            groupname=self.group_name,
            min="-",
            max="+",
            count=self._cfg.RECLAIM_BATCH_SIZE,
        )
        if not pending:
            return []

        reclaimed: list[tuple[str, str, dict]] = []
        for p in pending:
            if p["time_since_delivered"] <= self._cfg.PENDING_TIMEOUT_MS:
                continue
            msg_id = p["message_id"]
            # 转移消息所有权给当前消费者
            claimed = await client.xclaim(
                name=self.stream_key,
                groupname=self.group_name,
                consumername=consumer_name,
                min_idle_time=self._cfg.PENDING_TIMEOUT_MS,
                message_ids=[msg_id],
            )
            for cid, fields in claimed:
                task_id = fields.pop("task_id", "")
                if task_id:
                    reclaimed.append((cid, task_id, fields))
                    logger.warning(f"回收超时消息 {msg_id} -> {consumer_name}")
        return reclaimed


# 全局队列实例
stream_queue = RedisStreamQueue()
