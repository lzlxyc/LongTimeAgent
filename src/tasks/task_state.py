"""
任务状态管理器

设计策略：
- 基于 Redis Hash 存储单任务全量状态，利用 hset/hget 原子性避免并发冲突
- 分级 TTL 策略：运行中任务用较长 TTL（防止小时级任务状态提前消失），
  终态任务用较短 TTL（及时释放 Redis 内存）
- 所有 Redis 写操作带指数退避重试，应对小时级任务中的网络抖动
- 取消采用标记+检测两步分离，避免状态提前进入终态导致 TTL 缩短
"""

import asyncio
import json

from redis.exceptions import ConnectionError as RedisConnError
from redis.exceptions import TimeoutError as RedisTimeoutError

from src.config import settings
from src.core.logger import logger
from src.tasks.redis_client import redis_base

# 任务状态常量
STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_SUCCESS = "success"
STATUS_FAILED = "failed"
STATUS_CANCELLED = "cancelled"

# ============ 状态写入重试配置 ============
# 应对小时级任务中的网络抖动：瞬时 ConnectionError / TimeoutError 不应误杀任务
_RETRY_EXCEPTIONS: tuple[type[BaseException], ...] = (RedisConnError, RedisTimeoutError, OSError)
_RETRY_TIMES: int = 3  # 最多 3 次
_RETRY_BASE_DELAY: float = 0.05  # 退避基数（秒）：50ms → 100ms → 200ms


async def _retry(op, *args, **kwargs):
    """
    对 Redis 操作 op(*args, **kwargs) 加指数退避重试（最多 _RETRY_TIMES 次）。

    仅捕获瞬时网络异常（连接断开 / 超时 / OSError），业务逻辑错误不会重试。
    重试期间所有 hset / hget / hgetall 操作天然幂等，不会产生副作用。

    :param op: redis-py 的绑定方法（如 client.hset）
    :param args: 位置参数
    :param kwargs: 关键字参数
    """
    last_exc: BaseException | None = None
    for attempt in range(_RETRY_TIMES):
        try:
            # 每次重新调用 op() 生成新 coroutine，避免已等待的协程被复用
            return await op(*args, **kwargs)
        except _RETRY_EXCEPTIONS as e:
            last_exc = e
            if attempt < _RETRY_TIMES - 1:
                logger.warning(f"Redis操作重试 {attempt + 1}/{_RETRY_TIMES}，异常: {e}")
                await asyncio.sleep(_RETRY_BASE_DELAY * (2**attempt))
    raise last_exc  # 3 次仍失败才向上抛，由调用方决定是否标记任务失败


class TaskStateManager:
    """任务状态管理器：基于 Redis Hash 存储任务进度、状态、取消标记"""

    @staticmethod
    def _key(task_id: str) -> str:
        return f"{settings.RUN_ENV}:task:state:{task_id}"

    async def init_task(self, task_id: str, user_ids: list[str], description: str):
        """
        初始化任务状态（提交时调用）。

        :param task_id: 任务唯一标识
        :param user_ids: 任务关联的用户 ID 列表（JSON 持久化）
        :param description: 任务的字符串描述信息
        """
        client = await redis_base.get_client()
        key = self._key(task_id)
        await _retry(
            client.hset,
            key,
            mapping={
                "status": STATUS_PENDING,
                "stage": "0",
                "stage_name": "",
                "progress": "0",
                "description": description,
                "user_ids": json.dumps(user_ids, ensure_ascii=False),
                "sub_progress": "{}",
                "cancel": "0",
                "error": "",
            },
        )
        await self.refresh_expire(task_id)

    async def update_progress(self, task_id: str, info: dict):
        """更新任务进度（Worker 回调中使用，小时级任务中调用频繁）"""
        client = await redis_base.get_client()
        await _retry(
            client.hset,
            self._key(task_id),
            mapping={
                "status": STATUS_RUNNING,
                "stage": str(info.get("stage", 0)),
                "stage_name": info.get("stage_name", ""),
                "progress": str(info.get("progress", 0)),
                "description": info.get("description", ""),
                "sub_progress": json.dumps(info.get("sub_progress", {}), ensure_ascii=False),
            },
        )
        await self.refresh_expire(task_id)

    async def set_finish(self, task_id: str, *, success: bool, error_msg: str = "", cancelled: bool = False):
        """标记任务完成 / 失败 / 已取消（终态三选一）"""
        client = await redis_base.get_client()
        if cancelled:
            status = STATUS_CANCELLED
        elif success:
            status = STATUS_SUCCESS
        else:
            status = STATUS_FAILED
        await _retry(
            client.hset,
            self._key(task_id),
            mapping={
                "status": status,
                "error": error_msg,
                "cancel": "1" if cancelled else "0",
            },
        )
        await self.refresh_expire(task_id)

    async def request_cancel(self, task_id: str):
        """
        设置取消标记（不改变 status）。

        由 API 取消接口调用：仅写 cancel=1，状态转换交由 Worker 在进度回调中检测后完成，
        避免任务仍在执行时 status 被提前标记为终态导致 TTL 缩短、状态 Hash 提前过期。
        """
        client = await redis_base.get_client()
        await _retry(client.hset, self._key(task_id), mapping={"cancel": "1"})
        await self.refresh_expire(task_id)

    async def is_cancelled(self, task_id: str) -> bool:
        """检查任务是否已被取消"""
        client = await redis_base.get_client()
        return await _retry(client.hget, self._key(task_id), "cancel") == "1"

    async def get_task_info(self, task_id: str) -> dict | None:
        """查询任务全量信息"""
        client = await redis_base.get_client()
        data = await _retry(client.hgetall, self._key(task_id))
        return data or None

    async def refresh_expire(self, task_id: str):
        """
        刷新任务状态 Hash 的过期时间。

        根据当前状态自动选择 TTL：
        - 运行中 / 待执行：较长 TTL，防止长耗时任务状态提前消失
        - 已完成 / 已取消 / 已失败：较短 TTL，及时释放 Redis 内存
        """
        client = await redis_base.get_client()
        key = self._key(task_id)
        status = await _retry(client.hget, key, "status") or STATUS_PENDING
        ttl = (
            settings.task_queue.STATE_FINISHED_EXPIRE_SEC
            if status in (STATUS_SUCCESS, STATUS_FAILED, STATUS_CANCELLED)
            else settings.task_queue.STATE_RUNNING_EXPIRE_SEC
        )
        await _retry(client.expire, key, ttl)


# 全局实例
task_state_mgr = TaskStateManager()
