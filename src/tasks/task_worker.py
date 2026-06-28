"""
Worker 并发消费引擎

设计要点：
- 封装为 TaskWorker 类，管理消费者协程组的完整生命周期
- 每个实例启动 N 个消费者协程 + 1 个超时回收协程
- 通过 asyncio.Event 实现优雅退出，确保正在执行的任务不被中断
- 所有协程共享同一 Redis 连接池，资源利用高效
"""

import asyncio
import json
import time
import uuid

from src.business.analyze_task import analyze_business_task
from src.config import settings
from src.core.logger import logger
from src.tasks.redis_client import redis_base
from src.tasks.stream_queue import stream_queue
from src.tasks.task_state import (
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_SUCCESS,
    task_state_mgr,
)


class TaskWorker:
    """
    任务消费者引擎

    基于协程并发模型而非多进程，原因：
    - 小时级任务主要瓶颈在 IO（网络调用、Redis 读写），协程即可充分利用等待时间
    - 共享进程内存和连接池，资源开销远低于多进程
    - 通过 asyncio.Event 信号实现优雅停机，正在执行的任务不会被强制中断

    使用方式：
        worker = TaskWorker(stop_event)
        await worker.start()  # 阻塞直到 stop_event 被设置
    """

    def __init__(self, stop_event: asyncio.Event):
        self._stop = stop_event
        self._instance_id = uuid.uuid4().hex[:8]
        self._concurrency = settings.task_queue.CONCURRENCY
        self._reclaim_interval = settings.task_queue.RECLAIM_INTERVAL_SEC
        self._task_expire_sec = settings.task_queue.TASK_EXPIRE_SEC

    # ======================== 公开方法 ========================

    async def start(self):
        """启动所有协程并阻塞等待退出信号"""
        await stream_queue.init_consumer_group()

        # 启动即主动 PING 一次，避免业务执行中才暴露连接问题
        client = await redis_base.get_client()
        await client.ping()
        logger.info("Redis 健康检查通过")

        tasks: list[asyncio.Task] = []

        # 启动消费者协程
        for i in range(self._concurrency):
            name = f"consumer-{self._instance_id}-{i}"
            tasks.append(asyncio.create_task(self._consumer_loop(name), name=name))

        # 启动回收协程
        reclaim_name = f"reclaimer-{self._instance_id}"
        tasks.append(asyncio.create_task(self._reclaim_loop(reclaim_name), name=reclaim_name))

        logger.info(f"Worker 已启动 {self._concurrency} 个消费者 + 1 个回收协程")

        # 等待所有协程完成（收到 stop 信号后自然退出）
        await asyncio.gather(*tasks, return_exceptions=True)
        logger.info("所有 Worker 协程已停止")

    # ======================== 消费循环 ========================

    async def _consumer_loop(self, consumer_name: str):
        """单个消费者协程：循环拉取新任务并执行"""
        logger.info(f"消费者 [{consumer_name}] 启动")

        while not self._stop.is_set():
            try:
                tasks = await stream_queue.consume(consumer_name)
                for msg_id, task_id, payload in tasks:
                    await self._process_task(msg_id, task_id, payload)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"消费者 [{consumer_name}] 循环异常: {e!s}")
                await asyncio.sleep(1)

        logger.info(f"消费者 [{consumer_name}] 已退出")

    # ======================== 回收循环 ========================

    async def _reclaim_loop(self, consumer_name: str):
        """周期性回收超时 pending 消息（Worker 宕机容错）+ 裁剪历史消息"""
        logger.info(f"回收协程启动，周期 {self._reclaim_interval}s，并发度 {self._concurrency}")
        semaphore = asyncio.Semaphore(self._concurrency)

        async def _run_with_semaphore(msg_id: str, task_id: str, payload: dict):
            """受信号量限流的单任务执行包装，确保并发不超过 CONCURRENCY"""
            async with semaphore:
                try:
                    await self._process_task(msg_id, task_id, payload)
                except (asyncio.CancelledError, KeyboardInterrupt):
                    raise
                except Exception as e:
                    logger.error(f"回收任务 {task_id} 执行异常: {e!s}")

        while not self._stop.is_set():
            try:
                # 等待一个周期或收到退出信号
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=self._reclaim_interval)
                    break  # 收到退出信号
                except TimeoutError:
                    pass  # 正常超时，执行回收

                reclaimed = await stream_queue.reclaim_pending(consumer_name)
                if reclaimed:
                    logger.info(f"本轮回收到 {len(reclaimed)} 条超时消息，开始并发执行")
                    # 并发执行回收的任务，受 semaphore 控制并发度
                    coros = [
                        _run_with_semaphore(msg_id, task_id, payload)
                        for msg_id, task_id, payload in reclaimed
                    ]
                    await asyncio.gather(*coros, return_exceptions=True)
                    logger.info(f"本轮 {len(reclaimed)} 条回收任务处理完毕")

                # 主动裁剪已 ACK 的历史消息，防止 Stream 内存堆积
                await stream_queue.trim()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"回收协程异常: {e!s}")
                await asyncio.sleep(1)

        logger.info("回收协程已退出")

    # ======================== 任务处理 ========================

    async def _process_task(self, msg_id: str, task_id: str, payload: dict):
        """处理单个任务：过期检测 → 执行业务逻辑 → 更新状态 → ACK"""
        trace_id = payload.get("trace_id", "-")
        _should_ack = True  # 默认 ACK；服务中断时跳过，保留 pending 供重启后回收

        with logger.contextualize(trace_id=trace_id, task_id=task_id):
            try:
                # 幂等性检查：已处于终态的任务直接 ACK，防止重复执行
                info = await task_state_mgr.get_task_info(task_id)
                if info and info.get("status") in (STATUS_SUCCESS, STATUS_FAILED, STATUS_CANCELLED):
                    logger.info(f"任务 {task_id} 已处于终态 [{info['status']}]，跳过重复执行")
                    return

                # 任务排队超期检测：超过 TASK_EXPIRE_SEC 未执行则放弃
                created_at = float(payload.get("created_at", 0))
                if created_at and (time.time() - created_at) > self._task_expire_sec:
                    logger.warning(f"任务 {task_id} 排队超期（>{self._task_expire_sec}s），放弃执行")
                    await task_state_mgr.set_finish(task_id, success=False, error_msg="任务排队超时，已自动放弃")
                    return

                # pending 阶段取消检测：任务排队期间被取消则直接跳过，避免不必要的业务执行
                if await task_state_mgr.is_cancelled(task_id):
                    logger.info(f"任务 {task_id} 在排队期间已被取消，跳过执行")
                    await task_state_mgr.set_finish(task_id, success=False, cancelled=True, error_msg="任务已取消")
                    return

                # 刷新状态过期时间：防止排队期间状态 Hash 已过期
                await task_state_mgr.refresh_expire(task_id)

                # 从 payload 提取业务参数（user_ids / description）
                user_ids, description = self._extract_business_params(payload)

                # 进度回调：实时上报 + 取消检测
                async def progress_callback(info: dict):
                    if await task_state_mgr.is_cancelled(task_id):
                        raise InterruptedError("任务被手动取消")
                    await task_state_mgr.update_progress(task_id, info)

                # 执行业务任务（全局超时控制）
                exec_timeout = settings.task_queue.TASK_EXEC_TIMEOUT
                await asyncio.wait_for(
                    analyze_business_task(task_id, user_ids, description, progress_callback),
                    timeout=exec_timeout,
                )
                await task_state_mgr.set_finish(task_id, success=True)

            except asyncio.TimeoutError:
                logger.error(f"任务 {task_id} 业务执行超时（>{settings.task_queue.TASK_EXEC_TIMEOUT}s）")
                await task_state_mgr.set_finish(task_id, success=False, error_msg="任务执行超时")
            except InterruptedError:
                logger.warning(f"任务 {task_id} 执行中被取消")
                await task_state_mgr.set_finish(task_id, success=False, cancelled=True, error_msg="任务已取消")
            except Exception as e:
                logger.error(f"任务 {task_id} 执行异常: {e!s}")
                await task_state_mgr.set_finish(task_id, success=False, error_msg=str(e))
            except (asyncio.CancelledError, KeyboardInterrupt):
                # 服务被中断（Ctrl+C / kill / 容器停止）：
                # 不 ACK、不改状态，保留 pending 消息，重启后由回收协程重新执行
                _should_ack = False
                logger.warning(f"任务 {task_id} 执行被中断（服务关闭），不 ACK，等待重启后回收")
                raise
            finally:
                # 仅在任务正常结束（含异常结束）时 ACK；
                # 服务中断时跳过 ACK，保留 pending 供回收协程重新执行
                if _should_ack:
                    await stream_queue.ack(msg_id)

    @staticmethod
    def _extract_business_params(payload: dict) -> tuple[list[str], str]:
        """
        从 Stream payload 中提取 user_ids 和 description。

        兼容历史消息（reclaim 时可能拿到旧版本 payload），缺失字段使用安全默认值。
        """
        raw_user_ids = payload.get("user_ids", "[]")
        try:
            user_ids = json.loads(raw_user_ids) if isinstance(raw_user_ids, str) else raw_user_ids
            if not isinstance(user_ids, list):
                user_ids = []
        except (ValueError, TypeError):
            user_ids = []
        description = str(payload.get("description", ""))
        return user_ids, description
