"""
业务任务示例：三阶段长耗时任务

通过进度回调函数解耦任务执行与状态上报：
- 业务代码只关心执行逻辑，不直接依赖 Redis
- 外层通过回调实现取消检测和进度存储
"""

import asyncio
from collections.abc import Awaitable, Callable
from typing import TypedDict

from src.core.logger import logger


class ProgressInfo(TypedDict):
    """进度回调数据结构"""

    stage: int  # 当前阶段编号
    stage_name: str  # 阶段名称
    progress: int  # 当前阶段进度 (0-100)
    description: str  # 当前步骤描述
    sub_progress: dict  # 子阶段进度 {"current": int, "total": int}


# 进度回调类型
ProgressCallback = Callable[[ProgressInfo], Awaitable[None]]

# 阶段元数据：(编号, 名称, 耗时秒数, 描述)
_STAGES: list[tuple[int, str, int, str]] = [
    (1, "数据采集", 50, "正在采集传感器数据"),
    (2, "模型分析", 100, "正在执行模型推理"),
    (3, "结果输出", 30, "正在生成分析报告"),
]


async def analyze_business_task(
    task_id: str,
    user_ids: list[str],
    description: str,
    progress_cb: ProgressCallback,
):
    """
    核心业务长耗时任务：三阶段执行

    :param task_id:      任务 ID
    :param user_ids:     任务关联的用户 ID 列表
    :param description:  任务的字符串描述信息
    :param progress_cb:  进度回调（外层实现状态上报 + 取消检测）
    """
    logger.info(f"开始执行业务任务 | task_id={task_id} | user_count={len(user_ids)} | description={description!r}")

    for stage, stage_name, duration_sec, desc in _STAGES:
        # 每步耗时（模拟实际业务耗时）
        step_interval = duration_sec / 100

        for i in range(1, 101):
            await asyncio.sleep(step_interval)
            # 每 10% 上报一次进度（降低 Redis 写入压力）
            if i % 10 == 0:
                await progress_cb(
                    {
                        "stage": stage,
                        "stage_name": stage_name,
                        "progress": i,
                        "description": f"{desc}（{i}%）",
                        "sub_progress": {"current": i, "total": 100},
                    }
                )

        logger.info(f"任务 {task_id} [{stage_name}] 完成")

    logger.info(f"任务 {task_id} 所有阶段完成")
