"""
集成测试脚本：提交任务并每隔 5 秒轮询进度

使用方式：
    1. 先启动 API 服务：  uv run api
    2. 再启动 Worker：    uv run worker
    3. 运行本脚本：       uv run python tests/test_submit_and_poll.py
"""

import time
import uuid

import httpx

# ==================== 配置 ====================
API_BASE_URL = "http://127.0.0.1:8014"
POLL_INTERVAL_SEC = 5  # 轮询间隔（秒）
MAX_POLL_COUNT = 720   # 最大轮询次数（防止无限循环，默认 1 小时）

# 终态集合，命中即停止轮询
TERMINAL_STATUSES = {"success", "failed", "cancelled"}


def submit_task(client: httpx.Client, task_id: str) -> dict:
    """提交任务并返回响应"""
    resp = client.post(
        f"{API_BASE_URL}/api/task/submit",
        json={
            "task_id": task_id,
            "user_ids": ["test-user-001", "test-user-002"],
            "description": "集成测试：提交任务并轮询进度",
        },
    )
    resp.raise_for_status()
    return resp.json()


def get_task_status(client: httpx.Client, task_id: str) -> dict:
    """查询任务状态并返回响应"""
    resp = client.get(f"{API_BASE_URL}/api/task/{task_id}/status")
    resp.raise_for_status()
    return resp.json()


def print_progress(task_id: str, data: dict, elapsed: float):
    """格式化打印任务进度"""
    status = data.get("status", "unknown")
    progress = data.get("progress", 0)
    stage = data.get("stage", 0)
    stage_name = data.get("stage_name", "")
    sub_progress = data.get("sub_progress", {})
    is_cancelled = data.get("is_cancelled", False)
    error = data.get("error", "")

    bar_len = 30
    filled = int(bar_len * progress / 100)
    bar = "█" * filled + "░" * (bar_len - filled)

    print(f"[{elapsed:6.1f}s] task_id={task_id}")
    print(f"         status={status}  progress=[{bar}] {progress}%")
    print(f"         stage={stage}  stage_name={stage_name}  cancelled={is_cancelled}")
    if sub_progress:
        print(f"         sub_progress={sub_progress}")
    if error:
        print(f"         error={error}")
    print()


def main():
    """主流程：提交任务 → 轮询进度直到终态"""
    task_id = f"test-{uuid.uuid4().hex[:12]}"
    print(f"========== 集成测试开始 ==========")
    print(f"目标服务：{API_BASE_URL}")
    print(f"任务 ID：{task_id}")
    print(f"轮询间隔：{POLL_INTERVAL_SEC}s\n")

    with httpx.Client(timeout=10) as client:
        # ---------- 1. 提交任务 ----------
        print(">>> 提交任务...")
        try:
            result = submit_task(client, task_id)
        except httpx.HTTPError as e:
            print(f"[ERROR] 提交任务失败: {e}")
            return

        code = result.get("code")
        print(f"    响应码：{code}")
        print(f"    消息：{result.get('message')}")
        if result.get("data"):
            print(f"    初始状态：{result['data'].get('status')}")
        print()

        if code not in ("SUCCESS", "DUPLICATE"):
            print(f"[ERROR] 提交失败，终止测试: {result}")
            return

        # ---------- 2. 轮询进度 ----------
        print(">>> 开始轮询进度...\n")
        start_time = time.time()
        poll_count = 0

        while poll_count < MAX_POLL_COUNT:
            time.sleep(POLL_INTERVAL_SEC)
            poll_count += 1
            elapsed = time.time() - start_time

            try:
                result = get_task_status(client, task_id)
            except httpx.HTTPError as e:
                print(f"[{elapsed:6.1f}s] 查询失败: {e}，继续重试...")
                continue

            if result.get("code") == "NOT_FOUND":
                print(f"[{elapsed:6.1f}s] 任务不存在或已过期，终止轮询")
                break

            data = result.get("data", {})
            print_progress(task_id, data, elapsed)

            # 终态检测
            if data.get("status") in TERMINAL_STATUSES:
                print(f">>> 任务已达终态 [{data['status']}]，总耗时 {elapsed:.1f}s，共轮询 {poll_count} 次")
                break
        else:
            print(f"[WARN] 达到最大轮询次数 {MAX_POLL_COUNT}，强制退出")

    print(f"\n========== 集成测试结束 ==========")


if __name__ == "__main__":
    main()
