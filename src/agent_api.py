import json

from fastapi import FastAPI
from pydantic import BaseModel, Field

from src.core.lifespan import lifespan
from src.core.middleware import LoggingMiddleware, trace_id_var
from src.tasks.stream_queue import stream_queue
from src.tasks.task_state import STATUS_CANCELLED, STATUS_FAILED, STATUS_SUCCESS, task_state_mgr

app = FastAPI(
    title="异步长耗时任务管理服务",
    description="基于 Redis Stream 的通用长耗时任务异步管理系统，支持任务提交、状态查询、任务取消",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)
app.add_middleware(LoggingMiddleware)


# ==================== 健康检查 ====================


@app.get("/health", tags=["健康检查"], summary="健康检查")
async def health_check():
    """容器健康检查端点，供 Docker HEALTHCHECK / 负载均衡探活使用"""
    return {"status": "ok"}


# ==================== 请求/响应模型 ====================


class TaskSubmitRequest(BaseModel):
    """任务提交请求体"""

    task_id: str = Field(..., description="任务唯一标识（由调用方生成）")
    user_ids: list[str] = Field(..., description="任务关联的用户 ID 列表，不能为空")
    description: str = Field(default="", description="任务的字符串描述信息")


class TaskData(BaseModel):
    """任务状态数据（所有接口返回的 data 字段结构）"""

    task_id: str = Field(..., description="任务唯一标识")
    status: str = Field(..., description="任务状态：pending / running / success / failed / cancelled")
    stage: int = Field(0, description="当前阶段编号")
    stage_name: str = Field("", description="当前阶段名称")
    progress: int = Field(0, description="进度百分比 0-100")
    description: str = Field("", description="任务描述信息")
    user_ids: list[str] = Field(default_factory=list, description="关联的用户 ID 列表")
    sub_progress: dict = Field(default_factory=dict, description="子任务进度明细")
    is_cancelled: bool = Field(False, description="是否已被取消")
    error: str = Field("", description="错误信息（仅失败时有值）")


class ApiResponse(BaseModel):
    """统一响应结构"""

    code: str = Field(..., description="业务状态码：SUCCESS / DUPLICATE / BAD_REQUEST / NOT_FOUND / ALREADY_FINISHED")
    message: str = Field("", description="人可读的响应消息")
    data: TaskData | None = Field(None, description="任务状态数据，失败时可能为 null")
    error: str = Field("", description="错误详情，成功时为空字符串")


def _safe_json_loads(raw: str | None, default):
    """防御性 JSON 解析：非法输入时返回默认值"""
    try:
        return json.loads(raw or "") if raw else default
    except (ValueError, TypeError):
        return default


def _build_task_data(task_id: str, info: dict) -> dict:
    """从 Redis Hash 原始数据构建统一的 data 结构"""
    return {
        "task_id": task_id,
        "status": info["status"],
        "stage": int(info.get("stage", 0)),
        "stage_name": info.get("stage_name", ""),
        "progress": int(info.get("progress", 0)),
        "description": info.get("description", ""),
        "user_ids": _safe_json_loads(info.get("user_ids"), []),
        "sub_progress": _safe_json_loads(info.get("sub_progress"), {}),
        "is_cancelled": info.get("cancel", "0") == "1",
        "error": info.get("error", ""),
    }


def _ok(message: str, data: dict | None = None) -> dict:
    """成功响应"""
    return {"code": "SUCCESS", "message": message, "data": data, "error": ""}


def _fail(code: str, message: str, error: str = "", data: dict | None = None) -> dict:
    """失败响应"""
    return {"code": code, "message": message, "data": data, "error": error}


# ==================== 接口定义 ====================


@app.post(
    "/api/task/submit",
    tags=["任务管理"],
    summary="提交任务",
    response_model=ApiResponse,
    responses={
        200: {
            "description": "提交成功或任务 ID 已存在",
            "content": {
                "application/json": {
                    "examples": {
                        "success": {
                            "summary": "提交成功",
                            "value": {
                                "code": "SUCCESS",
                                "message": "任务提交成功",
                                "data": {"task_id": "abc-123", "status": "pending", "stage": 0, "stage_name": "", "progress": 0, "description": "分析任务", "user_ids": ["u1"], "sub_progress": {}, "is_cancelled": False, "error": ""},
                                "error": "",
                            },
                        },
                        "duplicate": {
                            "summary": "重复提交",
                            "value": {
                                "code": "DUPLICATE",
                                "message": "任务 ID 已存在，请勿重复提交",
                                "data": {"task_id": "abc-123", "status": "running", "stage": 2, "stage_name": "处理中", "progress": 50, "description": "分析任务", "user_ids": ["u1"], "sub_progress": {}, "is_cancelled": False, "error": ""},
                                "error": "",
                            },
                        },
                    }
                }
            },
        }
    },
)
async def submit_task(req: TaskSubmitRequest):
    """
    提交任务：初始化状态 + 入队

    请求体字段：
        task_id:      任务唯一标识（由调用方生成）
        user_ids:     任务关联的用户 ID 列表
        description:  任务的字符串描述信息
    """
    # user_ids 非空校验
    if not req.user_ids:
        return _fail("BAD_REQUEST", "user_ids 不能为空列表", "user_ids is empty")

    # 检查是否重复提交：返回已有任务的最新状态
    existing = await task_state_mgr.get_task_info(req.task_id)
    if existing:
        return _fail("DUPLICATE", "任务 ID 已存在，请勿重复提交",
                      data=_build_task_data(req.task_id, existing))

    # 初始化任务状态（user_ids / description 持久化到 Redis）
    await task_state_mgr.init_task(req.task_id, req.user_ids, req.description)

    # 入队：透传 user_ids 与 description，Worker 可直接从 payload 获取
    # 注意：Redis Stream 字段值只能是字符串，user_ids 需 JSON 序列化
    await stream_queue.produce(
        req.task_id,
        {
            "trace_id": trace_id_var.get(),
            "user_ids": json.dumps(req.user_ids, ensure_ascii=False),
            "description": req.description,
        },
    )

    # 查询刚写入的最新状态，保证返回完整的 data
    info = await task_state_mgr.get_task_info(req.task_id)
    return _ok("任务提交成功", data=_build_task_data(req.task_id, info))


@app.get(
    "/api/task/{task_id}/status",
    tags=["任务管理"],
    summary="查询任务状态",
    response_model=ApiResponse,
    responses={
        200: {
            "description": "查询成功或任务不存在",
            "content": {
                "application/json": {
                    "example": {
                        "code": "SUCCESS",
                        "message": "查询成功",
                        "data": {"task_id": "abc-123", "status": "running", "stage": 2, "stage_name": "处理中", "progress": 50, "description": "分析任务", "user_ids": ["u1"], "sub_progress": {"step1": 100, "step2": 30}, "is_cancelled": False, "error": ""},
                        "error": "",
                    }
                }
            },
        }
    },
)
async def get_task_status(task_id: str):
    """查询任务当前状态与进度"""
    info = await task_state_mgr.get_task_info(task_id)
    if not info:
        return _fail("NOT_FOUND", "任务不存在或已过期", f"task_id={task_id}")

    return _ok("查询成功", data=_build_task_data(task_id, info))


@app.post(
    "/api/task/{task_id}/cancel",
    tags=["任务管理"],
    summary="取消任务",
    response_model=ApiResponse,
    responses={
        200: {
            "description": "取消成功、任务不存在或已结束",
            "content": {
                "application/json": {
                    "example": {
                        "code": "SUCCESS",
                        "message": "取消指令已下发",
                        "data": {"task_id": "abc-123", "status": "running", "stage": 2, "stage_name": "处理中", "progress": 50, "description": "分析任务", "user_ids": ["u1"], "sub_progress": {}, "is_cancelled": True, "error": ""},
                        "error": "",
                    }
                }
            },
        }
    },
)
async def cancel_task(task_id: str):
    """取消正在执行的任务"""
    info = await task_state_mgr.get_task_info(task_id)
    if not info:
        return _fail("NOT_FOUND", "任务不存在或已过期", f"task_id={task_id}")
    if info["status"] in (STATUS_SUCCESS, STATUS_FAILED, STATUS_CANCELLED):
        return _fail("ALREADY_FINISHED", "任务已结束，无法取消",
                      data=_build_task_data(task_id, info))
    # 仅设置取消标记，状态转换由 Worker 检测后完成，避免任务执行中 status 被提前标记终态
    await task_state_mgr.request_cancel(task_id)

    # 重新查询最新状态返回
    info = await task_state_mgr.get_task_info(task_id)
    return _ok("取消指令已下发", data=_build_task_data(task_id, info))


def main():
    """API 服务启动入口"""
    import uvicorn

    uvicorn.run("src.agent_api:app", host="0.0.0.0", port=8014, workers=1)


if __name__ == "__main__":
    main()
