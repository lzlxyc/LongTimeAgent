"""请求链路追踪中间件

目的：为每个 HTTP 请求生成/透传唯一 trace_id，串联 API → Worker → 业务函数全链路日志，
使得生产环境排查问题时可通过单个 trace_id 检索出一次请求的完整调用链。
trace_id 同时通过响应头回写客户端，方便前端联动后端日志。
"""

import time
from contextvars import ContextVar
from uuid import uuid4

from fastapi import Request
from loguru import logger
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

# 用于存储请求链路ID的上下文变量
trace_id_var: ContextVar[str] = ContextVar("trace_id", default="-")

# 请求/响应体记录的最大字节数，超出则截断
_MAX_BODY_LOG_SIZE = 10 * 1024  # 10KB


def _truncate_body(body: bytes) -> str:
    """将 body 转为字符串，超过阈值则截断并标注 [truncated]"""
    if len(body) > _MAX_BODY_LOG_SIZE:
        return body[:_MAX_BODY_LOG_SIZE].decode(errors="replace") + " [truncated]"
    return body.decode(errors="replace")


class LoggingMiddleware(BaseHTTPMiddleware):
    """全局请求日志中间件，生成/透传 TraceID，记录请求全链路日志"""

    async def dispatch(self, request: Request, call_next):
        # 优先从请求头获取链路ID，没有则自动生成
        trace_id = request.headers.get("X-Trace-ID")
        if not trace_id:
            trace_id = str(uuid4())
        trace_id_var.set(trace_id)

        start_time = time.time()
        # 日志全局绑定 trace_id
        with logger.contextualize(trace_id=trace_id):
            logger.info(f"{request.method} {request.url.path} | Client: {request.client.host}")

            # ---- 记录请求体（DEBUG 级别，仅 JSON 类型）----
            await self._log_request_body(request)

            try:
                response = await call_next(request)
                duration = (time.time() - start_time) * 1000

                logger.info(
                    f"{request.method} {request.url.path} | Status: {response.status_code} | Duration: {duration:.2f}ms"
                )

                # ---- 记录响应体（DEBUG 级别，仅 JSON 类型）----
                response = await self._log_response_body(response)

                # 响应头回写 TraceID，方便客户端排查
                response.headers["X-Trace-ID"] = trace_id
                return response

            except Exception as e:
                duration = (time.time() - start_time) * 1000
                logger.exception(f"{request.method} {request.url.path} | Duration: {duration:.2f}ms | Error: {e!s}")
                raise

    async def _log_request_body(self, request: Request) -> None:
        """记录请求体，仅在 DEBUG 级别且 Content-Type 为 JSON 时生效

        注意：通过 receive 读取后缓存 body，确保后续处理仍可读取 request body
        """
        if not logger.level("DEBUG").no >= logger.level("DEBUG").no:
            # 如果当前未启用 DEBUG 级别，跳过读取避免不必要的 IO
            pass

        content_type = request.headers.get("content-type", "")
        if "application/json" not in content_type:
            return

        # 读取并缓存 request body，确保不影响后续中间件/路由读取
        body = await request.body()
        if body:
            logger.debug(f"Request Body: {_truncate_body(body)}")

    async def _log_response_body(self, response) -> Response:
        """记录响应体，仅在 Content-Type 为 JSON 时记录

        对 StreamingResponse 需要收集 body 后重新构建 Response 返回
        """
        content_type = response.headers.get("content-type", "")
        if "application/json" not in content_type:
            return response

        # 收集 StreamingResponse 的 body 内容
        body_chunks = []
        async for chunk in response.body_iterator:
            if isinstance(chunk, str):
                body_chunks.append(chunk.encode("utf-8"))
            else:
                body_chunks.append(chunk)
        body = b"".join(body_chunks)

        if body:
            logger.debug(f"Response Body: {_truncate_body(body)}")

        # 重新构建 Response（因为 body_iterator 已被消费）
        return Response(
            content=body,
            status_code=response.status_code,
            headers=dict(response.headers),
            media_type=response.media_type,
        )
