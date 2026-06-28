FROM python:3.12-slim

# 安装 uv 包管理器 + curl（用于 HEALTHCHECK）
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 先复制依赖文件，利用 Docker 层缓存
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-cache --no-dev

# 复制项目源码
COPY src/ ./src/
COPY envs/ ./envs/

# 创建非 root 用户运行服务，降低容器逃逸风险
RUN useradd --create-home --shell /bin/bash appuser \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

# 通过 SERVICE_TYPE 环境变量决定启动 API 还是 Worker
ENV SERVICE_TYPE=api

# 健康检查仅对 API 模式生效；Worker 无 HTTP 端口，检查命令直接返回成功
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD if [ "$SERVICE_TYPE" = "api" ]; then curl -f http://localhost:8000/health || exit 1; else exit 0; fi

CMD ["sh", "-c", "if [ \"$SERVICE_TYPE\" = \"worker\" ]; then uv run worker; else uv run api; fi"]
