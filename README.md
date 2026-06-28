# 长耗时异步任务管理服务

基于 FastAPI + Redis Stream 的通用长耗时任务异步管理服务，支持任务提交、进度查询、任务中断，API 与 Worker 进程级分离，面向生产环境。

## 核心特性

- **任务全生命周期管理**：提交 → 排队 → 执行 → 进度上报 → 完成/失败/取消
- **Redis Stream 消息队列**：消费者组保证每条消息恰好消费一次
- **宕机容错**：周期性 `xpending` + `xclaim` 回收超时消息，Worker 崩溃后任务自动转移
- **API / Worker 分离**：HTTP 接口层与任务消费层独立部署、独立扩缩
- **优雅关闭**：Redis 连接通过 `aclose()` 释放，服务退出信号确保正在执行的任务不被中断
- **全链路日志追踪**：请求级 TraceID + 任务级 TaskID，贯穿 API → 队列 → Worker 全链路
- **小时级任务支持**：TCP keepalive + Redis health_check + 指数退避重试，应对长时间运行中的网络抖动
- **分级 TTL 治理**：运行中任务保留 3 天，终态任务仅保留 1 天，Redis 存储不会无限增长

## 项目结构

```
long_runing/
├── envs/                     # 环境变量配置目录
│   ├── .env.dev              # 开发环境配置
│   ├── .env.example          # 环境变量示例
│   ├── .env.gray             # 预发环境配置
│   └── .env.prod             # 生产环境配置
├── src/                      # 源码根目录
│   ├── agent_api.py          # FastAPI 接口服务入口（提交 / 查询 / 取消）
│   ├── worker_api.py         # Worker 服务入口（启动 Redis Stream 消费者）
│   ├── config.py             # Pydantic Settings 多环境配置（Redis / 队列 / 并发）
│   ├── core/                 # 基础设施层
│   │   ├── logger.py         # Loguru 日志封装（含 trace_id / task_id 上下文）
│   │   ├── lifespan.py       # FastAPI 应用生命周期（Redis 优雅关闭）
│   │   └── middleware.py     # 全局 TraceID 日志中间件
│   ├── tasks/                # 任务基础设施层
│   │   ├── redis_client.py   # Redis 异步连接管理（懒加载单例 + aclose）
│   │   ├── stream_queue.py   # Redis Stream 队列封装（xadd / xreadgroup / xack / xclaim）
│   │   ├── task_state.py     # 任务状态读写（Redis Hash + 过期时间 + 重试）
│   │   └── task_worker.py    # TaskWorker 消费引擎（协程组 + 超时回收）
│   └── business/             # 业务任务层（与基础设施完全解耦，可替换）
│       └── analyze_task.py   # 示例三阶段耗时任务 + 进度回调
├── Dockerfile                # Docker 构建（SERVICE_TYPE 切换 api / worker）
├── pyproject.toml            # 项目依赖与入口配置
├── uv.lock                   # uv 依赖锁定文件
└── README.md                 # 项目说明文档
```

## 快速开始

### 环境准备

```bash
uv init
uv sync
```

### 配置环境变量

在 `envs/.env.dev`（或其他环境文件）中配置 Redis 连接参数：

```bash
# Redis 连接（前缀 REDIS_ 自动映射）
REDIS_HOST=127.0.0.1
REDIS_PORT=6379
REDIS_DB=0
REDIS_PASSWORD=""
REDIS_DECODE_RESPONSES=True
REDIS_PROTOCOL=2
REDIS_SOCKET_KEEPALIVE=True
REDIS_HEALTH_CHECK_INTERVAL=30

# 任务队列（前缀 TASK_QUEUE_ 自动映射）
TASK_QUEUE_STREAM_KEY=dev:task:stream
TASK_QUEUE_CONSUMER_GROUP=dev:task:group
TASK_QUEUE_PENDING_TIMEOUT_MS=60000
TASK_QUEUE_RECLAIM_INTERVAL_SEC=10
TASK_QUEUE_CONCURRENCY=4
TASK_QUEUE_STREAM_MAXLEN=10000
TASK_QUEUE_STATE_RUNNING_EXPIRE_SEC=259200    # 运行中 / 待执行状态保留 3 天
TASK_QUEUE_STATE_FINISHED_EXPIRE_SEC=86400    # 完成 / 失败 / 取消状态保留 1 天
```

通过 `RUN_ENV` 环境变量切换配置文件（`dev` / `gray` / `prod`），默认 `dev`。

### 启动服务

API 与 Worker 独立部署，可分别启动：

```bash
# API 服务（HTTP 接口，默认 :8000）
uv run api

# Worker 服务（Redis Stream 消费者，可部署多副本）
uv run worker
```

### Docker 部署

```bash
# 构建镜像
docker build -t long-running-task .

# API 容器
docker run -e SERVICE_TYPE=api -e RUN_ENV=prod -p 8000:8000 long-running-task

# Worker 容器（可启动任意多个）
docker run -e SERVICE_TYPE=worker -e RUN_ENV=prod long-running-task
```

## API 接口

### 提交任务

```
POST /api/task/submit
```

**请求体：**
```json
{
  "task_id": "task-20240101-001",
  "user_ids": ["user_001", "user_002"],
  "description": "数据导出与分析任务"
}
```

**响应：**
```json
{ "code": 0, "task_id": "task-20240101-001", "msg": "任务提交成功" }
```

---

### 查询任务状态

```
GET /api/task/{task_id}/status
```

**响应：**
```json
{
  "code": 0,
  "task_id": "task-20240101-001",
  "status": "running",
  "stage": 2,
  "stage_name": "模型分析",
  "progress": 60,
  "description": "数据导出与分析任务",
  "user_ids": ["user_001", "user_002"],
  "sub_progress": { "current": 60, "total": 100 },
  "is_cancelled": false,
  "error": ""
}
```

**状态枚举：** `pending` → `running` → `success` / `failed` / `cancelled`

---

### 取消任务

```
POST /api/task/{task_id}/cancel
```

**响应：**
```json
{ "code": 0, "task_id": "task-20240101-001", "msg": "取消指令已下发" }
```

> 取消指令下发后，Worker 在下一次进度回调时检测到取消标记，中断执行并标记为 `cancelled`。

## 架构设计

```
客户端
  │
  ▼
┌─────────────────────────────────┐
│         API 服务 (FastAPI)       │
│  提交任务 / 查询状态 / 取消任务   │
└──────────┬──────────────────────┘
           │  xadd (入队)
           ▼
┌─────────────────────────────────┐
│       Redis Stream 队列          │
│    消费者组 + 消息 ACK + 回收     │
└──────────┬──────────────────────┘
           │  xreadgroup (消费)
           ▼
┌─────────────────────────────────┐
│      Worker 服务 (N 协程)        │
│  消费者协程组 + 超时回收协程       │
│  → 执行业务逻辑                  │
│  → 进度回调写入 Redis            │
└─────────────────────────────────┘
```

**容错机制：** Worker 消费任务后，消息进入 pending 状态；若 Worker 崩溃未能 ACK，其他 Worker 的回收协程会在 `PENDING_TIMEOUT_MS` 超时后通过 `xclaim` 接管该消息，保证任务不丢失。

## 自定义业务任务

业务层与基础设施完全解耦。替换 `src/business/analyze_task.py` 中的实现即可接入真实业务：

```python
async def my_business_task(
    task_id: str,
    user_ids: list[str],
    description: str,
    progress_cb: ProgressCallback,  # 进度回调
):
    # 你的业务逻辑...
    await progress_cb({
        "stage": 1,
        "stage_name": "执行中",
        "progress": 50,
        "description": "处理中...",
        "sub_progress": {"current": 50, "total": 100},
    })
```

## 开发工具

```bash
# 代码格式化
uv run ruff format .

# 静态检查
uv run ruff check .

# 安装新依赖
uv add aiohttp
```

## 技术栈

| 组件 | 技术 | 用途 |
|------|------|------|
| Web 框架 | FastAPI + Uvicorn | HTTP 接口服务 |
| 消息队列 | Redis Streams | 任务排队与消费 |
| 状态存储 | Redis Hash | 任务进度与状态 |
| 日志 | Loguru | 结构化日志 + 上下文追踪 |
| 配置 | Pydantic Settings | 多环境变量映射 |
| 包管理 | uv | 依赖管理与脚本入口 |
| 容器化 | Docker | 多模式部署（API / Worker） |
