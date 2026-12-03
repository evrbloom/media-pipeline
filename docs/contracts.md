# 数据、消息与配置契约（Contracts Specification）

本文档定义 **Media Pipeline** 的队列消息体格式、任务状态流转、错误分类边界以及全部 39 项环境变量配置契约。

- **适用契约形态**：RabbitMQ JSON 消息体、PostgreSQL 状态机（[etc/create_table.sql](../etc/create_table.sql) 与 [001_add_pipeline_tracking.sql](../etc/migrations/001_add_pipeline_tracking.sql)）及进程环境变量
- **权威源码位置**：[src/modules/pipeline_types.py](../src/modules/pipeline_types.py)、[src/utils/video_id.py](../src/utils/video_id.py)、[src/utils/config.py](../src/utils/config.py)

---

## 1. 核心消息契约与阶段队列

### 1.1 队列消息 JSON 模型

各阶段在 RabbitMQ 中传递 UTF-8 编码的 JSON 对象，核心键 `id` 用于数据库读写与事件关联；三个消费 worker 均从数据库读取完整元数据与本地路径。

| 字段路径 | 类型 / 约束 | 必填 | 默认值 / 规范化规则 | 说明 |
| --- | --- | --- | --- | --- |
| `id` | `str`（去首尾空白后匹配 `^[A-Za-z0-9_-]{1,20}$`） | 是 | `sanitize_video_id` 去除首尾空白并校验长度与字符集 | 贯穿四阶段与 JSONL 事件的唯一任务标识 |
| `title` | `str` | 否 | 采集阶段可选附带 | 仅作辅助展示，实际文本以数据库记录为准 |
| `translate_retries` | `int >= 0` | 否 | 缺省为 `0` | 翻译阶段当前已消耗的业务失败重试次数 |
| `download_retries` | `int >= 0` | 否 | 缺省为 `0` | 下载阶段当前已消耗的业务失败重试次数 |
| `upload_retries` | `int >= 0` | 否 | 缺省为 `0` | 上传阶段前置基础设施可重试失败计数 |
| `last_error` | `str` | 否 | 失败重投或入死信时写入 | 脱敏后的固定错误摘要（不含原始凭据或响应正文） |

### 1.2 四阶段消费队列与状态交接表

| 阶段 | 消费队列 / 入口 | 成功后写入与下游交接 |
| --- | --- | --- |
| **1. 采集（InfoFetcher）** | 显式频道参数入口（`--channel-id` / `--channel-name`） | 写入 `channel_info` 与 `video_info`（`status=fetched`），发布至 `video_to_translate` |
| **2. 翻译（Translator）** | `video_to_translate` | 校验模型输出，写译文、安全媒体路径与 `status=translated`，发布至 `video_to_download` |
| **3. 下载（Downloader）** | `video_to_download` | 保存 MP4 与 PNG 封面，写 `status=downloaded`，发布至 `video_to_upload` |
| **4. 上传（Uploader）** | `video_to_upload` | 参数与文件预检后 CAS 抢占 `uploading`；确认平台 ID 并写 `uploaded` 后清理文件 |

---

## 2. 任务状态流转图

```mermaid
stateDiagram-v2
    [*] --> fetched : "InfoFetcher persists metadata"
    fetched --> translated : "Translator validates LLM output"
    fetched --> fetched : "Retry 1-2 or dead_translate_queue (no failed overwrite)"
    translated --> downloaded : "Downloader saves MP4 & PNG"
    translated --> translated : "Retry 1-2 or dead_download_queue"
    downloaded --> downloaded : "Pre-check fails -> dead_upload_queue"
    downloaded --> uploading : "Uploader CAS claim (downloaded -> uploading)"
    uploading --> uploaded : "Platform ID confirmed & DB commit succeeds -> cleanup"
    uploading --> upload_uncertain : "Timeout / no confirmed ID / crash recovery -> manual review"
    uploading --> uploading : "Platform ID parsed but DB commit fails -> manual review"
    uploaded --> [*]
    upload_uncertain --> [*] : "Manual verification & controlled recovery"
```

---

## 3. 错误与拒绝分类（Error Taxonomy）

明确区分**业务/配置永久拒绝**、**有限可重试故障**、**限流基础设施暂停**与**外部副作用未决**：

| 错误类别 / 异常类型 | 含义与常见诱因 | 是否允许自动重试 | 系统处置原则 |
| --- | --- | --- | --- |
| `MalformedMessageError` / `ValidationError` | 非法 JSON、非法 `video_id`、缺失或无效消息结构 | 否 | 直接投递当前阶段 `dead_*_queue` 并 ACK，不覆盖数据库状态 |
| `ModelOutputInvalid` | LLM 返回非 JSON、缺必要字段、空字符串或含路径穿越字符 | 是（上限 3 次） | 计数加 1 发往 `video_to_translate.retry`；第 3 次进 `dead_translate_queue` |
| 模型配置/鉴权永久错误（如缺 Key、非法超时、401/403、不可恢复 400/404/422） | 配置错误或永久性接口拒绝 | 否 | 直接投递 `dead_translate_queue`，保留 `fetched` 状态 |
| `RateLimiterUnavailableError` | Redis 不可用、鉴权失败或连接超时（`fail-closed`） | 基础设施重排（不耗业务预算） | 暂停退避后 `basic_nack(requeue=True)` 回原队列，不增加 `translate_retries` |
| `DownloadCommandFailed` | `yt-dlp` 下载或封面处理失败 | 是（上限 3 次） | 计数加 1 发往 `video_to_download.retry`；第 3 次进 `dead_download_queue` |
| `PreconditionError`（上传阶段） | 缺本地 MP4/PNG、缺 Cookies 文件、策略选项或完整 `argv` 非法 | 否 | 不抢占 CAS、不调用 CLI，直接投递 `dead_upload_queue` 并保留 `downloaded` |
| `UploadExecutionUncertain` / `UploadCrashRecovery` | CLI 异常、超时、退出 0 但未解析到平台 ID，或恢复发现 `uploading` | **严禁自动重试** | 写入 `upload_uncertain`（若落库失败也绝不盲重传），投递 `manual_review_upload_queue` 并保留本地文件 |
| `MessagePublishError` | 发布下游、重试、死信或人工队列未获 Publisher Confirm | 连接层重排 | 不发送 `basic_ack`，执行 `basic_nack(requeue=True)` 由 RabbitMQ 重投 |

---

## 4. 合成消息与事件输出样例

> 以下示例均使用合成数据，可通过 `scripts/demo_offline_pipeline.py` 与 `scripts/trace_video.py` 直接复现。

### 4.1 标准入队消息格式

```json
{
  "id": "demo_ok_001",
  "translate_retries": 0,
  "download_retries": 0,
  "upload_retries": 0
}
```

### 4.2 非法模型输出第 3 次进入死信的事件输出（`demo_llm_bad_002`）

```json
{
  "video_id": "demo_llm_bad_002",
  "stage": "VideoTranslator",
  "event": "stage_dead_lettered",
  "outcome": "retryable_failure",
  "attempt": 3,
  "queue": "video_to_translate",
  "next_queue": "dead_translate_queue",
  "error_type": "ModelOutputInvalid",
  "error_message": "Model output failed required field or path validation."
}
```

---

## 5. 环境变量与运行配置契约（共 39 项）

Python 各角色从进程环境变量读取配置，**不会自动读取 `.env` 文件**。根目录 [.env.example](../.env.example) 已收录全部 39 项变量模板；离线演示不依赖该文件或任何外部凭据。

| 环境项 | 适用与默认值 | 缺失或无效时行为 |
| --- | --- | --- |
| `PROCESS_TYPE` | 容器入口 [entrypoint.sh](../entrypoint.sh) 必需：`infofetcher`、`translator`、`downloader`、`uploader`、`demo_offline`、`demo_middleware` | 未知或空值时退出 `1` |
| `CHANNEL_ID`、`CHANNEL_NAME` | 容器采集入口（`PROCESS_TYPE=infofetcher`）必需；直接调用 `src/infofetcher.py` 时等价于 `--channel-id`、`--channel-name` | 缺失、空值或纯空白时退出 `2`，不连接数据源 |
| `POSTGRES_HOST`、`POSTGRES_PORT`、`POSTGRES_DB`、`POSTGRES_USER` | PostgreSQL 连接参数，依次默认 `postgres`、`5432`、`videos`、`user` | 省略使用默认值；连接异常由数据库适配器抛出错误 |
| `POSTGRES_PASSWORD` | 真实 PostgreSQL 连接必需（源码无默认值） | 缺失时连接数据库报错（`KeyError` / 数据库连接异常） |
| `MQ_HOST`、`MQ_PORT`、`MQ_USER` | RabbitMQ 连接参数，依次默认 `rabbitmq`、`5672`、`user` | 省略使用默认值；连接失败按连接预算重试 |
| `MQ_PASSWORD` | 真实 RabbitMQ 连接必需（源码无默认值） | 缺失时连接 MQ 报错 |
| `MQ_MAX_ATTEMPTS`、`MQ_RETRY_DELAY_MS`、`MQ_USE_QUORUM_QUEUES` | 可选，默认 `3`、`5000`、`true` | 数值格式非法将导致配置模块加载失败；修改队列类型前需核对 broker 已有声明 |
| `MQ_CONNECT_RETRIES`、`MQ_CONNECT_RETRY_DELAY` | 可选，默认 `3` 次、`5` 秒 | 数值格式非法将导致配置加载失败；连接重试预算独立于业务失败预算 |
| `REDIS_HOST`、`REDIS_PORT`、`REDIS_DB`、`REDIS_SOCKET_TIMEOUT` | 启用翻译限流时连接 Redis，依次默认 `redis`、`6379`、`0`、`2.0` 秒 | Redis 不可用时暂停调用模型并重排原消息，不消耗业务预算 |
| `REDIS_PASSWORD` | Redis 需鉴权时提供，默认空值（`None`） | Redis 要求鉴权但缺失时触发限流不可用暂停分支 |
| `TRANSLATE_RATE_LIMIT_ENABLED`、`TRANSLATE_RATE_LIMIT_SERVICE`、`TRANSLATE_ACCOUNT_ALIAS` | 可选，默认 `true`、`openai`、`default`（`ACCOUNT_ALIAS` 仅作限流分桶标识） | 省略使用默认值；严禁将 API Key 写入 `TRANSLATE_ACCOUNT_ALIAS` |
| `TRANSLATE_RATE_LIMIT_REQUESTS`、`TRANSLATE_RATE_LIMIT_WINDOW_SEC` | 可选，默认每 `60` 秒窗口 `10` 次 | 数值格式非法将导致配置加载失败 |
| `TRANSLATE_RATE_LIMIT_MAX_WAIT_SEC`、`TRANSLATE_RATE_LIMIT_UNAVAILABLE_PAUSE_SEC` | 可选，默认最大等待 `30` 秒、不可用暂停 `5` 秒 | 数值格式非法将导致配置加载失败 |
| `OPENAI_API_KEY`、`TRANSLATE_MODEL` | 默认 OpenAI 模型客户端所需凭据与模型名，`TRANSLATE_MODEL` 默认 `gpt-3.5-turbo` | 缺 SDK、缺 Key 或空模型名进入翻译死信队列 |
| `TRANSLATE_REQUEST_TIMEOUT_SEC` | 可选，默认 `60` 秒（须为正有限值） | 在任务期校验，无效配置转入翻译死信队列，不导致进程启动崩溃 |
| `MEDIA_BASE_DIR`、`PIPELINE_EVENTS_LOG` | 可选，默认 `/app/data` 及 `<MEDIA_BASE_DIR>/logs/pipeline_events.jsonl` | 离线运行建议传入可写临时目录（如 `mktemp -d`） |
| `BILIUP_COOKIES_PATH` | 真实上传所需认证文件路径，默认 `/run/secrets/biliup_cookies.json` | 缺失或指向非法路径时在 CAS 抢占前直接进入 `dead_upload_queue` |
| `DOWNLOAD_TIMEOUT_SECONDS`、`UPLOAD_TIMEOUT_SECONDS`、`TRANSLATE_THROTTLE_SECONDS`、`UPLOAD_THROTTLE_SECONDS` | 可选，依次默认 `1800`、`1800`、`0`、`40` 秒 | 数值格式非法将导致配置加载失败 |

- **外部 CLI 运行前提**：真实采集与下载依赖 `yt-dlp` 与 `ffmpeg`，真实投稿依赖 `biliup`（需自行安装并挂载至 `PATH`）。

---

## 6. 兼容性与已知边界

- **事件日志定位**：`pipeline_events.jsonl` 中的 `stage_completed` 等事件记录在发布确认与 `basic_ack` 之前发出，用于按 `video_id` 追踪应用层决策与计划路由，**不等同于跨存储事务审计日志**。
- **状态更新约束**：数据库更新接口强制单调推进，`uploaded` 更新不直接接受来自 `upload_uncertain` 的盲覆盖；人工确认已发布后的修复需走受控管理操作。
