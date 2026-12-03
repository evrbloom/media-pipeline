# Media Pipeline

> 面向媒体运营的异步 AI 处理工作流：将元数据采集、LLM 翻译验收、媒体下载与单副本受控上传拆分为独立阶段，支持零密钥离线全链路复现。

![Runtime](https://img.shields.io/badge/Python-3.11%2B-blue)
![License](https://img.shields.io/badge/License-MIT-green)
[![CI](https://github.com/evrbloom/media-pipeline/actions/workflows/build.yml/badge.svg)](https://github.com/evrbloom/media-pipeline/actions/workflows/build.yml)

---

## English Summary

Media Pipeline is a 4-stage asynchronous media workflow covering metadata ingestion, LLM translation with deterministic schema/path validation, media download, and single-replica guarded upload. It enforces confirm-before-ACK message handoffs with bounded per-stage failure budgets, CAS preemption before external upload side effects, and `upload_uncertain` local file preservation for manual recovery. All worker control logic, state transitions, and failure-isolation invariants can be reproduced locally with zero API keys or external services using synthetic fixtures and adapter stubs.

- **Core Focus**: Confirm-before-ACK delivery, deterministic LLM output gating, and CAS-guarded upload uncertainty protection.
- **Run Mode**: Stdlib-only offline demo (`scripts/demo_offline_pipeline.py`) and 97 offline unit/regression tests; live PostgreSQL, RabbitMQ, Redis, OpenAI SDK, `yt-dlp`, and `biliup` integrations require external infrastructure.
- **Jump to**: [Architecture](#architecture) · [Quick Start](#quick-start) · [Verification](#verification)

---

> [!NOTE]
> **开源范围说明（Public Showcase Scope）**：本仓库为 **Media Pipeline** 的**核心开源与独立可运行展示模块**，聚焦呈现多阶段异步消费者的控制流、消息确认边界、模型输出验收与上传状态保护。为确保零外部密钥与零中间件依赖即可在本地完整复现，外部数据库、消息队列、Redis、模型 SDK 与下载/上传 CLI 边界均抽象为可插拔接口并可在离线模式下运行；原业务翻译提示词、具体频道与运营策略及生产凭据保留在私有环境，不随本仓库公开。

### 能力与公开边界

| 能力模块 | 当前仓库状态 | 说明与代码边界 |
| --- | --- | --- |
| 阶段控制核与状态守卫 | ✅ 已公开且可离线运行 | 翻译/下载/上传消费者主控、重试与死信路由、字段/路径校验、CAS 抢占与 `upload_uncertain` 保护（见 [src/project/template_mq_consumer.py](src/project/template_mq_consumer.py)、[src/translator.py](src/translator.py)、[src/downloader.py](src/downloader.py)、[src/uploader.py](src/uploader.py)） |
| 离线测试与合成演示 | ✅ 已公开且可离线运行 | 97 项离线单元测试、6 个合成任务样例及可追溯 JSONL 事件演示（见 [tests/](tests/)、[scripts/demo_offline_pipeline.py](scripts/demo_offline_pipeline.py)） |
| 外部依赖适配器与容器参考 | 🧪 离线模拟适配器 | 保留 PostgreSQL / RabbitMQ / Redis / OpenAI SDK / `yt-dlp` / `biliup` 真实契约与 Docker/Compose 参考配置，离线演示以内存模拟实现（见 [src/adapter/](src/adapter/)、[docker-compose.yml](docker-compose.yml)、[Dockerfile](Dockerfile)） |
| 业务策略、频道定义与生产凭据 | 🔒 保留私有 | 已通过 [src/policies/contracts.py](src/policies/contracts.py) 解耦，公开仓库仅保留通用示例策略 [src/policies/example.py](src/policies/example.py) |

---

## 业务背景与工程定位

跨平台视频搬运与译制流水线涉及外部抓取、大模型生成、大文件下载与不可逆的外部投稿，任何单点重试失控或状态错位都可能引发重复投稿或坏数据扩散。

- **解决的核心痛点**：避免将大模型不可控输出直接放行至下游、避免盲目重试外部投稿造成重复发布、并在消息确认失败或进程中断时保住错误现场与本地媒体文件。
- **为什么需要工程化边界**：将业务策略（提示词与投稿标签）与通用控制内核（重试预算、死信路由、CAS 状态守卫、结构化日志）分离，既便于隔离测试全部异常路径，也让关键风控逻辑具备可审计性。

---

<a id="architecture"></a>
## 系统架构与数据流

```mermaid
flowchart LR
    subgraph Stage1["1. Ingest (Online Entry)"]
        Fetch["InfoFetcher<br/>status: fetched"]
    end

    subgraph OfflineCore["2-4. Worker Control Core (Verified Offline via Synthetic Fixtures)"]
        direction LR
        QTrans(["video_to_translate"]) --> Trans["Translator<br/>Validate JSON & Schema<br/>status: translated"]
        QDown(["video_to_download"]) --> Down["Downloader<br/>MP4 + PNG Media<br/>status: downloaded"]
        QUp(["video_to_upload"]) --> Up["Uploader (Single Replica)<br/>Pre-check -> CAS uploading<br/>status: uploaded"]

        Trans -->|"Validated"| QDown
        Down -->|"Saved"| QUp
        Up -->|"ID Persisted -> Cleanup"| Done["Done<br/>Local Files Cleaned"]

        Trans -->|"Retry 1-2"| RTrans(["video_to_translate.retry"])
        RTrans -.->|"TTL Requeue"| QTrans
        Trans -->|"Attempt 3 / Permanent"| DLQTrans(["dead_translate_queue"])

        Down -->|"Retry 1-2"| RDown(["video_to_download.retry"])
        RDown -.->|"TTL Requeue"| QDown
        Down -->|"Attempt 3"| DLQDown(["dead_download_queue"])

        Up -->|"Pre-check Failed"| DLQUp(["dead_upload_queue"])
        Up -->|"Timeout / Uncertain /<br/>DB Commit Failed"| Manual(["manual_review_upload_queue<br/>status: upload_uncertain<br/>Files Preserved"])
    end

    subgraph Adapters["Pluggable External Boundaries (Stubbed in Offline Demo)"]
        PG[("PostgreSQL<br/>State & Metadata")]
        MQ[("RabbitMQ<br/>Confirm-Before-ACK")]
        Redis[("Redis<br/>Lua Token Bucket")]
        ExtCLI["OpenAI SDK / yt-dlp / biliup"]
    end

    Fetch --> QTrans
    OfflineCore -.->|"Adapter Interfaces"| Adapters
```

更详细的模块边界、上传保护时序图、架构决策记录（ADR）与运维处置手册见 [docs/architecture.md](docs/architecture.md)。

---

## 核心工程亮点

1. **先确认发布再 ACK，重试计数持久化回消息体**
   - **工程挑战**：消费者重启或连接抖动时，内存计数会丢失；若先 ACK 原消息再投递下游或重试队列，一旦发布失败将直接丢单。
   - **设计裁定**：消费者由连接线程维护心跳、工作线程处理单条任务并通过 `add_callback_threadsafe` 回传指令；必须等待下游/重试/死信队列的发布确认（Publisher Confirm）成功后才 `basic_ack` 原消息，确认失败则 `basic_nack(requeue=True)`；每阶段失败次数随消息体递增携带，默认上限 3 次。
   - **代码与验证**：实现入口 [MqConsumerTemplate](src/project/template_mq_consumer.py) ｜ [MqManager](src/adapter/mq_manager.py) ｜ 回归测试 [test_batch1_reliability.py](tests/test_batch1_reliability.py) ｜ 样例 [sample_videos.json](fixtures/sample_videos.json)

2. **模型只产出内容，程序做确定性结构验收与有限失败预算**
   - **工程挑战**：LLM 可能返回缺失字段、非法 JSON 或包含路径穿越字符的标题；同时若 SDK 内部自动重试与队列业务重试叠加，会导致调用次数指数放大。
   - **设计裁定**：显式配置 OpenAI SDK `max_retries=0` 与任务内正有限 HTTP 超时（`TRANSLATE_REQUEST_TIMEOUT_SEC` 默认 `60` 秒），将失败分类为有限重试、永久死信（如 401/403/配置错误）并剥离敏感异常原文；翻译前置采用 Redis Lua 原子令牌桶且采取 `fail-closed` 策略（Redis 不可用时暂停退避并重排原消息，不消耗业务重试预算）；模型输出经 `validate_translation_output` 严格校验后才落库进入下载。
   - **代码与验证**：实现入口 [VideoTranslator](src/translator.py) ｜ [request_translation](src/adapter/model_gateway.py) ｜ [validate_translation_output](src/utils/validators.py) ｜ [RedisRateLimiter](src/adapter/rate_limiter.py) ｜ 回归测试 [test_s2_2_model_and_upload.py](tests/test_s2_2_model_and_upload.py)、[test_batch2_ai_upload_redis.py](tests/test_batch2_ai_upload_redis.py)

3. **参数预检早于 CAS 抢占，上传未决保留文件并确认落库后清理**
   - **工程挑战**：视频上传属于外部不可逆副作用，若尚未确认凭据与命令合法性就抢占状态，或上传超时后直接重传/删除本地媒体，会导致重复投稿或丢片。
   - **设计裁定**：在单副本假设下，上传前先校验本地 MP4/PNG 路径、Cookies 认证文件与完整 CLI 参数，前置失败直接入 `dead_upload_queue` 且不抢占状态；随后通过数据库 CAS（`downloaded -> uploading`）抢占意图；若 CLI 超时、无确认平台 ID 或崩溃恢复发现 `uploading`，统一转 `upload_uncertain` 并投递 `manual_review_upload_queue`，完整保留本地文件；仅当解析到平台视频 ID 且 `uploaded` 状态成功落库后才清理本地媒体（清理失败仅记 WARNING，不回滚已提交状态也不再重复上传）。
   - **代码与验证**：实现入口 [VideoUploader](src/uploader.py) ｜ [DbOperator](src/adapter/db_operator.py) ｜ 回归测试 [test_s2_2_model_and_upload.py](tests/test_s2_2_model_and_upload.py)、[test_batch2_ai_upload_redis.py](tests/test_batch2_ai_upload_redis.py)

---

## 代表场景与真实输出

> 以下输入输出均来自本仓库 **离线合成数据**（[fixtures/sample_videos.json](fixtures/sample_videos.json)）的真实本地运行记录，外部依赖由离线内存适配器模拟，无真实密钥或生产库调用。

| 场景 ID | 触发条件 | 最终数据库状态与队列去向 | 本地媒体文件处置 |
| --- | --- | --- | --- |
| `demo_ok_001` | 有效模型译文、模拟下载产物及有效模拟平台回执 `BV1demo00001` | 翻译 → 下载 → 上传三阶段完成，状态为 `uploaded` | 确认落库后自动清理 MP4 与 PNG |
| `demo_llm_bad_002` | 模型模拟器持续返回非法字段 | 尝试 1、2 进入 `video_to_translate.retry`，尝试 3 投递 `dead_translate_queue`，未进入下载，保留 `fetched` | 未生成媒体文件 |
| `demo_up_unknown_005` | 模拟上传 CLI 执行超时（`timed_out=True`） | 状态写入 `upload_uncertain`，投递 `manual_review_upload_queue` | 完整保留 `.mp4` 与 `.png` 等待人工核查 |

> 下方三段 JSON 为关键字段与核心阶段事件节选（省略时间戳等辅助字段；`demo_llm_bad_002` 完整 5 条轨迹另含 2 条 `RedisRateLimiter` 限流等待事件，`demo_up_unknown_005` 完整 4 条轨迹含前置翻译与下载记录，均可由下方 `trace_video.py --json` 原样复现）。

### 场景 A：正常业务闭环（`demo_ok_001`）

```json
{
  "video_id": "demo_ok_001",
  "skipped_lines": 0,
  "events": [
    {
      "stage": "VideoTranslator",
      "event": "stage_completed",
      "outcome": "success",
      "attempt": 1,
      "queue": "video_to_translate",
      "next_queue": "video_to_download"
    },
    {
      "stage": "VideoDownloader",
      "event": "stage_completed",
      "outcome": "success",
      "attempt": 1,
      "queue": "video_to_download",
      "next_queue": "video_to_upload"
    },
    {
      "stage": "VideoUploader",
      "event": "stage_completed",
      "outcome": "success",
      "attempt": 1,
      "queue": "video_to_upload",
      "next_queue": null,
      "platform_video_id": "BV1demo00001"
    }
  ]
}
```

### 场景 B：非法模型输出（`demo_llm_bad_002`）与上传结果未决（`demo_up_unknown_005`）

- **`demo_llm_bad_002`（第 1、2 次进入重试队列，第 3 次入死信且零下载事件）**：

```json
{
  "video_id": "demo_llm_bad_002",
  "skipped_lines": 0,
  "events": [
    {
      "stage": "VideoTranslator",
      "event": "stage_retry_scheduled",
      "outcome": "retryable_failure",
      "attempt": 1,
      "queue": "video_to_translate",
      "next_queue": "video_to_translate.retry",
      "error_type": "ModelOutputInvalid"
    },
    {
      "stage": "VideoTranslator",
      "event": "stage_retry_scheduled",
      "outcome": "retryable_failure",
      "attempt": 2,
      "queue": "video_to_translate",
      "next_queue": "video_to_translate.retry",
      "error_type": "ModelOutputInvalid"
    },
    {
      "stage": "VideoTranslator",
      "event": "stage_dead_lettered",
      "outcome": "retryable_failure",
      "attempt": 3,
      "queue": "video_to_translate",
      "next_queue": "dead_translate_queue",
      "error_type": "ModelOutputInvalid"
    }
  ]
}
```

- **`demo_up_unknown_005`（上传超时转人工核查并保留本地文件）**：

```json
{
  "stage": "VideoUploader",
  "event": "stage_uncertain",
  "outcome": "uncertain_failure",
  "attempt": 1,
  "queue": "video_to_upload",
  "next_queue": "manual_review_upload_queue",
  "error_type": "UploadExecutionUncertain",
  "error_message": "biliup execution failed (timed_out=True, rc=None): timed out",
  "files_preserved": true,
  "timed_out": true
}
```

---

<a id="quick-start"></a>
## 快速开始（Quick Start）

> 下列命令均在项目根目录独立测试通过。离线演示仅依赖 Python 3.11 标准库；安装开发测试工具首次需联网，安装完成后静态检查、测试与演示均在离线环境运行。

### 1. 运行前提
- `Python 3.11+`（离线演示无需安装第三方包，无需数据库或外部凭据）。
- 静态检查与自动化测试需安装锁定开发依赖（`requirements-dev.txt`）。

### 2. 运行离线代表演示与事件查询

```bash
demo_dir="$(mktemp -d)"
MEDIA_BASE_DIR="$demo_dir" python3 -B scripts/demo_offline_pipeline.py --work-dir "$demo_dir"

# 按 video_id 查询同一次演示的 JSON 事件轨迹
python3 -B scripts/trace_video.py --log "$demo_dir/logs/pipeline_events.jsonl" --video-id demo_ok_001 --json
python3 -B scripts/trace_video.py --log "$demo_dir/logs/pipeline_events.jsonl" --video-id demo_llm_bad_002 --json
python3 -B scripts/trace_video.py --log "$demo_dir/logs/pipeline_events.jsonl" --video-id demo_up_unknown_005 --json
```

- `--work-dir` 仅接受新目录或空目录；省略该参数时脚本会自动创建并在退出时清理临时目录（可传 `--keep-artifacts` 保留）。
- 配置说明：程序从进程环境变量读取配置，**不会自动加载 `.env` 文件**；默认离线演示无需任何密钥或 `.env` 文件。如需对接真实中间件，请参考 [.env.example](.env.example) 与 [docs/contracts.md](docs/contracts.md) 的变量表自行导出环境变量。

### 3. 安装开发依赖并运行静态检查与测试

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-dev.txt

export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONDONTWRITEBYTECODE=1
export MEDIA_BASE_DIR="$(mktemp -d)"

python -m ruff check src scripts tests
python -m ruff format --check src scripts tests
python -B -m pytest -ra -p no:cacheprovider
```

### 4. 可选：Docker 容器内离线演示（断网隔离）

```bash
docker build -t media-pipeline:local .
docker run --rm --network none \
  -e PROCESS_TYPE=demo_offline \
  -e MEDIA_BASE_DIR=/tmp/mp_docker_demo \
  media-pipeline:local
```

> 说明：`Dockerfile` 已安装 `ffmpeg` 与 `requirements.txt` 依赖，但未预装 `biliup`（上传容器需按实际部署需求自行挂载或构建 `biliup`）。

### 5. 清理临时演示产物

```bash
rm -rf "$demo_dir" "$MEDIA_BASE_DIR"
```

---

<a id="verification"></a>
## 验证范围与测试矩阵

| 核心业务风险场景 | 测试文件 | 实际执行方式 | 边界说明 |
| --- | --- | --- | --- |
| 发布确认优先于 ACK、三次失败预算、线程隔离与状态单调性 | [tests/test_batch1_reliability.py](tests/test_batch1_reliability.py) | 离线单元测试（内存队列/DB 模拟） | 覆盖重试/死信确认失败 NACK 重排、mid-flight 断连与采集 DB 阻断 |
| 模型 JSON/路径越界验收、Redis 共享限流与 `fail-closed` 退避 | [tests/test_batch2_ai_upload_redis.py](tests/test_batch2_ai_upload_redis.py) | 离线单元测试（内存 Redis/CLI/LLM 模拟） | 覆盖路径穿越拦截、双 worker 限流、上传超前检查与崩溃恢复 |
| 阶段 JSONL 日志追踪、离线演示闭环与非空 `--work-dir` 防护 | [tests/test_batch3_observability_and_delivery.py](tests/test_batch3_observability_and_delivery.py) | 离线端到端演示 + 子进程回归测试 | 覆盖 7 组演示断言、Schema/Compose 存在性及非空目录退出码 2 保护 |
| `video_id` 边界正则、显式频道输入门禁与私有目录隔离 | [tests/test_s2_1_public_defaults.py](tests/test_s2_1_public_defaults.py) | 离线单元测试 + 进程审计钩子隔离测试 | 覆盖空白/越界 ID 拒绝、默认策略可用性（阻断私有路径回读） |
| SDK `max_retries=0` 与超时配置、上传 CAS 前置检查与清理失败隔离 | [tests/test_s2_2_model_and_upload.py](tests/test_s2_2_model_and_upload.py) | 离线单元测试（SDK 构造/异常模拟） | 覆盖 `with_options` 预算、敏感日志脱敏、CAS 抢占失败与落库后清理失败 |

- **当前已验证范围**：
  - 本机 Python 3.11.9 独立环境通过 `ruff check`（0 错误）、`ruff format --check`（27 个文件格式合规）、`pytest` 全量 **97 passed**（0 failed / 0 error / 0 skipped / 0 xfailed）及离线演示 7 组断言；
  - 本机 `docker build` 成功（Docker `27.3.1`，镜像体积 `616MB`，容器内 `Python 3.11.11`、`ffmpeg 5.1.9-0+deb12u1`，`pika`/`psycopg2`/`openai`/`redis` 导入 `deps_import=OK`），容器 `/app` 核查 `.private`、`database`、`k8s`、`etc/cookies.txt`、`etc/video_data.json`、`docs/reports` 6 类敏感路径均 `OK absent`，且 `docker run --rm --network none -e PROCESS_TYPE=demo_offline -e MEDIA_BASE_DIR=/tmp/mp_docker_demo <image>` 在 OS 级断网隔离下通过全部 7 组断言；
  - 远端 GitHub Actions `Offline CI`（`build.yml`）已实跑通过（见 https://github.com/evrbloom/media-pipeline/actions/workflows/build.yml ；完整记录见 [docs/verification.md](docs/verification.md)）。
- **尚未覆盖 / 需真实环境联调**：[Dockerfile](Dockerfile) 未预装 `biliup`；[docker-compose.yml](docker-compose.yml) 真实 PostgreSQL / RabbitMQ / Redis 服务联调、真实 OpenAI SDK HTTP 传输及 `yt-dlp` / `biliup` 平台实测均仍待验证。

---

## 项目结构与深度文档

```text
media-pipeline/
├── .github/workflows/build.yml        # 离线 CI 工作流（Ruff + pytest + 离线演示）
├── .env.example                       # 全量 39 项环境变量示例模板
├── Dockerfile                         # 参考镜像定义（未预装 biliup）
├── docker-compose.yml                 # 本地中间件联调参考编排
├── entrypoint.sh                      # 多角色容器统一入口脚本
├── LICENSE                            # MIT 开源许可证
├── CHANGELOG.md                       # 版本演进记录
├── requirements.txt                   # 运行时直接依赖锁版本
├── requirements-dev.txt               # 开发与 CI 静态检查/测试依赖锁版本
├── ruff.toml / pytest.ini             # Ruff 与 pytest 工具配置
├── docs/
│   ├── architecture.md                # 模块边界、上传保护时序图、3 项 ADR 与运维手册
│   ├── contracts.md                   # 消息/状态机契约、39 项环境变量与错误分类
│   └── verification.md                # 验证边界、复现命令、测试基线与未覆盖项
├── etc/
│   ├── create_table.sql               # PostgreSQL 初始 Schema
│   └── migrations/001_add_pipeline_tracking.sql
├── fixtures/sample_videos.json        # 6 个合成视频测试夹具
├── scripts/
│   ├── demo_offline_pipeline.py       # 零依赖离线全链路演示脚本
│   ├── demo_real_middleware.py        # 真实中间件联调探针（外部平台仍为模拟）
│   └── trace_video.py                 # JSONL 阶段事件按 ID 查询工具
├── src/
│   ├── adapter/                       # DB / MQ / Redis / Model / CLI 适配器
│   ├── modules/                       # 数据实体、枚举与结构化错误类型
│   ├── policies/                      # 策略契约协议与通用示例策略
│   ├── project/template_mq_consumer.py# 线程隔离与确认发布消费者基类
│   ├── utils/                         # 配置加载、日志追踪、校验器与 ID 规则
│   ├── infofetcher.py                 # 阶段 1：显式频道元数据采集入口
│   ├── translator.py                  # 阶段 2：限流、模型调用与译文验收
│   ├── downloader.py                  # 阶段 3：媒体与封面下载及路径守卫
│   └── uploader.py                    # 阶段 4：前置检查、CAS 抢占与未决保护
└── tests/                             # 5 个离线测试套件（共 97 个用例）
```

| 文档 | 内容摘要 |
| --- | --- |
| [docs/architecture.md](docs/architecture.md) | 模块边界、上传保护 Mermaid 时序图、3 项工程决策权衡（ADR）、失败去向与人工处置手册 |
| [docs/contracts.md](docs/contracts.md) | 队列消息结构、Mermaid 任务状态流转图、错误分类与全部 39 项环境变量配置契约 |
| [docs/verification.md](docs/verification.md) | 真实与模拟验证边界、可复现命令、测试基线结果与容器/联调未覆盖项 |
| [CHANGELOG.md](CHANGELOG.md) | 未发布与演进变更记录 |

---

## 已知边界与演进方向

### 当前已知边界
- **跨存储事务窗口**：数据库写库、RabbitMQ 消息发布确认与 `basic_ack` 为各自独立提交；极端崩溃时存在重复投递或状态领先于队列消息的窗口，系统**不宣称** `exactly-once` 或包含 Outbox 事务表。
- **上传单副本假设**：上传阶段的 `downloaded -> uploading` CAS 状态守卫面向单实例消费者设计；当前未实现分布式租约或外部平台幂等查重接口。
- **实时与容器验证边界**：镜像构建、`--network none` 容器内离线演示以及远端 GitHub Actions `Offline CI`（`build.yml`）均已验证通过，但 `Dockerfile` 未预装 `biliup`；`docker-compose.yml` 真实中间件联调以及真实 OpenAI SDK/下载/投稿平台调用仍待验证。

### 后续演进方向
- 在隔离联调环境中完成 PostgreSQL、RabbitMQ、Redis 真实中间件集成验收与容器端到端构建测试。
- 为数据库状态提交与下游消息发布补充 Outbox 模式或幂等中继，进一步收窄崩溃恢复窗口。
- 提供受状态守卫约束的人工核查恢复/重放 CLI 工具，闭环处理 `dead_*_queue` 与 `manual_review_upload_queue` 任务。

---

## 工程协作与许可说明

**Engineering & AI Workflow Note**：本项目核心领域的业务抽象、数据与状态契约设计、异常边界裁定以及自动化验收用例均由作者主导定义；开发过程中结合 AI 编码助手加速局部模块实现、模板代码重构与文档整理，所有合入公开仓库的代码均经过作者人工审查及本地测试闭环验证。

- **License**：本项目公开原创代码采用 [MIT License](LICENSE) 开源。
- **Third-Party Tools Notice**：本项目未内置第三方运行时工具 `yt-dlp`、`ffmpeg` 与 `biliup`（仅在源码与配置中保留调用接口及文档说明），部署与运行上述工具时请自行遵守其各自许可证条款。
