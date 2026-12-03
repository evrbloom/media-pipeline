# 验证边界、复现方法与测试基线（Verification Guide）

本文档说明 **Media Pipeline** 的真实执行与离线模拟边界、独立环境复现步骤、黄金场景样本清单、实测基线统计以及尚未覆盖的联调项。

---

## 1. 验证边界声明（真实执行 vs. 离线模拟）

| 依赖 / 层级 | 当前验证模式 | 说明 |
| --- | --- | --- |
| **消费者主控、状态机与校验逻辑** | 真实执行 | 翻译/下载/上传控制核、重试预算、JSON/路径/`video_id` 校验、CAS 抢占、`upload_uncertain` 保护与 JSONL 事件追踪均执行真实源码 |
| **本地文件系统与结构化事件日志** | 真实读写（临时目录） | 离线演示与单元测试在显式传入的临时目录中真实读写媒体占位文件、假认证文件与 `pipeline_events.jsonl` |
| **Docker 镜像构建与断网容器演示** | 真实构建与隔离运行 | 本机已完成 `docker build`（`616MB`）、`/app` 敏感目录缺失核查及 `--network none` 容器内离线演示 7 组断言 |
| **远端 GitHub Actions（Offline CI）** | 真实执行通过 | 远端 GitHub Actions `Offline CI`（`build.yml`）已实跑通过（见 https://github.com/evrbloom/media-pipeline/actions/workflows/build.yml ） |
| **PostgreSQL / RabbitMQ / Redis / OpenAI SDK / CLI** | 离线模拟适配器（Stub） | 单元测试与 [demo_offline_pipeline.py](../scripts/demo_offline_pipeline.py) 使用内存队列/DB/Redis/模型与子进程模拟，不连真实网络或数据库 |
| **Compose 真实中间件与外部平台** | 未覆盖 / 待真实环境联调 | `docker-compose.yml` 真实中间件联调、真实 `openai` HTTP 传输与 `yt-dlp`/`biliup` 实际调用（镜像未预装 `biliup`）均仍待验 |

---

## 2. 环境准备与完整复现命令

离线演示仅使用 Python 3.11 标准库；静态检查与自动化测试使用独立虚拟环境安装锁定开发依赖（[requirements-dev.txt](../requirements-dev.txt)）：

```bash
# 1. 环境版本确认
python3 --version

# 2. 创建独立虚拟环境并安装锁定开发依赖（首次安装需联网，完成后全离线运行）
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-dev.txt

# 3. 静态检查（Lint 与格式检查）
python -m ruff check src scripts tests
python -m ruff format --check src scripts tests

# 4. 运行自动化测试套件
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONDONTWRITEBYTECODE=1
export MEDIA_BASE_DIR="$(mktemp -d)"
python -B -m pytest -ra -p no:cacheprovider

# 5. 运行代表离线合成演示并按 ID 查询事件轨迹
demo_dir="$(mktemp -d)"
MEDIA_BASE_DIR="$demo_dir" python -B scripts/demo_offline_pipeline.py --work-dir "$demo_dir"
python -B scripts/trace_video.py --log "$demo_dir/logs/pipeline_events.jsonl" --video-id demo_ok_001 --json
python -B scripts/trace_video.py --log "$demo_dir/logs/pipeline_events.jsonl" --video-id demo_llm_bad_002 --json
python -B scripts/trace_video.py --log "$demo_dir/logs/pipeline_events.jsonl" --video-id demo_up_unknown_005 --json

# 6. 清理临时目录
rm -rf "$demo_dir" "$MEDIA_BASE_DIR"
```

---

## 3. 合成样例与黄金场景索引

所有离线演示夹具均来自 [fixtures/sample_videos.json](../fixtures/sample_videos.json)（共 6 条合成任务）：

| 场景 ID | 夹具路径 | 验证目标 | 预期与实测结果 |
| --- | --- | --- | --- |
| `demo_ok_001` | [fixtures/sample_videos.json](../fixtures/sample_videos.json) | 端到端正常闭环 | 翻译 → 下载 → 上传三阶段完成，状态 `uploaded`，模拟平台 ID 为 `BV1demo00001`，本地 MP4/PNG 已清理 |
| `demo_llm_bad_002` | [fixtures/sample_videos.json](../fixtures/sample_videos.json) | 模型输出非法与预算耗尽 | 第 1、2 次进入 `video_to_translate.retry`，第 3 次投递 `dead_translate_queue`（`ModelOutputInvalid`），零下载事件 |
| `demo_up_unknown_005` | [fixtures/sample_videos.json](../fixtures/sample_videos.json) | 上传超时未决与现场保留 | 进入 `upload_uncertain` 并投递 `manual_review_upload_queue`，临时 `.mp4` 与 `.png` 完整保留 |
| `demo_dl_retry_003` | [fixtures/sample_videos.json](../fixtures/sample_videos.json) | 下载阶段重试上限 | 下载连续失败 3 次后进入 `dead_download_queue` |
| `demo_db_fail_004` | [fixtures/sample_videos.json](../fixtures/sample_videos.json) | 数据库写入阻断下游 | 翻译完成后写库失败，不向 `video_to_download` 发布消息，重试耗尽后进入 `dead_translate_queue` |
| `demo_up_crash_006` | [fixtures/sample_videos.json](../fixtures/sample_videos.json) | `uploading` 崩溃恢复保护 | 预置 `status="uploading"` 任务重投时直接转 `upload_uncertain` 并进人工核查队列，保留本地文件 |

---

## 4. 静态检查与测试基线结果

> 所有统计严格采用工具原生口径（`passed / failed / error / skipped / xfailed`），不将演示断言组混入测试用例计数。

| 检查项 / 测试范围 | 执行命令（核心参数） | 运行环境 | 实测时间 | 退出码 | 原生统计结果 |
| --- | --- | --- | --- | ---: | --- |
| Ruff Lint | `python -m ruff check src scripts tests` | macOS / Python 3.11.9 / `ruff 0.11.13` | 2026-12-03 | `0` | `All checks passed!` |
| Ruff 格式检查 | `python -m ruff format --check src scripts tests` | macOS / Python 3.11.9 / `ruff 0.11.13` | 2026-12-03 | `0` | `27 files already formatted` |
| 核心自动化测试套件 | `python -B -m pytest -ra -p no:cacheprovider` | macOS / Python 3.11.9 / `pytest 9.1.1` | 2026-12-03 | `0` | **97 passed**, 0 failed, 0 error, 0 skipped, 0 xfailed |
| 离线代表演示 | `python -B scripts/demo_offline_pipeline.py --work-dir "$demo_dir"` | macOS / Python 3.11.9（标准库） | 2026-12-03 | `0` | `[PASS] All 7 offline demonstration assertions succeeded.` |
| 事件按 ID 查询（×3） | `python -B scripts/trace_video.py --video-id <ID> --json` | macOS / Python 3.11.9（标准库） | 2026-12-03 | `0` | `demo_ok_001`（3 条）、`demo_llm_bad_002`（5 条）、`demo_up_unknown_005`（4 条），`skipped_lines: 0` |
| 容器构建与 `/app` 核查 | `docker build` + 运行时导入与 `/app` 目录检查 | Docker `27.3.1` / `Python 3.11.11` / `ffmpeg 5.1.9-0+deb12u1` | 2026-12-03 | `0` | 镜像 `616MB`；`pika`/`psycopg2`/`openai`/`redis` 导入 `deps_import=OK`；`.private`、`database`、`k8s`、`etc/cookies.txt`、`etc/video_data.json`、`docs/reports` 6 类路径全部 `OK absent` |
| 断网容器离线演示 | `docker run --rm --network none -e PROCESS_TYPE=demo_offline -e MEDIA_BASE_DIR=/tmp/mp_docker_demo <image>` | Docker `27.3.1` / `--network none` OS 级断网 | 2026-12-03 | `0` | 通过全部 7 组离线演示断言 |
| 远端 GitHub Actions（`Offline CI`） | [build.yml](../.github/workflows/build.yml) | GitHub Actions `ubuntu-latest` / `Python 3.11` | 2026-12-04 | `0` | 远端 GitHub Actions `Offline CI`（`build.yml`）已实跑通过（见 https://github.com/evrbloom/media-pipeline/actions/workflows/build.yml ） |

---

## 5. 尚未覆盖环境与已知待验证项

以下能力受限于无真实平台凭据与未启动真实中间件服务的离线边界，**未纳入当前自动化测试覆盖**，部署上线前须在受控隔离环境中另行完成验收：

1. **真实中间件联调（`docker-compose.yml`）**：[docker-compose.yml](../docker-compose.yml) 与 [scripts/demo_real_middleware.py](../scripts/demo_real_middleware.py) 用于后续连接真实 PostgreSQL、RabbitMQ 与 Redis 的局部联调探针（模型与上传命令仍为模拟，下载产物需手动构造）；虽然基础镜像构建与断网容器离线演示已验证通过，但 Compose 真实中间件服务的并发约束、Quorum 队列持久化与 Redis 真实网络超时时序仍待验。
2. **真实 OpenAI SDK、下载与投稿平台验收**：本机与容器均未连接真实外部服务；[Dockerfile](../Dockerfile) 未预装 `biliup`；真实 API 凭据鉴权、传输超时行为、`yt-dlp` 下载及 `biliup` 平台投稿回执格式仍待验。
3. **生产部署与人工重放工具**：上传容器仍需外部准备可用的 `biliup` 二进制与认证文件只读挂载；死信与 `manual_review_upload_queue` 的自动化受控重放工具尚未开发。
