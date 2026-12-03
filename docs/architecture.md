# 架构设计与工程权衡（Architecture & Design Trade-offs）

本文档说明 **Media Pipeline** 公开核心的模块边界、上传保护时序、核心架构决策（ADR）以及故障去向与人工处置手册。

---

## 1. 模块边界（Public Core vs. Adapters vs. Excluded）

| 分层 | 包含模块 / 目录 | 职责与执行边界 |
| --- | --- | --- |
| **公开核心域（Public Core）** | `src/infofetcher.py`、`src/translator.py`、`src/downloader.py`、`src/uploader.py`、`src/project/template_mq_consumer.py`、`src/modules/`、`src/utils/` | 真实执行的四阶段控制流、消息重试预算、JSON/路径/ID 确定性校验、CAS 意图抢占与 `upload_uncertain` 文件保留保护 |
| **边界适配器与策略契约（External Adapters & Policy Contracts）** | `src/adapter/`（`db_operator.py`、`mq_manager.py`、`rate_limiter.py`、`model_gateway.py`、`system_invoker.py`）、`src/policies/` | 定义 PostgreSQL、RabbitMQ、Redis、OpenAI SDK、`yt-dlp`/`biliup` 及业务策略接口契约；离线测试与演示以内存模拟实现，公开仓库策略默认使用 [ExampleMediaPolicy](../src/policies/example.py) |
| **未公开 / 私有边界（Excluded）** | 原业务提示词、具体频道定义、投稿标签/分区策略、生产环境凭据与历史业务数据 | 已通过 [MediaPolicy](../src/policies/contracts.py) 协议解耦；真实采集需显式传入 `--channel-id` 与 `--channel-name` |

---

## 2. 核心执行与异常保护流程（上传阶段）

上传是全链路中唯一产生外部不可逆投稿副作用的阶段，因此强制执行“前置参数与文件检查 → 单调 CAS 抢占 → 结果未决保留现场 → 确认落库后再清理”保护流程：

```mermaid
sequenceDiagram
    autonumber
    participant MQ as "RabbitMQ (video_to_upload)"
    participant Up as "Uploader (Single Replica)"
    participant DB as "PostgreSQL"
    participant CLI as "Upload CLI (biliup / Stub)"
    participant FS as "Local Media (MP4 & PNG)"
    participant QOut as "dead_upload / manual_review"

    MQ->>Up: "Deliver upload task (prefetch=1)"
    Up->>DB: "Load record & check current status"
    alt "Pre-check fails (missing file / cookies / invalid argv)"
        Up->>QOut: "Publish dead_upload_queue (confirm)"
        Up-->>MQ: "basic_ack (status stays downloaded; no CLI call)"
    else "Record already uploading (crash recovery)"
        Up->>DB: "Update status = upload_uncertain"
        Up->>QOut: "Publish manual_review_upload_queue (confirm)"
        Up-->>MQ: "basic_ack (files preserved)"
    else "Record is downloaded"
        Up->>DB: "CAS claim: downloaded -> uploading"
        Up->>CLI: "Invoke upload subprocess"
        alt "Timeout / subprocess error / exit 0 without platform ID"
            Up->>DB: "Mark status = upload_uncertain"
            Up->>QOut: "Publish manual_review_upload_queue (confirm)"
            Up-->>MQ: "basic_ack (files preserved, no blind retry)"
        else "Confirmed platform_video_id parsed"
            Up->>DB: "Persist platform_video_id & status = uploaded"
            alt "DB commit confirmed"
                Up->>FS: "Delete local MP4 & PNG (failure logs WARNING only)"
                Up-->>MQ: "basic_ack"
            else "DB commit failed"
                Up->>QOut: "Publish manual_review_upload_queue with platform ID"
                Up-->>MQ: "basic_ack (files preserved)"
            end
        end
    end
```

### 关键不变量（Invariants）
1. **线程隔离与确认优先于 ACK**：RabbitMQ 连接线程仅负责心跳与确认回调，工作线程执行阶段任务并通过 `add_callback_threadsafe` 提交发布/确认动作；必须在下游、重试、死信或人工队列的发布确认成功后才 `basic_ack` 原消息（见 [src/project/template_mq_consumer.py](../src/project/template_mq_consumer.py)）。
2. **模型零自主路由与敏感日志脱敏**：LLM 仅返回文本，程序统一验收 JSON、类型、非空与路径边界；异常摘要仅输出固定分类，禁止将原始请求、响应、URL、headers 或完整 argv 写入日志或 `last_error`（见 [src/adapter/model_gateway.py](../src/adapter/model_gateway.py)、[src/utils/validators.py](../src/utils/validators.py)）。
3. **上传单副本与清理隔离**：上传阶段在单实例约定下运行；平台 ID 一旦写入 `uploaded` 后，即使本地文件删除失败也不回退数据库状态，也不再发起重复上传（见 [src/uploader.py](../src/uploader.py)、[src/adapter/db_operator.py](../src/adapter/db_operator.py)）。

---

## 3. 核心设计权衡（Architecture Decision Records）

### ADR-01：先确认发布再 ACK，并将重试计数持久化回消息体

- **背景与问题**：单靠进程内存记录重试次数会在 worker 重启后丢失；若在处理完成后先 `basic_ack` 再向下一阶段或重试队列发布消息，发布失败时任务会静默丢失。
- **最终选择**：由消费者基类统一维护各阶段非负整数重试计数（默认预算 3 次），第 1、2 次可重试失败将计数加 1 后重新发布到 `.retry` 延迟队列（上传阶段基础设施重试回原队列），第 3 次耗尽投递 `dead_*_queue`；所有目标队列开启 Publisher Confirm，确认成功后再 `basic_ack` 原消息，确认失败则 `basic_nack(requeue=True)`。
- **放弃的备选方案**：放弃仅依赖 RabbitMQ 自动 DLX 计数或内存计数器，也未引入重型数据库 Outbox 表与独立中继守护进程。
- **代价与剩余边界**：数据库写入、RabbitMQ 发布与 `basic_ack` 为各自独立的操作，存在提交窗口；在极端崩溃时消息可能被重投并重复进入阶段守卫逻辑，系统不宣称跨存储 `exactly-once`。
- **代码与验证依据**：[src/project/template_mq_consumer.py](../src/project/template_mq_consumer.py)、[src/adapter/mq_manager.py](../src/adapter/mq_manager.py) ｜ [tests/test_batch1_reliability.py](../tests/test_batch1_reliability.py)（`test_failed_retry_or_dead_letter_publish_requeues_before_ack`）

### ADR-02：模型只产出文本，程序做确定性验收与独立重试/限流预算

- **背景与问题**：大模型输出可能出现格式损坏、缺少关键字段或包含危险路径字符；此外 OpenAI 官方 SDK 默认自带内部重试，若与消费者的 3 次业务重试叠加会导致单次失败触发倍增调用；多翻译 worker 并发时还需共享接口配额。
- **最终选择**：
  - 关闭 SDK 内部重试（构造参数及 `with_options` 显式设置 `max_retries=0`），在任务执行期校验 `TRANSLATE_REQUEST_TIMEOUT_SEC` 为正有限秒数（默认 `60`），非法配置保留到翻译死信而不阻止模块导入；
  - 将错误明确分类为有限业务重试（模型输出无效、连接/HTTP 超时、408/409/429、5xx 或未知 HTTP 状态）与直接死信（缺 SDK/Key/空模型、401/403、不可恢复的 400/404/405/413/415/422）；
  - 翻译前通过 Redis Lua 令牌桶获取共享额度，Redis 不可用时采取 `fail-closed` 策略暂停退避并重排原消息，不消耗业务失败预算；
  - 对模型输出执行 JSON 剥离、类型/非空与 `video_id` 路径安全检查后再写入数据库。
- **放弃的备选方案**：放弃开启 SDK 自动重试，放弃允许 Redis 故障时 `fail-open` 直通模型调用，也未在日志中保存完整异常栈或响应原文。
- **代价与剩余边界**：HTTP 超时仅约束单次请求传输，并非整个任务的硬截止时间；Redis 等待、连接重投或发布确认失败均另计，不保证历史总调用绝对不超过 3 次。SDK `openai==1.59.6` 的构造参数、`with_options` 与异常继承链已对照官方固定 tag（[`v1.59.6/_client.py`](https://github.com/openai/openai-python/blob/v1.59.6/src/openai/_client.py)、[`v1.59.6/_exceptions.py`](https://github.com/openai/openai-python/blob/v1.59.6/src/openai/_exceptions.py)、[`v1.59.6/_base_client.py`](https://github.com/openai/openai-python/blob/v1.59.6/src/openai/_base_client.py)、[`v1.59.6/chat/completions.py`](https://github.com/openai/openai-python/blob/v1.59.6/src/openai/resources/chat/completions.py)）核对，但本地离线环境未安装 `openai`/`httpx`，真实传输行为仍待联调验证。
- **代码与验证依据**：[src/translator.py](../src/translator.py)、[src/adapter/model_gateway.py](../src/adapter/model_gateway.py)、[src/adapter/rate_limiter.py](../src/adapter/rate_limiter.py)、[src/utils/validators.py](../src/utils/validators.py) ｜ [tests/test_s2_2_model_and_upload.py](../tests/test_s2_2_model_and_upload.py)、[tests/test_batch2_ai_upload_redis.py](../tests/test_batch2_ai_upload_redis.py)

### ADR-03：参数预检早于 CAS 抢占，上传未决保留现场并确认落库后清理

- **背景与问题**：一旦启动外部 `biliup` 投稿进程，超时或中断并不代表目标平台没有收到稿件；如果抢占前未校验文件与命令参数，或超时后直接重试/删文件，会造成盲目重传或本地媒体永久丢失。
- **最终选择**：
  - 上传前先校验 MP4/PNG 文件存在性、Cookies 文件路径、策略选项及完整 CLI `argv`，失败时直接投递 `dead_upload_queue` 且不修改数据库 `downloaded` 状态；
  - 通过数据库 CAS 原子将 `downloaded` 更新为 `uploading` 后再调用外部 CLI；若重投或恢复时发现记录已处于 `uploading`，说明前次可能发生崩溃，立即转入 `upload_uncertain` 并投递 `manual_review_upload_queue`；
  - 外部进程异常、超时或退出码 0 但未解析到平台 ID 时，同样标记 `upload_uncertain`、投递人工核查队列并完整保留本地媒体与封面；
  - 仅当解析出确认平台 ID 且 `uploaded` 状态提交数据库成功后才逐个删除本地 MP4/PNG；若清理阶段报错，仅记 WARNING 并在阶段事件中附加 `cleanup_failed_artifacts`，不回滚 `uploaded` 状态也不触发重复上传。
- **放弃的备选方案**：放弃超时自动重传，放弃仅凭 CLI 退出码 0 清理本地文件，也未把 `upload_uncertain` 直接交由通用状态更新接口覆盖。
- **代价与剩余边界**：系统假设上传消费者按单副本运行；若平台 ID 已解析但数据库提交 `uploaded` 失败，记录可能停留在 `uploading`，需运维人工先核对目标平台后再修正数据库并清理残留文件。
- **代码与验证依据**：[src/uploader.py](../src/uploader.py)、[src/adapter/db_operator.py](../src/adapter/db_operator.py) ｜ [tests/test_s2_2_model_and_upload.py](../tests/test_s2_2_model_and_upload.py)、[tests/test_batch2_ai_upload_redis.py](../tests/test_batch2_ai_upload_redis.py)

---

## 4. 故障去向与人工处置手册（Operational Runbook）

> 当前系统未提供自动化恢复控制台或 Outbox 自动重放工具，且普通死信不会强行覆写数据库业务状态；人工恢复前需同时核对数据库记录、原队列、下游队列与目标平台实际状态。

### 4.1 消息去向与数据库状态对照

| 异常情形 | 消息去向 | 数据库状态表现 | 本地文件状态 |
| --- | --- | --- | --- |
| 模型输出不合格、连接/HTTP 超时、408/409/429、5xx | 第 1–2 次发往 `video_to_translate.retry`，第 3 次入 `dead_translate_queue` | 通常保留 `fetched`（不因入死信强行改写 `failed`） | 翻译阶段通常尚无媒体；已有文件不由死信分支删除 |
| 模型缺失/非法配置、401/403、不可恢复的 400/404/405/413/415/422 | 直接投递 `dead_translate_queue`（不自动重投） | 保留上一业务状态 | 不清理文件 |
| 下载失败耗尽（3 次） | 投递 `dead_download_queue` | 通常保留 `translated`（重复下载场景可能已为 `downloaded`） | 保留已有部分文件，待人工核对完整性 |
| 上传前缺文件/Cookies 路径，或策略选项/完整 `argv` 非法 | 直接投递 `dead_upload_queue` | 保留 `downloaded`，不抢占 `uploading` | 保留已有文件，不调用 CLI |
| 已启动上传后失败/超时、退出成功但无确认 ID、崩溃恢复发现 `uploading` | 投递 `manual_review_upload_queue` | 未决写入成功时为 `upload_uncertain` | 完整保留 MP4 与 PNG，禁止自动重传 |
| 平台 ID 已确认，但 `uploaded` 状态提交数据库失败 | 投递 `manual_review_upload_queue`（附平台 ID） | 可能仍为 `uploading`（若提交超时也可能已为 `uploaded`） | 保留本地文件，不凭 CLI 退出码清理 |
| 畸形 JSON 或非法 `video_id` 消息 | 直接投递所在阶段 `dead_*_queue` | 数据库可能无对应记录 | 不涉及 |

> 若平台 ID 与 `uploaded` 状态已成功落库但删除媒体或封面失败，系统会继续尝试删除另一文件、记录 WARNING 并在 JSONL 事件中附加 `cleanup_failed_artifacts` 标记残留文件类型；原消息按成功 ACK，不发起再次上传。

### 4.2 普通死信（`dead_*_queue`）人工处置顺序

1. **隔离与关联查询**：先暂停相关消费者或隔离待处理任务，按 `video_id` 关联死信消息体、数据库当前状态与结构化事件日志，切勿仅凭数据库状态判断队列归宿。
2. **定位固定错误分类**：核对消息 `last_error` 中的固定错误类型与安全摘要；鉴权/配置问题先修正环境配置，下载问题核对工具与网络条件。禁止将原始凭据或完整请求/响应正文复制到工单中。
3. **排查外部副作用与下游状态**：检查是否已产生下游队列消息、较晚阶段状态或外部投稿记录（特别是上传阶段，必须先查目标平台，不能默认失败等于“未执行”）。
4. **受控恢复**：确认无副作用冲突并经审批后恢复任务。由于消息携带已耗尽的计数，原样重投会立即再次进入死信；若需开启新一轮重试，必须显式记录处置决策并重置/调整消息计数。
5. **证据留存与清理**：确认数据库与下游状态恢复正常后，再清理已处置的死信队列副本。

### 4.3 上传未决（`manual_review_upload_queue`）人工处置顺序

1. **冻结自动执行**：保持上传单实例约定，严禁对该任务自动重传，保留本地媒体/封面与人工核查消息。
2. **目标平台优先核验**：使用授权的目标平台查询方式核对是否已生成稿件及对应平台视频 ID，再核对数据库状态（无返回 ID 不代表未发布）。
3. **确认已发布时的收口**：记录可核验的平台 ID，通过受控人工操作更新数据库为 `uploaded`（当前自动化更新接口不直接接受 `upload_uncertain`）；只有平台结果与数据库状态双确认后才允许清理本地文件。
4. **确认未发布时的收口**：先明确解释原执行为何可确定无副作用，经批准后恢复到可上传前置状态并记录处置原因；禁止仅凭超时或退出码直接重传。
5. **无法确认时的保守策略**：保持 `upload_uncertain` 不重试；若连写 `upload_uncertain` 本身也因数据库故障失败，必须按“可能已执行”的最高保守原则人工介入核对。

---

## 5. 源码导航

| 关注点 | 推荐阅读文件 | 说明 |
| --- | --- | --- |
| 消费者主循环与确认机制 | [src/project/template_mq_consumer.py](../src/project/template_mq_consumer.py) | 连接线程与工作线程隔离、`publish_confirm` 后再 `basic_ack` |
| 四阶段业务实现 | [src/infofetcher.py](../src/infofetcher.py)、[src/translator.py](../src/translator.py)、[src/downloader.py](../src/downloader.py)、[src/uploader.py](../src/uploader.py) | 各阶段入口、前置验证、状态跃迁与清理逻辑 |
| 外部依赖适配器 | [src/adapter/db_operator.py](../src/adapter/db_operator.py)、[src/adapter/mq_manager.py](../src/adapter/mq_manager.py)、[src/adapter/rate_limiter.py](../src/adapter/rate_limiter.py)、[src/adapter/model_gateway.py](../src/adapter/model_gateway.py)、[src/adapter/system_invoker.py](../src/adapter/system_invoker.py) | 单调状态更新/CAS、Quorum 队列拓扑、Redis Lua 令牌桶、OpenAI 客户端预算、子进程超控 |
| 确定性校验与策略接口 | [src/utils/validators.py](../src/utils/validators.py)、[src/utils/video_id.py](../src/utils/video_id.py)、[src/policies/contracts.py](../src/policies/contracts.py) | JSON/路径穿越防护、ID 规范化、策略协议边界 |
| 观测日志与工具脚本 | [src/utils/logger.py](../src/utils/logger.py)、[scripts/trace_video.py](../scripts/trace_video.py) | JSONL 阶段事件写入与按 `video_id` 追踪查询 |
