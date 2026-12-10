# 发布说明

## v0.2.3

- **修复 Path 1 工具回传 `ThreadService/RespondServerRequest` 必报 HTTP 400 的根因 Bug**：
  - 将 `result.dynamicToolCallResponse.contentItems` 由裸数组修正为 ASB Proto3 JSON 要求的包装结构 `{ "values": [...] }`，彻底打通 Path 1 原地云端线程续接；消除多步工具链每轮 400 回退重建线程导致的 2–5 秒额外 `Prewarm` 延迟、超长上下文真实缓存未命中以及工具轮估算 `cached = 0` 的问题
  - Path 1 `RespondServerRequest` 失败时主动关闭已打开的 `Attach` 流，并在 `aeon.path1.fallback` 诊断日志补充 `stage` 与脱敏 `error_code`；同时将工具挂起宽限窗口由 `500ms` 调整为 `150ms`
- **消除 CPR 插件流协议与边界校验隐患**：
  - **256 KiB 流信用窗口保护**：对大工具调用参数（`function_call` / `custom_tool_call`）、大段文本和推理增量按 UTF-8 边界切分为 `<= 32 KiB` 分片发送，并对 `.done` 与终态 `response.completed` 实施 `220 KiB` 帧长保护，避免大文件写入等场景触发 `response event exceeds the host stream credit window` 断流
  - **32 KiB 持久化续接上限保护**：`UpstreamContinuation` 自动精简 `tool_meta_map` 并在超过 `28 KiB` 时逐级降级，杜绝大量 MCP 工具导致完成态被 CPR `attach_continuation` 拒绝
  - **终态回调竞态修复**：`TurnCompleted` 分支改为先回收 `standby_guard` 并关闭 `Attach` 流后再发送终态事件，消除流关闭与后台回调竞态
  - **错误字段边界裁剪**：`AsbError::to_upstream_failure` 严格裁剪 `retry_after_ms <= 24h`（防止 7 天周限额重置超时值触发 CPR `invalid_event`）、`status ∈ 400..=599` 与 `code/error_type/message` 长度

## v0.2.2

- **修复多步工具调用链（3 步及以上）必触发 Path 1 回退重建线程的根因 Bug**：
  - 修复 `SessionManager::register_pending_tool_calls` 在第 2 轮工具回传并挂起新工具时，未将第 1 轮已回传的旧工具调用标记为 `answered = true`，导致第 3 轮 Path 1 重复向 ASB 发送旧 `requestId` 的 `RespondServerRequest` 被拒，进而清空挂起状态、反复退回新建 `Prewarm` 线程（造成每两轮锯齿式重建与延迟抖动）
  - 在 `Path 1` 回传循环增加 `answered_request_ids` 双重防护，并支持跳过工具输出之间夹杂的 `reasoning` / `item_reference` 项；同时为 Path 1 回退与未命中补充脱敏诊断日志（`aeon.path1.fallback` / `aeon.path1.miss`）
- **修复工具调用挂起轮“假未命中缓存”与 16 倍虚高计费问题**：
  - 工具调用挂起（`parked_for_tools`）后，在完成 `250ms` 并行工具聚合窗口的基础上，若尚未收到真实 `threadTokenUsageUpdated`，增加最多 `500ms` 的有界宽限等待（收到真实 usage 即刻结束，不空等），显著提高工具轮获取上游真实缓存用量的比例
  - 若宽限期后仍需触发估算兜底（`synthesize_estimated_usage`），不再硬编码 `cached_input_tokens: 0`：对已续接的热云端线程（`prior_in >= 1024`），按 OpenAI 128-token 缓存块向下对齐估算已缓存前缀（严格满足 `cached <= input`），避免将 95%–99% 实际命中的多轮工具链误记为 0% 缓存命中

## v0.2.1

- **新增零计费模式开关（`zeroUsage`，默认关闭）**：
  - 在配置与管理页新增「零计费模式（Token 全部归零）」选项；开启后，走本 Aeon 渠道的所有请求无论上游实际消耗多少 Token，对 CPR 账本（`CanonicalEvent::Usage`）与对外 SSE `response.completed.usage` 均统一上报全 0（`input_tokens` / `cached_tokens` / `output_tokens` / `reasoning_tokens` / `total_tokens` 全为 `0`），使 CPR 与下游网关（如 `sub2api`）均按 `0 费用` 结算
  - 内部多轮会话上下文窗口追踪与历史去重仍保留真实用量，不影响上下文预算与多轮续接稳定性

## v0.2.0

- **修复账号连通性探活（`POST api/probe`）必败的根因**：
  - 请求体由 ASB 不识别的 `{ "includeHidden": false }` 修正为真实 Proto3 协议 `{ "limit": 100 }`
  - 响应体解析修正为兼容 ASB 真实 Proto3 JSON 包装结构 `result.data.values[]` 与 `supportedReasoningEfforts.values[]`（并过滤 `hidden: true` 模型、检查 RPC 级 `error` 字段、记录 `latencyMs` 耗时与上下文窗口元数据）
- **新增一键批量探活与新模型动态发现**：新增 `POST api/probe-all` 接口（并发上限 3，单账号失败不中断整批），管理页支持「一键全部探活」，并在探活结果中自动标出尚未入库的 Codex Cloud 新模型，点击 `+ 模型名` 即可一键加入扩展目录
- **新增自定义扩展模型清单（`extraModels`）**：支持在配置与管理页补充或覆盖内置 8 个模型之外的 Codex Cloud 新模型，保存后自动热发布到 CPR 模型目录与上游适配器，无需等待插件发版
- **新增可选 Standby 预热池（`standbyPrewarm`，默认关闭）**：流式输出期间在当前调用生命周期内并发预热 1 个备用云端线程（TTL 4 分钟，随调用退出立即回收、403 降级时自动淘汰），加速下一轮独立请求的首字响应
- **增强流控、容错与计费兜底**：
  - 监听 CPR `CallCancellation` 与流关闭信号，客户端中途断开时立即中止 `Attach` 流并尽力发送 `InterruptTurn`，避免继续消耗云端额度
  - 完善 `429` 额度耗尽分类（同时检查 `codexErrorInfo` / `error.type` / `error.code` / `message` 中的 `usage_limit` / `quota`），并解析 `Retry-After` 响应头及 `resets_in_seconds` / `retry_after_ms` 供 CPR 精准冷却账号
  - 常规 `TurnCompleted` 若上游漏推 `threadTokenUsageUpdated`，同样触发保守估算 Token 兜底，避免个别请求落成 `0 token / $0`
- **管理页与代码清理**：模型卡片新增一键复制对外模型名、状态卡展示最近后台对账时间，并清理 `v0.1.2` 移除中间件后残留的死代码

## v0.1.5

- 修复 Codex Cloud ASB（Proto3 JSON）将 `int64` Token 计数字段序列化为字符串（如 `"120"`）时，原 `Value::as_u64()` 解析返回 `None` 导致 `inputTokens` / `outputTokens` / `cachedInputTokens` / `modelContextWindow` 全落为 `0`、CPR 账本不计费（显示 `$0 / 0 token`）的问题
- 同步兼容字符串/数字解析 `serverRequest.id.integer` 与错误状态码，并对 `cachedInputTokens` / `cacheWriteInputTokens` 做 `<= inputTokens` 边界保护，避免被 CPR 计费校验丢弃

## v0.1.4

- 修复在 CPR `v3.62.0` 中 `生效 OAuth 账号` 始终为 `0`、分组卡片下 `可用 OAuth` 始终为 `0` 的根因：CPR 的 `host.data.accounts.list`（Postgres `list_plugin_accounts`）未加载账号分组关联，返回的 `group_ids` 恒为空；现改由 `/api/admin/accounts?provider=openai` 分页读取真实分组归属（失败时仍回退 `host.data.accounts.list`），勾选分组后即可正确纳入全部可用 OAuth 账号并注册 Aeon 适配器与模型目录

## v0.1.3

- 新增可配置对外模型前缀 `modelPrefix`（默认 `aeon/`），发布的模型名为 `aeon/gpt-6.2-sol` 等，与 CPR 原生同名模型严格隔离；CPR 路由时会自动将候选账号收窄至已开启 Aeon 分组的 OAuth 账号，杜绝请求误落到普通 ChatGPT 链路触发原生限额 429
- 发往 Codex Cloud ASB（`Prewarm` / `AddUserMessage`）前自动去除模型前缀，响应中回显客户端请求的带前缀模型名
- 管理页新增「模型前缀」输入框（留空则不加前缀），并在模型目录卡片中同时展示对外调用名与上游模型名

## v0.1.2

- 移除全局 `middleware`（`request` 阶段）和 `scheduler` 能力声明，彻底避免插件默认绑定全站普通模型请求并拷贝大请求正文导致的网关卡顿与阻塞；现在插件仅在命中已发布的 8 个 Aeon 模型时介入，对所有普通 Codex/OpenAI 请求零经过、零延迟
- 将插件进程切换为多线程 Tokio Runtime，提升多路并发 Aeon 流式响应吞吐

## v0.1.1

- 修复调用 CPR 管理接口（`/api/admin/account-groups/options`、`/api/admin/plugins/instances`）时响应信封解析与 CPR 真实 `{ code: 200, message, data }` 格式不一致，导致管理页加载分组报 502 的问题
- 为分组选项拉取补充完整分页支持（每页 200 条）

## v0.1.0

- 首次发布 `milesians.cpr-codex-aeon`（Codex Aeon 上游适配器）
- 支持按 CPR 账号分组为 OpenAI OAuth 账号开启 Codex Cloud `aeon_child` 上游链路（`Prewarm` → `Attach` NDJSON → `AddUserMessage` / `RespondServerRequest`）
- 原生发布 8 个 Aeon 模型目录（`gpt-6.2-sol`、`gpt-6.2-astra`、`gpt-6.1-terra`、`gpt-6.1-sol`、`gpt-6-sol`、`gpt-6-luna`、`gpt-6-astra`、`gpt-5.6-luna`），同时覆盖 `/v1/responses` 与 `/v1/chat/completions`
- 支持 `previous_response_id` 持久化续接、无状态多轮会话线程复用、原生动态工具调用闭环（含 `local__` 云端内置工具冲突规避）以及多账号工具回传调度亲和
- 支持后台 `maintenance` 自动跟踪分组内启用 OpenAI OAuth 账号变化并热更新注册
- 提供极简管理页：一键勾选分组、查看生效账号与模型、配置默认思考/速度档位、在线探活账号连通性
