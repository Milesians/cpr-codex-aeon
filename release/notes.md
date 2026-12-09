# 发布说明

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
