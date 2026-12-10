# Codex Aeon 上游适配器（CPR 插件）

[Codex Proxy RS](https://github.com/zyycn/codex-proxy-rs)（CPR）原生上游适配器插件（ID `milesians.cpr-codex-aeon`，要求 CPR `>=3.62.0, <4.0.0`）。

将 Codex Cloud App Server Backend（`https://codex-cloud-backend.chatgpt.com/grpc`）的 `aeon_child` 流式协议（`Prewarm` → `Attach` NDJSON → `AddUserMessage` / `RespondServerRequest`）原生接入 CPR，**按 CPR 账号分组开关控制哪些 OpenAI OAuth 账号走 Aeon 链路**。

## 核心特性

- **带前缀严格分流、与原生模型互不冲突**：默认以 `aeon/` 前缀发布 8 个 Aeon 模型（可在管理页修改或留空），调用 `aeon/gpt-6.2-sol` 时 CPR 仅从已选分组的 OAuth 账号中调度并强制进入 Aeon 链路；调用原生 `gpt-6.2-sol` 仍走普通链路，同一把 Client Key 可同时调用两边。
- **后台自动跟踪分组变化**：`maintenance` 定时对账，当你在 CPR 里往已选分组加号、移号或启停账号时，自动触发实例热重注册，无需手动重启 CPR。
- **原生接入 CPR Responses 链路**：通过 `upstream_adapter` v5（`protocol: "openai"`）+ `model_catalog` v2 发布模型，统一通过 `/v1/responses` 调用（受 CPR `v3.62.0` 适配器目录单模型单协议约束，不支持对同一模型 ID 重复注册 `chat_completions`）。
- **自定义扩展模型与动态发现**：内置 8 个常用 Aeon 模型；支持通过管理页 `extraModels` 添加或覆盖新发布的 Codex Cloud 模型，也可在探活结果中一键将上游发现的新模型加入目录，无需等待插件发版。
- **可选 Standby 预热池**：流式输出期间为相同请求签名并发预热 1 个备用云端线程（TTL 4 分钟，随请求生命周期自动回收），跳过下一次独立请求的 `Prewarm` 往返以降低首字延迟（TTFT）。
- **完整复用 CPR 基础设施**：选号、并发租约、OAuth 令牌刷新与注入、每账号独立代理出口、Client Key 限额与账本计费全部由宿主负责；支持完整 `429` 额度耗尽（`QuotaExhausted`）与 `Retry-After` / `resets_in_seconds` 透传、无 usage 推送时的保守估算兜底，以及客户端断开时的即时取消与 `InterruptTurn`。
- **多轮会话与工具调用闭环**：
  - 支持 `previous_response_id` 持久化续接（`UpstreamContinuation`）与无状态多轮会话线程复用；
  - 原生动态工具调用闭环（`Prewarm.dynamicTools` + `itemToolCall` 250ms 并行聚合 + `RespondServerRequest` 续接），自动给与云端内置沙箱工具重名的客户端工具加 `local__` 别名防遮蔽；
  - **多账号缓存亲和建议**：若分组内有多个 OAuth 账号，建议客户端在 `/v1/responses` 请求中携带 `prompt_cache_key` 或 `session_id`（Codex CLI / sub2api 默认自带），CPR 会自动将同一会话固定路由到原账号，大幅提升云端会话线程与 Prompt Cache 命中率。
- **可视化管理页**：勾选分组、配置模型前缀 / 默认思考与速度档位 / Standby 预热池 / 零计费模式（`zeroUsage`，可将走本渠道的 Token 全部归零以实现 0 费用）/ 扩展模型清单、一键批量连通性探活（含耗时与新模型发现）、复制对外模型名。

## 发布的 Aeon 模型（默认前缀 `aeon/`）

- `aeon/gpt-6.2-sol`（默认 500k / 扩展 872k）
- `aeon/gpt-6.2-astra`（默认 272k / 扩展 872k）
- `aeon/gpt-6.1-terra`（默认 500k / 扩展 872k）
- `aeon/gpt-6.1-sol`（默认 500k / 扩展 872k）
- `aeon/gpt-6-sol`（默认 272k / 扩展 872k）
- `aeon/gpt-6-luna`（默认 272k / 扩展 872k）
- `aeon/gpt-6-astra`（默认 272k / 扩展 872k）
- `aeon/gpt-5.6-luna`（默认 272k / 扩展 872k）

## 测试与打包

```bash
cargo test --manifest-path backend/Cargo.toml
bash scripts/package
```

打包产物位于 `dist/`，在 CPR 的「插件管理」上传 `.tar.gz` 安装后，打开左侧「Codex Aeon」管理页勾选目标分组并保存即可生效。
