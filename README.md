# Codex Aeon 上游适配器（CPR 插件）

[Codex Proxy RS](https://github.com/zyycn/codex-proxy-rs)（CPR）原生上游适配器插件（ID `milesians.cpr-codex-aeon`，要求 CPR `>=3.62.0, <4.0.0`）。

将 Codex Cloud App Server Backend（`https://codex-cloud-backend.chatgpt.com/grpc`）的 `aeon_child` 流式协议（`Prewarm` → `Attach` NDJSON → `AddUserMessage` / `RespondServerRequest`）原生接入 CPR，**按 CPR 账号分组开关控制哪些 OpenAI OAuth 账号走 Aeon 链路**。

## 核心特性

- **带前缀严格分流、与原生模型互不冲突**：默认以 `aeon/` 前缀发布 8 个 Aeon 模型（可在管理页修改或留空），调用 `aeon/gpt-6.2-sol` 时 CPR 仅从已选分组的 OAuth 账号中调度并强制进入 Aeon 链路；调用原生 `gpt-6.2-sol` 仍走普通链路，同一把 Client Key 可同时调用两边。
- **后台自动跟踪分组变化**：`maintenance` 定时对账，当你在 CPR 里往已选分组加号、移号或启停账号时，自动触发实例热重注册，无需手动重启 CPR。
- **原生接入 CPR Responses 链路**：通过 `upstream_adapter` v5（`protocol: "openai"`）+ `model_catalog` v2 发布模型，优先通过 `/v1/responses` 调用。
- **完整复用 CPR 基础设施**：选号、并发租约、OAuth 令牌刷新与注入、每账号独立代理出口、Client Key 限额与账本计费全部由宿主负责。
- **多轮会话与工具调用闭环**：
  - 支持 `previous_response_id` 持久化续接（`UpstreamContinuation`）与无状态多轮会话线程复用；
  - 原生动态工具调用闭环（`Prewarm.dynamicTools` + `itemToolCall` 250ms 并行聚合 + `RespondServerRequest` 续接），自动给与云端内置沙箱工具重名的客户端工具加 `local__` 别名防遮蔽。
- **可视化管理页**：勾选分组、配置模型前缀与默认思考/速度档位、查看生效账号与模型目录、一键对单个账号执行 `DiscoveryService/ListModels` 实时连通性探活。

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
