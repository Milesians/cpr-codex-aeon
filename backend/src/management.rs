//! 管理页面与管理 API（按分组开关、生效账号/模型查看、参数配置与连通性探测）

use std::sync::Arc;

use futures::stream::{self, StreamExt};
use gateway_plugin_sdk::{
    PluginFault,
    call::management::{
        ManagementPage, ManagementRegistration, ManagementRequest, ManagementResource,
        ManagementResponse, ManagementRoute,
    },
    client::{HostClient, TypedCall, TypedReply},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::admin;
use crate::aeon::{ProbeAccountResult, probe_account_models};
use crate::config::PluginConfig;
use crate::groups::resolve_group_accounts;
use crate::host;
use crate::maintenance;
use crate::models::CustomAeonModel;
use crate::upstream::AeonRuntime;

const MAX_BODY_BYTES: usize = 256 * 1024;
const PROBE_ALL_CONCURRENCY: usize = 3;

pub type Reply = TypedReply<ManagementResponse>;

fn route(method: &str, path: &str) -> ManagementRoute {
    ManagementRoute {
        method: method.to_owned(),
        path: path.to_owned(),
        request_content_types: if method == "GET" {
            Vec::new()
        } else {
            vec!["application/json".to_owned()]
        },
        response_content_types: vec!["application/json".to_owned()],
    }
}

pub fn registration() -> ManagementRegistration {
    ManagementRegistration {
        routes: vec![
            route("GET", "api/status"),
            route("POST", "api/config"),
            route("POST", "api/sync"),
            route("POST", "api/probe"),
            route("POST", "api/probe-all"),
        ],
        resources: ["web/index.html", "web/app.js", "web/app.css"]
            .into_iter()
            .map(|p| ManagementResource {
                path: p.to_owned(),
                public: false,
            })
            .collect(),
        pages: vec![ManagementPage {
            id: "codex-aeon".to_owned(),
            title: "Codex Aeon".to_owned(),
            description: Some("按账号分组开启 Codex Aeon 上游链路与模型目录".to_owned()),
            entry: "web/index.html".to_owned(),
            icon: None,
        }],
        callbacks: Vec::new(),
    }
}

fn json_reply(status: u16, body: &Value) -> Result<Reply, PluginFault> {
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    Ok(TypedReply::new(ManagementResponse {
        status,
        content_type: "application/json".to_owned(),
        headers: Vec::new(),
    })
    .with_payload(bytes))
}

fn ok_reply(data: Value) -> Result<Reply, PluginFault> {
    json_reply(200, &json!({ "ok": true, "data": data }))
}

fn err_reply(status: u16, message: impl Into<String>) -> Result<Reply, PluginFault> {
    json_reply(status, &json!({ "ok": false, "error": message.into() }))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GroupItemView {
    id: String,
    name: String,
    color: String,
    enabled: bool,
    selected: bool,
    eligible_oauth_count: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateConfigInput {
    #[serde(default)]
    group_ids: Vec<String>,
    #[serde(default)]
    model_prefix: Option<String>,
    #[serde(default)]
    default_effort: Option<String>,
    #[serde(default)]
    default_service_tier: Option<String>,
    #[serde(default)]
    max_context_window: Option<bool>,
    #[serde(default)]
    auto_sync_groups: Option<bool>,
    #[serde(default)]
    standby_prewarm: Option<bool>,
    #[serde(default)]
    zero_usage: Option<bool>,
    #[serde(default)]
    extra_models: Option<Vec<CustomAeonModel>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbeInput {
    account_id: String,
}

pub async fn handle(
    runtime: &Arc<AeonRuntime>,
    call: TypedCall<ManagementRequest>,
) -> Result<Reply, PluginFault> {
    if call.payload.len() > MAX_BODY_BYTES {
        return err_reply(413, "请求正文过大");
    }

    match (call.request.method.as_str(), call.request.path.as_str()) {
        ("GET", "api/status") => handle_status(runtime, &call).await,
        ("POST", "api/config") => handle_update_config(runtime, &call).await,
        ("POST", "api/sync") => handle_sync_now(runtime, &call).await,
        ("POST", "api/probe") => handle_probe(runtime, &call).await,
        ("POST", "api/probe-all") => handle_probe_all(runtime, &call).await,
        _ => err_reply(404, "未找到管理接口"),
    }
}

async fn handle_status(
    runtime: &Arc<AeonRuntime>,
    call: &TypedCall<ManagementRequest>,
) -> Result<Reply, PluginFault> {
    let groups_raw = match admin::list_account_groups(&call.host).await {
        Ok(list) => list,
        Err(err) => return err_reply(502, err),
    };
    let resolution = resolve_group_accounts(&call.host, &runtime.config.group_ids).await?;
    let registered_ids = runtime.registered_account_ids();
    let sync_snapshot = maintenance::load_sync_snapshot(&call.host).await;

    let groups: Vec<GroupItemView> = groups_raw
        .into_iter()
        .map(|g| {
            let selected = runtime.config.group_ids.iter().any(|id| id == &g.id);
            let eligible_oauth_count = resolution
                .oauth_counts_by_group
                .get(&g.id)
                .copied()
                .unwrap_or(0);
            GroupItemView {
                id: g.id,
                name: g.name,
                color: g.color,
                enabled: g.enabled,
                selected,
                eligible_oauth_count,
            }
        })
        .collect();

    let needs_resync = resolution.active_account_ids != registered_ids;
    let published = !registered_ids.is_empty();
    let models_view: Vec<Value> = runtime
        .config
        .effective_models()
        .into_iter()
        .map(|spec| {
            json!({
                "id": runtime.config.public_model_id(&spec.id),
                "upstreamId": spec.id,
                "displayName": spec.display_name,
                "contextWindow": spec.context_window,
                "maxContextWindow": spec.max_context_window,
                "maxOutputTokens": spec.max_output_tokens,
                "defaultEffort": spec.default_effort,
                "efforts": spec.efforts,
                "imageInput": spec.image_input,
                "isCustom": spec.is_custom,
            })
        })
        .collect();

    ok_reply(json!({
        "config": runtime.config,
        "published": published,
        "needsResync": needs_resync,
        "registeredAccountCount": registered_ids.len(),
        "registeredAccountIds": registered_ids,
        "totalEligibleOAuth": resolution.total_eligible_oauth,
        "groups": groups,
        "activeAccounts": resolution.active_accounts,
        "models": models_view,
        "sync": sync_snapshot,
    }))
}

async fn handle_update_config(
    runtime: &Arc<AeonRuntime>,
    call: &TypedCall<ManagementRequest>,
) -> Result<Reply, PluginFault> {
    let input: UpdateConfigInput = match serde_json::from_slice(&call.payload) {
        Ok(v) => v,
        Err(e) => return err_reply(400, format!("参数格式无效: {e}")),
    };

    let mut next = PluginConfig {
        group_ids: input.group_ids,
        model_prefix: input
            .model_prefix
            .unwrap_or_else(|| runtime.config.model_prefix.clone()),
        default_effort: input
            .default_effort
            .unwrap_or_else(|| runtime.config.default_effort.clone()),
        default_service_tier: input
            .default_service_tier
            .unwrap_or_else(|| runtime.config.default_service_tier.clone()),
        max_context_window: input
            .max_context_window
            .unwrap_or(runtime.config.max_context_window),
        auto_sync_groups: input
            .auto_sync_groups
            .unwrap_or(runtime.config.auto_sync_groups),
        standby_prewarm: input
            .standby_prewarm
            .unwrap_or(runtime.config.standby_prewarm),
        zero_usage: input.zero_usage.unwrap_or(runtime.config.zero_usage),
        extra_models: input
            .extra_models
            .unwrap_or_else(|| runtime.config.extra_models.clone()),
        sync_generation: runtime.config.sync_generation.saturating_add(1),
    };
    next.normalize();

    match admin::update_own_instance_config(&call.host, &runtime.instance_id, &next).await {
        Ok(rev) => ok_reply(json!({
            "saved": true,
            "configRevision": rev,
            "config": next,
        })),
        Err(err) => err_reply(502, err),
    }
}

async fn handle_sync_now(
    runtime: &Arc<AeonRuntime>,
    call: &TypedCall<ManagementRequest>,
) -> Result<Reply, PluginFault> {
    let resolution = resolve_group_accounts(&call.host, &runtime.config.group_ids).await?;
    let registered = runtime.registered_account_ids();
    if resolution.active_account_ids == registered {
        return ok_reply(json!({
            "resynced": false,
            "message": "生效账号与分组完全一致，无需重载",
            "accountCount": registered.len(),
        }));
    }

    let mut next = runtime.config.clone();
    next.sync_generation = next.sync_generation.saturating_add(1);
    match admin::update_own_instance_config(&call.host, &runtime.instance_id, &next).await {
        Ok(rev) => ok_reply(json!({
            "resynced": true,
            "configRevision": rev,
            "accountCount": resolution.active_account_ids.len(),
        })),
        Err(err) => err_reply(502, err),
    }
}

async fn probe_single_account(
    host_client: &HostClient,
    account_id: &str,
) -> Result<ProbeAccountResult, String> {
    let cred = host::account_credential(host_client, account_id)
        .await
        .map_err(|e| format!("读取账号凭据失败: {}", e.message))?;
    if cred.facts.authentication_kind != "oauth" {
        return Err("仅支持 OpenAI OAuth 账号".to_owned());
    }
    let access_token = cred
        .facts
        .material
        .get("access_token")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if access_token.is_empty() {
        return Err("账号缺少有效 access_token".to_owned());
    }
    probe_account_models(
        host_client,
        account_id,
        cred.credential_revision,
        access_token,
        cred.facts.upstream_account_id.as_deref(),
    )
    .await
}

async fn handle_probe(
    runtime: &Arc<AeonRuntime>,
    call: &TypedCall<ManagementRequest>,
) -> Result<Reply, PluginFault> {
    let input: ProbeInput = match serde_json::from_slice(&call.payload) {
        Ok(v) => v,
        Err(e) => return err_reply(400, format!("参数格式无效: {e}")),
    };
    let account_id = input.account_id.trim();
    if account_id.is_empty() {
        return err_reply(400, "缺少 accountId");
    }

    // 仅允许探测当前已纳入分组的账号
    let resolution = resolve_group_accounts(&call.host, &runtime.config.group_ids).await?;
    if !resolution
        .active_account_ids
        .iter()
        .any(|id| id == account_id)
    {
        return err_reply(400, "该账号未在已开启的分组中或不可用");
    }

    match probe_single_account(&call.host, account_id).await {
        Ok(res) => ok_reply(json!({
            "ok": true,
            "accountId": account_id,
            "latencyMs": res.latency_ms,
            "modelCount": res.models.len(),
            "models": res.models,
        })),
        Err(err) => err_reply(502, err),
    }
}

async fn handle_probe_all(
    runtime: &Arc<AeonRuntime>,
    call: &TypedCall<ManagementRequest>,
) -> Result<Reply, PluginFault> {
    let resolution = resolve_group_accounts(&call.host, &runtime.config.group_ids).await?;
    let account_ids = resolution.active_account_ids;
    if account_ids.is_empty() {
        return ok_reply(json!({
            "total": 0,
            "okCount": 0,
            "failedCount": 0,
            "results": [],
        }));
    }

    let host_client = call.host.clone();
    let results: Vec<Value> = stream::iter(account_ids.into_iter().map(|account_id| {
        let hc = host_client.clone();
        async move {
            match probe_single_account(&hc, &account_id).await {
                Ok(res) => json!({
                    "accountId": account_id,
                    "ok": true,
                    "latencyMs": res.latency_ms,
                    "modelCount": res.models.len(),
                    "models": res.models,
                }),
                Err(err) => json!({
                    "accountId": account_id,
                    "ok": false,
                    "error": err,
                }),
            }
        }
    }))
    .buffer_unordered(PROBE_ALL_CONCURRENCY)
    .collect()
    .await;

    let ok_count = results
        .iter()
        .filter(|r| r.get("ok").and_then(Value::as_bool) == Some(true))
        .count();
    let total = results.len();
    ok_reply(json!({
        "total": total,
        "okCount": ok_count,
        "failedCount": total.saturating_sub(ok_count),
        "results": results,
    }))
}
