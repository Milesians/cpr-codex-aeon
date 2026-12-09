//! 经 `host.http.dispatch` 调用 CPR 管理接口：读取分组列表、热更新本插件实例配置

use std::collections::{BTreeSet, HashMap};

use gateway_plugin_sdk::{
    call::middleware::{MiddlewareHeader, http::Version},
    client::{HostClient, HttpBody, HttpFrame, HttpRequest},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::config::PluginConfig;

const MAX_BODY: usize = 4 * 1024 * 1024;
const TIMEOUT_MS: u64 = 20_000;
const PAGE_SIZE: u32 = 200;
const MAX_PAGES: u32 = 50;
const GROUPS_OPTIONS: &str = "/api/admin/account-groups/options";
const ADMIN_ACCOUNTS: &str = "/api/admin/accounts";
const PLUGIN_INSTANCES: &str = "/api/admin/plugins/instances";
const PLUGIN_INSTANCES_UPDATE: &str = "/api/admin/plugins/instances/update";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountGroupOption {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub color: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

const fn default_true() -> bool {
    true
}

#[derive(Deserialize)]
struct AdminEnvelope<T> {
    #[serde(default)]
    code: Value,
    #[serde(default)]
    message: String,
    data: Option<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PageMeta {
    #[serde(default)]
    total_pages: u32,
}

#[derive(Deserialize)]
struct GroupOptionsPage {
    #[serde(default)]
    items: Vec<AccountGroupOption>,
    #[serde(default)]
    page: Option<PageMeta>,
}

#[derive(Deserialize)]
struct AccountGroupRefItem {
    id: String,
}

#[derive(Deserialize)]
struct AdminAccountItem {
    id: String,
    #[serde(default)]
    groups: Vec<AccountGroupRefItem>,
}

#[derive(Deserialize)]
struct AdminAccountsPage {
    #[serde(default)]
    items: Vec<AdminAccountItem>,
    #[serde(default)]
    page: Option<PageMeta>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InstanceView {
    id: String,
    name: String,
    artifact_sha256: String,
    enabled: bool,
    bindings: Value,
    revision: u64,
}

async fn dispatch_json<T: DeserializeOwned>(
    host: &HostClient,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> Result<T, String> {
    let mut headers = vec![MiddlewareHeader {
        name: "accept".to_owned(),
        value: b"application/json".to_vec(),
    }];
    let http_body = match body {
        Some(v) => {
            headers.push(MiddlewareHeader {
                name: "content-type".to_owned(),
                value: b"application/json".to_vec(),
            });
            let bytes = serde_json::to_vec(&v).map_err(|e| format!("编码管理请求失败: {e}"))?;
            HttpBody::from_bytes(bytes)
        }
        None => HttpBody::empty(),
    };

    let response = host
        .dispatch_http(HttpRequest {
            method: method.to_owned(),
            uri: uri.to_owned(),
            version: Version::Http11,
            headers,
            settings: Value::Null,
            timeout_ms: Some(TIMEOUT_MS),
            body: http_body,
        })
        .await
        .map_err(|e| format!("调用 CPR 管理接口失败: {}", e.message))?;

    let status = response.status;
    let mut body_stream = response.body;
    let mut raw = Vec::new();
    while let Some(frame) = body_stream
        .read()
        .await
        .map_err(|e| format!("读取管理接口响应失败: {}", e.message))?
    {
        if let HttpFrame::Data(chunk) = frame {
            if raw.len() + chunk.len() > MAX_BODY {
                let _ = body_stream.close().await;
                return Err("管理接口响应超过 4 MiB 上限".to_owned());
            }
            raw.extend_from_slice(&chunk);
        }
    }

    let env: AdminEnvelope<T> = serde_json::from_slice(&raw).map_err(|e| {
        let preview: String = String::from_utf8_lossy(&raw).chars().take(200).collect();
        format!("解析管理接口 JSON 失败 (HTTP {status}): {e} ({preview})")
    })?;

    if !(200..300).contains(&status) || env.code.as_u64() != Some(200) {
        let msg = if env.message.trim().is_empty() {
            format!("CPR 管理接口返回 HTTP {status}")
        } else {
            format!("CPR 管理接口拒绝（HTTP {status}）：{}", env.message.trim())
        };
        return Err(msg);
    }

    env.data
        .ok_or_else(|| "CPR 管理接口未返回 data 字段".to_owned())
}

/// 分页读取 CPR 全部账号分组选项
pub async fn list_account_groups(host: &HostClient) -> Result<Vec<AccountGroupOption>, String> {
    let mut groups = Vec::new();
    let mut seen = BTreeSet::new();
    for page in 1..=MAX_PAGES {
        let uri = format!("{GROUPS_OPTIONS}?page={page}&pageSize={PAGE_SIZE}");
        let res: GroupOptionsPage = dispatch_json(host, "GET", &uri, None).await?;
        let n = res.items.len();
        for g in res.items {
            if !g.id.trim().is_empty() && seen.insert(g.id.clone()) {
                groups.push(g);
            }
        }
        let total_pages = res.page.map_or(1, |p| p.total_pages);
        if n < PAGE_SIZE as usize || page >= total_pages {
            break;
        }
    }
    groups.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
    Ok(groups)
}

/// 分页读取全部 OpenAI 账号所属分组 ID 映射（`account_id -> Vec<group_id>`）
///
/// CPR v3.62.0 的 `host.data.accounts.list`（Postgres `list_plugin_accounts`）未加载分组关联，
/// `groups` 恒为空；此处直接走 `/api/admin/accounts?provider=openai` 获取真实分组归属。
pub async fn list_openai_account_group_map(
    host: &HostClient,
) -> Result<HashMap<String, Vec<String>>, String> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    for page in 1..=MAX_PAGES {
        let uri = format!("{ADMIN_ACCOUNTS}?provider=openai&page={page}&pageSize={PAGE_SIZE}");
        let res: AdminAccountsPage = dispatch_json(host, "GET", &uri, None).await?;
        let n = res.items.len();
        for item in res.items {
            if item.id.trim().is_empty() {
                continue;
            }
            let mut seen = BTreeSet::new();
            let gids: Vec<String> = item
                .groups
                .into_iter()
                .filter_map(|g| {
                    let clean = g.id.trim();
                    if clean.is_empty() || !seen.insert(clean.to_owned()) {
                        return None;
                    }
                    Some(clean.to_owned())
                })
                .collect();
            map.insert(item.id, gids);
        }
        let total_pages = res.page.map_or(1, |p| p.total_pages);
        if n < PAGE_SIZE as usize || page >= total_pages {
            break;
        }
    }
    Ok(map)
}

/// 读取当前插件实例并提交更新后的 `PluginConfig`，触发宿主原子热重载与重新注册
pub async fn update_own_instance_config(
    host: &HostClient,
    instance_id: &str,
    next_config: &PluginConfig,
) -> Result<u64, String> {
    let instances: Vec<InstanceView> = dispatch_json(host, "GET", PLUGIN_INSTANCES, None).await?;
    let current = instances
        .into_iter()
        .find(|inst| inst.id == instance_id)
        .ok_or_else(|| format!("未找到插件实例 {instance_id}"))?;

    let payload = json!({
        "id": current.id,
        "instance": {
            "name": current.name,
            "artifactSha256": current.artifact_sha256,
            "enabled": current.enabled,
            "configuration": next_config.to_json_value(),
            "bindings": current.bindings,
            "expectedRevision": current.revision,
        }
    });

    let updated: Value =
        dispatch_json(host, "POST", PLUGIN_INSTANCES_UPDATE, Some(payload)).await?;
    let rev = updated
        .get("configRevision")
        .and_then(Value::as_u64)
        .unwrap_or(current.revision + 1);
    Ok(rev)
}
