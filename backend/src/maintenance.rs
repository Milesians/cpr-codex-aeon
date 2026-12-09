//! 后台维护任务（`plugin.reconcile`）：自动跟踪已选分组内的启用 OpenAI OAuth 账号变化并热更新注册

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use gateway_plugin_sdk::{PluginFault, call::host::LogLevel, client::HostClient};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::admin;
use crate::groups::resolve_group_accounts;
use crate::host;
use crate::upstream::AeonRuntime;

pub const SYNC_NAMESPACE: &str = "sync";
pub const SYNC_STATUS_KEY: &str = "status";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncSnapshot {
    pub updated_at_ms: u64,
    pub group_ids: Vec<String>,
    pub registered_account_ids: Vec<String>,
    pub live_account_ids: Vec<String>,
    pub resync_triggered: bool,
    pub last_error: Option<String>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

pub async fn load_sync_snapshot(host: &HostClient) -> Option<SyncSnapshot> {
    let rec = host::state_get(host, SYNC_NAMESPACE, SYNC_STATUS_KEY)
        .await
        .ok()??;
    serde_json::from_value(rec.value).ok()
}

pub async fn save_sync_snapshot(host: &HostClient, snap: &SyncSnapshot) {
    if let Ok(val) = serde_json::to_value(snap) {
        let _ = host::state_upsert(host, SYNC_NAMESPACE, SYNC_STATUS_KEY, val).await;
    }
}

/// 检查已选分组下的最新启用 OAuth 账号集合；若与当前注册快照不一致，递增 `syncGeneration` 触发热重注册
pub async fn reconcile(runtime: &Arc<AeonRuntime>, host: &HostClient) -> Result<bool, PluginFault> {
    let registered = runtime.registered_account_ids();
    if !runtime.config.auto_sync_groups || runtime.config.group_ids.is_empty() {
        let snap = SyncSnapshot {
            updated_at_ms: now_ms(),
            group_ids: runtime.config.group_ids.clone(),
            registered_account_ids: registered.clone(),
            live_account_ids: registered,
            resync_triggered: false,
            last_error: None,
        };
        save_sync_snapshot(host, &snap).await;
        return Ok(false);
    }

    let resolution = resolve_group_accounts(host, &runtime.config.group_ids).await?;
    let live_ids = resolution.active_account_ids;

    if live_ids == registered {
        let snap = SyncSnapshot {
            updated_at_ms: now_ms(),
            group_ids: runtime.config.group_ids.clone(),
            registered_account_ids: registered,
            live_account_ids: live_ids,
            resync_triggered: false,
            last_error: None,
        };
        save_sync_snapshot(host, &snap).await;
        return Ok(false);
    }

    let mut next_config = runtime.config.clone();
    next_config.sync_generation = next_config.sync_generation.saturating_add(1);

    let mut fields = BTreeMap::new();
    fields.insert("registered_count".to_owned(), json!(registered.len()));
    fields.insert("live_count".to_owned(), json!(live_ids.len()));
    fields.insert(
        "next_generation".to_owned(),
        json!(next_config.sync_generation),
    );

    match admin::update_own_instance_config(host, &runtime.instance_id, &next_config).await {
        Ok(rev) => {
            fields.insert("config_revision".to_owned(), json!(rev));
            host::log(host, LogLevel::Info, "aeon.groups.resynced", fields).await;
            let snap = SyncSnapshot {
                updated_at_ms: now_ms(),
                group_ids: runtime.config.group_ids.clone(),
                registered_account_ids: registered,
                live_account_ids: live_ids,
                resync_triggered: true,
                last_error: None,
            };
            save_sync_snapshot(host, &snap).await;
            Ok(true)
        }
        Err(err) => {
            fields.insert("error".to_owned(), Value::String(err.clone()));
            host::log(host, LogLevel::Warn, "aeon.groups.resync_failed", fields).await;
            let snap = SyncSnapshot {
                updated_at_ms: now_ms(),
                group_ids: runtime.config.group_ids.clone(),
                registered_account_ids: registered,
                live_account_ids: live_ids,
                resync_triggered: false,
                last_error: Some(err),
            };
            save_sync_snapshot(host, &snap).await;
            Ok(false)
        }
    }
}
