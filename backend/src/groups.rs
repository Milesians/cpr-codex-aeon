//! 按 CPR 账号分组筛选可接入 Aeon 链路的 OpenAI OAuth 账号

use std::collections::{BTreeMap, BTreeSet, HashMap};

use gateway_plugin_sdk::{PluginFault, call::host::LogLevel, client::HostClient};
use serde::Serialize;
use serde_json::json;

use crate::admin;
use crate::host;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveAeonAccount {
    pub account_id: String,
    pub name: String,
    pub email: Option<String>,
    pub plan_type: Option<String>,
    pub group_ids: Vec<String>,
    pub credential_state: String,
}

#[derive(Debug, Clone)]
pub struct GroupResolution {
    /// 符合条件的账号 ID（按字典序升序去重）
    pub active_account_ids: Vec<String>,
    /// 生效账号详情（不含任何凭据）
    pub active_accounts: Vec<ActiveAeonAccount>,
    /// 每个分组 ID 下的可用 OpenAI OAuth 账号数量
    pub oauth_counts_by_group: BTreeMap<String, usize>,
    /// 全部启用且健康的 OpenAI OAuth 账号总数
    pub total_eligible_oauth: usize,
}

#[must_use]
pub fn is_account_eligible_for_aeon(
    enabled: bool,
    authentication_kind: &str,
    credential_state: &str,
) -> bool {
    if !enabled {
        return false;
    }
    if authentication_kind != "oauth" {
        return false;
    }
    !matches!(
        credential_state.trim().to_ascii_lowercase().as_str(),
        "banned" | "invalid" | "expired" | "revoked"
    )
}

/// 联合查询 `host.auth.list` 与 `/api/admin/accounts`（失败时回退 `host.data.accounts.list`），
/// 计算所选分组下应接入 Aeon 的账号集合
pub async fn resolve_group_accounts(
    host: &HostClient,
    selected_group_ids: &[String],
) -> Result<GroupResolution, PluginFault> {
    let runtime_accounts = host::openai_runtime_accounts(host).await?;
    let mut groups_by_account: HashMap<String, Vec<String>> =
        match admin::list_openai_account_group_map(host).await {
            Ok(map) => map,
            Err(err) => {
                let mut fields = BTreeMap::new();
                fields.insert("error".to_owned(), json!(err));
                host::log(
                    host,
                    LogLevel::Warn,
                    "aeon.groups.admin_accounts_fallback",
                    fields,
                )
                .await;
                host::openai_account_facts(host)
                    .await?
                    .into_iter()
                    .map(|f| (f.account_id, f.group_ids))
                    .collect()
            }
        };

    let selected: BTreeSet<&str> = selected_group_ids
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();

    let mut oauth_counts_by_group: BTreeMap<String, usize> = BTreeMap::new();
    let mut active_accounts = Vec::new();
    let mut total_eligible_oauth = 0usize;

    for acct in runtime_accounts {
        if !is_account_eligible_for_aeon(
            acct.enabled,
            &acct.authentication_kind,
            &acct.credential_state,
        ) {
            continue;
        }
        total_eligible_oauth += 1;

        let group_ids = groups_by_account
            .remove(&acct.account_id)
            .unwrap_or_default();

        for gid in &group_ids {
            *oauth_counts_by_group.entry(gid.clone()).or_insert(0) += 1;
        }

        let in_selected =
            !selected.is_empty() && group_ids.iter().any(|gid| selected.contains(gid.as_str()));
        if in_selected {
            active_accounts.push(ActiveAeonAccount {
                account_id: acct.account_id,
                name: acct.name,
                email: acct.email,
                plan_type: acct.plan_type,
                group_ids,
                credential_state: acct.credential_state,
            });
        }
    }

    active_accounts.sort_by(|a, b| a.account_id.cmp(&b.account_id));
    let active_account_ids: Vec<String> = active_accounts
        .iter()
        .map(|a| a.account_id.clone())
        .collect();

    Ok(GroupResolution {
        active_account_ids,
        active_accounts,
        oauth_counts_by_group,
        total_eligible_oauth,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_account_eligibility() {
        assert!(is_account_eligible_for_aeon(true, "oauth", "active"));
        assert!(is_account_eligible_for_aeon(true, "oauth", "ready"));
        assert!(!is_account_eligible_for_aeon(false, "oauth", "active"));
        assert!(!is_account_eligible_for_aeon(true, "api_key", "active"));
        assert!(!is_account_eligible_for_aeon(true, "oauth", "banned"));
        assert!(!is_account_eligible_for_aeon(true, "oauth", "expired"));
        assert!(!is_account_eligible_for_aeon(true, "oauth", "invalid"));
    }
}
