//! 插件配置结构（对应 `plugin.json` 的 `configurationSchema`）

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::{normalize_effort, normalize_service_tier};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginConfig {
    #[serde(default)]
    pub group_ids: Vec<String>,
    #[serde(default = "default_effort")]
    pub default_effort: String,
    #[serde(default)]
    pub default_service_tier: String,
    #[serde(default = "default_true")]
    pub max_context_window: bool,
    #[serde(default = "default_true")]
    pub auto_sync_groups: bool,
    #[serde(default)]
    pub sync_generation: u64,
}

fn default_effort() -> String {
    "medium".to_owned()
}

const fn default_true() -> bool {
    true
}

impl Default for PluginConfig {
    fn default() -> Self {
        Self {
            group_ids: Vec::new(),
            default_effort: default_effort(),
            default_service_tier: String::new(),
            max_context_window: true,
            auto_sync_groups: true,
            sync_generation: 0,
        }
    }
}

impl PluginConfig {
    #[must_use]
    pub fn from_handshake(raw: &Value) -> Self {
        let mut parsed: Self = serde_json::from_value(raw.clone()).unwrap_or_default();
        parsed.normalize();
        parsed
    }

    pub fn normalize(&mut self) {
        let mut seen = BTreeSet::new();
        self.group_ids = self
            .group_ids
            .iter()
            .filter_map(|id| {
                let clean = id.trim();
                if clean.is_empty() || !seen.insert(clean.to_owned()) {
                    return None;
                }
                Some(clean.to_owned())
            })
            .collect();
        self.default_effort = normalize_effort(Some(&self.default_effort), "medium").to_owned();
        self.default_service_tier = normalize_service_tier(Some(&self.default_service_tier))
            .unwrap_or("")
            .to_owned();
    }

    #[must_use]
    pub fn configured_service_tier(&self) -> Option<&'static str> {
        normalize_service_tier(Some(&self.default_service_tier))
    }

    #[must_use]
    pub fn to_json_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| serde_json::json!({}))
    }
}
