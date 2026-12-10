//! 插件配置结构（对应 `plugin.json` 的 `configurationSchema`）

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::{
    AeonModelEntry, CustomAeonModel, merge_model_catalog, normalize_effort, normalize_service_tier,
    strip_configured_prefix,
};

pub const DEFAULT_MODEL_PREFIX: &str = "aeon/";
const MAX_MODEL_PREFIX_CHARS: usize = 64;
const MAX_EXTRA_MODELS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginConfig {
    #[serde(default)]
    pub group_ids: Vec<String>,
    #[serde(default = "default_model_prefix")]
    pub model_prefix: String,
    #[serde(default = "default_effort")]
    pub default_effort: String,
    #[serde(default)]
    pub default_service_tier: String,
    #[serde(default = "default_true")]
    pub max_context_window: bool,
    #[serde(default = "default_true")]
    pub auto_sync_groups: bool,
    #[serde(default)]
    pub standby_prewarm: bool,
    #[serde(default)]
    pub zero_usage: bool,
    #[serde(default)]
    pub extra_models: Vec<CustomAeonModel>,
    #[serde(default)]
    pub sync_generation: u64,
}

fn default_model_prefix() -> String {
    DEFAULT_MODEL_PREFIX.to_owned()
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
            model_prefix: default_model_prefix(),
            default_effort: default_effort(),
            default_service_tier: String::new(),
            max_context_window: true,
            auto_sync_groups: true,
            standby_prewarm: false,
            zero_usage: false,
            extra_models: Vec::new(),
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
        self.model_prefix = self
            .model_prefix
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_MODEL_PREFIX_CHARS)
            .collect();
        self.default_effort = normalize_effort(Some(&self.default_effort), "medium").to_owned();
        self.default_service_tier = normalize_service_tier(Some(&self.default_service_tier))
            .unwrap_or("")
            .to_owned();
        let mut seen_models = BTreeSet::new();
        self.extra_models = self
            .extra_models
            .iter()
            .filter_map(|m| {
                let mut item = m.normalized()?;
                let stripped = self.strip_model_prefix(&item.id).to_owned();
                if stripped.is_empty() {
                    return None;
                }
                item.id = stripped;
                let key = item.id.to_ascii_lowercase();
                if !seen_models.insert(key) {
                    return None;
                }
                Some(item)
            })
            .take(MAX_EXTRA_MODELS)
            .collect();
    }

    /// 返回内置 8 个 Aeon 模型与自定义 `extraModels` 合并后的生效模型清单
    #[must_use]
    pub fn effective_models(&self) -> Vec<AeonModelEntry> {
        merge_model_catalog(&self.extra_models)
    }

    /// 按去前缀后的上游模型 ID 查找生效模型元数据
    #[must_use]
    pub fn find_effective_model(&self, base_id: &str) -> Option<AeonModelEntry> {
        let clean = self.strip_model_prefix(base_id);
        self.effective_models()
            .into_iter()
            .find(|m| m.id.eq_ignore_ascii_case(clean))
    }

    /// 构造对外发布到 CPR 的公开模型名（例如 `aeon/gpt-6.2-sol`）
    #[must_use]
    pub fn public_model_id(&self, base_id: &str) -> String {
        if self.model_prefix.is_empty() {
            base_id.to_owned()
        } else {
            format!("{}{base_id}", self.model_prefix)
        }
    }

    /// 去除对外前缀，还原发送给 Codex Cloud ASB 的上游模型名（例如 `gpt-6.2-sol`）
    #[must_use]
    pub fn strip_model_prefix<'a>(&self, raw: &'a str) -> &'a str {
        strip_configured_prefix(raw, &self.model_prefix)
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
