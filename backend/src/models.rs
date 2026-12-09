//! Aeon 常量、模型清单、思考档位、速度档位与云端内置工具冲突规避

use serde::{Deserialize, Serialize};

pub const ADAPTER_ID: &str = "codex-aeon";
pub const PLUGIN_ID: &str = "milesians.cpr-codex-aeon";
pub const ASB_BASE_URL: &str = "https://codex-cloud-backend.chatgpt.com";
pub const ASB_GRPC_PATH: &str = "grpc";
pub const ASB_GRPC_FULL_URL: &str = "https://codex-cloud-backend.chatgpt.com/grpc";

pub const CODEX_ORIGINATOR: &str = "Codex Desktop";
pub const CODEX_PRODUCT_SKU: &str = "codex";
pub const CODEX_USER_AGENT: &str = "Codex Desktop/26.1201.41126 (Windows; x86_64)";

pub const RPC_LIST_MODELS: &str = "/oaiproto.codex_app_server_backend.DiscoveryService/ListModels";
pub const RPC_PREWARM: &str = "/oaiproto.codex_app_server_backend.ThreadService/Prewarm";
pub const RPC_RESUME: &str = "/oaiproto.codex_app_server_backend.ThreadService/Resume";
pub const RPC_ATTACH: &str = "/oaiproto.codex_app_server_backend.ThreadService/Attach";
pub const RPC_ADD_USER_MESSAGE: &str =
    "/oaiproto.codex_app_server_backend.ThreadService/AddUserMessage";
pub const RPC_RESPOND_SERVER_REQUEST: &str =
    "/oaiproto.codex_app_server_backend.ThreadService/RespondServerRequest";
pub const RPC_INTERRUPT_TURN: &str =
    "/oaiproto.codex_app_server_backend.ThreadService/InterruptTurn";

pub const AEON_CLOUD_BASELINE_TOKENS: usize = 12_000;
pub const DEFAULT_CONTEXT_WINDOW: u64 = 272_000;
pub const MAX_MODEL_CONTEXT_WINDOW: u64 = 872_000;
pub const DEFAULT_MAX_OUTPUT_TOKENS: u64 = 128_000;
pub const MAX_TOOL_OUTPUT_CHARS: usize = 80_000;
pub const LOCAL_TOOL_ALIAS_PREFIX: &str = "local__";

pub const VALID_EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

pub const CLOUD_BUILTIN_TOOL_NAMES: &[&str] = &[
    "exec_command",
    "write_stdin",
    "apply_patch",
    "view_image",
    "list_mcp_resources",
    "list_mcp_resource_templates",
    "read_mcp_resource",
    "wait_for_environment",
    "clock__curr_time",
    "image_gen__imagegen",
    "message_user__request_user_input",
    "exec",
    "wait",
    "request_user_input_async",
    "send_message_to_user_async",
    "spawn_agent",
    "send_message",
    "wait_agent",
    "list_agents",
    "interrupt_agent",
    "followup_task",
    "shell",
    "shell_command",
    "local_shell",
    "update_plan",
    "request_user_input",
    "send_input",
    "close_agent",
    "resume_agent",
];

pub const CLOUD_BUILTIN_NAMESPACES: &[&str] = &["functions", "collaboration"];

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AeonModelSpec {
    pub id: &'static str,
    pub display_name: &'static str,
    pub context_window: u64,
    pub max_context_window: u64,
    pub max_output_tokens: u64,
    pub default_effort: &'static str,
    pub efforts: &'static [&'static str],
    pub image_input: bool,
}

const ALL_EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];
const MAX_CUSTOM_MODEL_ID_CHARS: usize = 128;

/// 用户在配置中声明的自定义扩展模型（或对内置模型的元数据覆盖）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomAeonModel {
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub default_effort: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub efforts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_input: Option<bool>,
}

impl CustomAeonModel {
    #[must_use]
    pub fn normalized(&self) -> Option<Self> {
        let clean_id: String = strip_provider_prefix(&self.id)
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_CUSTOM_MODEL_ID_CHARS)
            .collect();
        let clean_id = clean_id.trim().to_owned();
        if clean_id.is_empty() {
            return None;
        }
        let clean_display: String = self
            .display_name
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_CUSTOM_MODEL_ID_CHARS)
            .collect();
        let default_effort = if self.default_effort.trim().is_empty() {
            String::new()
        } else {
            normalize_effort(Some(&self.default_effort), "medium").to_owned()
        };
        let mut efforts = Vec::new();
        for raw in &self.efforts {
            let norm = normalize_effort(Some(raw), "");
            if !norm.is_empty() && !efforts.iter().any(|e| e == norm) {
                efforts.push(norm.to_owned());
            }
        }
        let context_window = self.context_window.filter(|&v| v >= 1024);
        let max_context_window = self.max_context_window.filter(|&v| v >= 1024);
        let max_output_tokens = self.max_output_tokens.filter(|&v| v >= 256);

        Some(Self {
            id: clean_id,
            display_name: clean_display,
            context_window,
            max_context_window,
            max_output_tokens,
            default_effort,
            efforts,
            image_input: self.image_input,
        })
    }
}

/// 合并内置目录与 `extraModels` 后的完整模型项
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AeonModelEntry {
    pub id: String,
    pub display_name: String,
    pub context_window: u64,
    pub max_context_window: u64,
    pub max_output_tokens: u64,
    pub default_effort: String,
    pub efforts: Vec<String>,
    pub image_input: bool,
    pub is_custom: bool,
}

impl From<&AeonModelSpec> for AeonModelEntry {
    fn from(spec: &AeonModelSpec) -> Self {
        Self {
            id: spec.id.to_owned(),
            display_name: spec.display_name.to_owned(),
            context_window: spec.context_window,
            max_context_window: spec.max_context_window,
            max_output_tokens: spec.max_output_tokens,
            default_effort: spec.default_effort.to_owned(),
            efforts: spec.efforts.iter().map(|e| (*e).to_owned()).collect(),
            image_input: spec.image_input,
            is_custom: false,
        }
    }
}

#[must_use]
pub fn merge_model_catalog(extra: &[CustomAeonModel]) -> Vec<AeonModelEntry> {
    let mut out: Vec<AeonModelEntry> = DEFAULT_MODELS.iter().map(AeonModelEntry::from).collect();
    for raw in extra {
        let Some(item) = raw.normalized() else {
            continue;
        };
        if let Some(existing) = out.iter_mut().find(|m| m.id.eq_ignore_ascii_case(&item.id)) {
            if !item.display_name.is_empty() {
                existing.display_name = item.display_name;
            }
            if let Some(cw) = item.context_window {
                existing.context_window = cw;
            }
            if let Some(mcw) = item.max_context_window {
                existing.max_context_window = mcw.max(existing.context_window);
            } else if existing.max_context_window < existing.context_window {
                existing.max_context_window = existing.context_window;
            }
            if let Some(mo) = item.max_output_tokens {
                existing.max_output_tokens = mo;
            }
            if !item.default_effort.is_empty() {
                existing.default_effort = item.default_effort;
            }
            if !item.efforts.is_empty() {
                existing.efforts = item.efforts;
            }
            if let Some(img) = item.image_input {
                existing.image_input = img;
            }
            existing.is_custom = true;
        } else {
            let cw = item.context_window.unwrap_or(DEFAULT_CONTEXT_WINDOW);
            let mcw = item
                .max_context_window
                .unwrap_or(MAX_MODEL_CONTEXT_WINDOW)
                .max(cw);
            let efforts = if item.efforts.is_empty() {
                ALL_EFFORTS.iter().map(|e| (*e).to_owned()).collect()
            } else {
                item.efforts
            };
            let default_effort = if item.default_effort.is_empty() {
                efforts
                    .iter()
                    .find(|e| e.as_str() == "medium")
                    .or_else(|| efforts.first())
                    .cloned()
                    .unwrap_or_else(|| "medium".to_owned())
            } else {
                item.default_effort
            };
            out.push(AeonModelEntry {
                display_name: if item.display_name.is_empty() {
                    item.id.clone()
                } else {
                    item.display_name
                },
                id: item.id,
                context_window: cw,
                max_context_window: mcw,
                max_output_tokens: item.max_output_tokens.unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS),
                default_effort,
                efforts,
                image_input: item.image_input.unwrap_or(true),
                is_custom: true,
            });
        }
    }
    out
}

pub const DEFAULT_MODELS: &[AeonModelSpec] = &[
    AeonModelSpec {
        id: "gpt-6.2-sol",
        display_name: "GPT-6.2-Sol",
        context_window: 500_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "medium",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
    AeonModelSpec {
        id: "gpt-6.2-astra",
        display_name: "GPT-6.2-Astra",
        context_window: 272_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "high",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
    AeonModelSpec {
        id: "gpt-6.1-terra",
        display_name: "GPT-6.1 Terra",
        context_window: 500_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "medium",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
    AeonModelSpec {
        id: "gpt-6.1-sol",
        display_name: "GPT-6.1-Sol",
        context_window: 500_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "medium",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
    AeonModelSpec {
        id: "gpt-6-sol",
        display_name: "GPT-6-Sol",
        context_window: 272_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "medium",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
    AeonModelSpec {
        id: "gpt-6-luna",
        display_name: "GPT-6-Luna",
        context_window: 272_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "low",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
    AeonModelSpec {
        id: "gpt-6-astra",
        display_name: "GPT-6-Astra",
        context_window: 272_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "high",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
    AeonModelSpec {
        id: "gpt-5.6-luna",
        display_name: "GPT-5.6-Luna",
        context_window: 272_000,
        max_context_window: MAX_MODEL_CONTEXT_WINDOW,
        max_output_tokens: 128_000,
        default_effort: "low",
        efforts: ALL_EFFORTS,
        image_input: true,
    },
];

#[must_use]
pub fn find_model(id: &str) -> Option<&'static AeonModelSpec> {
    let clean = strip_provider_prefix(id);
    DEFAULT_MODELS
        .iter()
        .find(|m| m.id.eq_ignore_ascii_case(clean))
}

#[must_use]
pub fn is_aeon_model(id: &str) -> bool {
    find_model(id).is_some()
}

#[must_use]
pub fn strip_provider_prefix(raw: &str) -> &str {
    let trimmed = raw.trim();
    for prefix in ["codex-aeon/", "aeon/"] {
        if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, prefix) {
            return rest.trim();
        }
    }
    trimmed
}

#[must_use]
pub fn strip_configured_prefix<'a>(raw: &'a str, configured_prefix: &str) -> &'a str {
    let trimmed = raw.trim();
    let prefix = configured_prefix.trim();
    if !prefix.is_empty()
        && let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, prefix)
    {
        return rest.trim();
    }
    strip_provider_prefix(trimmed)
}

fn strip_ascii_prefix_ignore_case<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    let head = input.get(..prefix.len())?;
    if head.eq_ignore_ascii_case(prefix) {
        Some(&input[prefix.len()..])
    } else {
        None
    }
}

#[must_use]
pub fn is_cloud_builtin_tool(name: &str) -> bool {
    CLOUD_BUILTIN_TOOL_NAMES.contains(&name)
}

#[must_use]
pub fn is_cloud_builtin_namespace(name: &str) -> bool {
    CLOUD_BUILTIN_NAMESPACES.contains(&name)
}

#[must_use]
pub fn build_aliased_tool_name(original: &str) -> String {
    if is_cloud_builtin_tool(original) {
        format!("{LOCAL_TOOL_ALIAS_PREFIX}{original}")
    } else {
        original.to_owned()
    }
}

#[must_use]
pub fn build_aliased_namespace_name(original: &str) -> String {
    if is_cloud_builtin_namespace(original) {
        format!("{LOCAL_TOOL_ALIAS_PREFIX}{original}")
    } else {
        original.to_owned()
    }
}

#[must_use]
pub fn normalize_effort(raw: Option<&str>, fallback: &'static str) -> &'static str {
    let Some(raw) = raw else {
        return fallback;
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "low" | "minimal" | "none" | "min" => "low",
        "medium" | "standard" => "medium",
        "high" | "extended" => "high",
        "xhigh" | "extra_high" | "extra-high" | "extrahigh" | "very_high" => "xhigh",
        "max" | "maximum" | "persistent" | "ultra" => "max",
        _ => fallback,
    }
}

#[must_use]
pub fn clamp_effort_for_model(model_id: &str, effort: &str) -> &'static str {
    let norm = normalize_effort(Some(effort), "medium");
    let Some(spec) = find_model(model_id) else {
        return norm;
    };
    if spec.efforts.contains(&norm) {
        return norm;
    }
    if let Some(idx) = VALID_EFFORTS.iter().position(|e| *e == norm) {
        for i in (0..idx).rev() {
            if spec.efforts.contains(&VALID_EFFORTS[i]) {
                return VALID_EFFORTS[i];
            }
        }
    }
    spec.efforts.last().copied().unwrap_or("medium")
}

#[must_use]
pub fn normalize_service_tier(raw: Option<&str>) -> Option<&'static str> {
    let raw = raw?;
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "default" | "standard" | "auto" | "none" | "off" | "disabled" => None,
        "fast" | "priority" | "enabled" => Some("fast"),
        "flex" => Some("flex"),
        "ultrafast" => Some("ultrafast"),
        _ => None,
    }
}

#[must_use]
pub fn get_model_context_window(model_id: &str) -> u64 {
    find_model(model_id).map_or(272_000, |m| m.context_window)
}

#[must_use]
pub fn get_max_model_context_window(model_id: &str) -> u64 {
    find_model(model_id).map_or(MAX_MODEL_CONTEXT_WINDOW, |m| m.max_context_window)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_effort_and_tier() {
        assert_eq!(normalize_effort(Some("extra_high"), "medium"), "xhigh");
        assert_eq!(normalize_effort(Some("ultra"), "medium"), "max");
        assert_eq!(normalize_effort(Some("minimal"), "medium"), "low");
        assert_eq!(normalize_service_tier(Some("priority")), Some("fast"));
        assert_eq!(normalize_service_tier(Some("enabled")), Some("fast"));
        assert_eq!(normalize_service_tier(Some("default")), None);
        assert_eq!(normalize_service_tier(Some("ultrafast")), Some("ultrafast"));
        assert_eq!(
            build_aliased_tool_name("exec_command"),
            "local__exec_command"
        );
        assert_eq!(build_aliased_tool_name("my_tool"), "my_tool");
    }
}
