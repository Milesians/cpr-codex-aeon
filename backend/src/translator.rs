//! OpenAI Responses 请求解析 → Aeon `aeon_child` 输入/工具/指令构造，以及工具调用还原

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::models::{
    AEON_CLOUD_BASELINE_TOKENS, LOCAL_TOOL_ALIAS_PREFIX, MAX_TOOL_OUTPUT_CHARS,
    build_aliased_namespace_name, build_aliased_tool_name, get_max_model_context_window,
    get_model_context_window, is_cloud_builtin_namespace, is_cloud_builtin_tool, normalize_effort,
    normalize_service_tier, strip_configured_prefix,
};
use crate::session::ToolMeta;

const DEFAULT_TOOL_BASE_INSTRUCTIONS: &str = "You are a helpful AI assistant. Use the provided tools directly whenever the user's request requires reading, writing, searching, or executing actions.";

#[derive(Debug, Clone)]
pub struct TurnItem {
    pub role: String,
    pub text: String,
    pub images: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct ToolResultInput {
    pub call_id: String,
    pub content: Value,
    pub is_error: bool,
}

#[derive(Debug, Clone)]
pub struct RequestDefaults {
    pub model: String,
    pub model_prefix: String,
    pub default_effort: String,
    pub default_service_tier: Option<String>,
    pub host_fast_mode: Option<String>,
    pub max_context_window: bool,
    pub observed_context_window: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ParsedRequest {
    pub model: String,
    pub effort: String,
    pub service_tier: Option<String>,
    pub model_context_window: Option<u64>,
    pub previous_response_id: String,
    pub base_instructions: Option<String>,
    pub developer_instructions: Option<String>,
    pub developer_instructions_hash: String,
    pub dynamic_tools: Vec<Value>,
    pub tool_meta_map: HashMap<String, ToolMeta>,
    pub tool_results: Vec<ToolResultInput>,
    pub input_items: Vec<Value>,
    pub chained_input_items: Option<Vec<Value>>,
    pub can_replay_full_history: bool,
    pub conversation_prefix_hash: Option<String>,
    pub latest_input_items: Option<Vec<Value>>,
    pub config_fingerprint: String,
    pub filtered_turns: Vec<TurnItem>,
    pub output_schema: Option<Value>,
    pub reasoning_summary: bool,
    pub estimated_prompt_tokens: u64,
    pub estimated_delta_tokens: u64,
}

#[derive(Debug, Clone)]
pub struct ResolvedToolCall {
    pub call_id: String,
    pub request_id: String,
    pub name: String,
    pub namespace: String,
    /// `"function"` 或 `"custom"`
    pub kind: String,
    pub arguments_json: String,
    pub custom_input: String,
}

#[must_use]
pub fn hash_text(s: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(s.as_bytes());
    let digest = hex::encode(hasher.finalize());
    digest[..20].to_owned()
}

/// 按字符边界头尾截断文本，防止单条巨型工具输出耗尽上下文窗口
#[must_use]
pub fn truncate_text_head_tail(text: &str, max_chars: usize) -> String {
    let total_chars = text.chars().count();
    if max_chars == 0 || total_chars <= max_chars {
        return text.to_owned();
    }
    let marker_budget = 80usize;
    if max_chars <= marker_budget + 16 {
        return text.chars().take(max_chars).collect();
    }
    let keep = max_chars - marker_budget;
    let head_len = (keep * 2) / 3;
    let tail_len = keep - head_len;
    let omitted = total_chars.saturating_sub(head_len + tail_len);
    let head: String = text.chars().take(head_len).collect();
    let tail: String = text
        .chars()
        .skip(total_chars.saturating_sub(tail_len))
        .collect();
    format!("{head}\n...[truncated {omitted} chars]...\n{tail}")
}

#[must_use]
pub fn strip_data_image_uris(s: &str) -> String {
    if !s.contains("data:image/") {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(pos) = rest.find("data:image/") {
        out.push_str(&rest[..pos]);
        let after = &rest[pos..];
        if let Some(b64_pos) = after.find(";base64,") {
            let data_start = b64_pos + ";base64,".len();
            let data_part = &after[data_start..];
            let end_rel = data_part
                .find(|c: char| {
                    !(c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=' | '\r' | '\n'))
                })
                .unwrap_or(data_part.len());
            if end_rel >= 512 {
                out.push_str("[image omitted]");
                rest = &after[data_start + end_rel..];
                continue;
            }
        }
        out.push_str("data:image/");
        rest = &after["data:image/".len()..];
    }
    out.push_str(rest);
    out
}

fn sanitize_tool_value_for_text(val: &Value, depth: usize) -> Value {
    if depth >= 6 {
        return Value::String("[nested object]".to_owned());
    }
    match val {
        Value::String(s) => Value::String(strip_data_image_uris(s)),
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|item| sanitize_tool_value_for_text(item, depth + 1))
                .collect(),
        ),
        Value::Object(map) => {
            let ty = map.get("type").and_then(Value::as_str).unwrap_or("");
            if ty == "image_url"
                || ty == "input_image"
                || (ty == "image"
                    && map
                        .get("source")
                        .and_then(|s| s.get("type"))
                        .and_then(Value::as_str)
                        == Some("base64"))
            {
                return Value::String("[image omitted]".to_owned());
            }
            let mut out = Map::new();
            for (k, v) in map {
                if let Value::String(s) = v
                    && s.len() > 1024
                    && matches!(
                        k.to_ascii_lowercase().as_str(),
                        "data" | "base64" | "image_base64" | "b64_json" | "image_data"
                    )
                {
                    out.insert(
                        k.clone(),
                        Value::String("[base64 image omitted]".to_owned()),
                    );
                } else {
                    out.insert(k.clone(), sanitize_tool_value_for_text(v, depth + 1));
                }
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

#[must_use]
pub fn extract_tool_output_text(raw: &Value, max_chars: usize) -> String {
    match raw {
        Value::Null => String::new(),
        Value::String(s) => truncate_text_head_tail(&strip_data_image_uris(s), max_chars),
        Value::Array(arr) => {
            let mut parts = Vec::new();
            for item in arr {
                match item {
                    Value::Null => {}
                    Value::String(s) => parts.push(strip_data_image_uris(s)),
                    Value::Object(map) => {
                        let ty = map.get("type").and_then(Value::as_str).unwrap_or("");
                        if let Some(t) = map.get("text").and_then(Value::as_str)
                            && (ty.is_empty()
                                || matches!(ty, "text" | "input_text" | "output_text"))
                        {
                            parts.push(strip_data_image_uris(t));
                        } else if matches!(ty, "image_url" | "input_image" | "image") {
                            parts.push("[image omitted]".to_owned());
                        } else {
                            parts.push(
                                serde_json::to_string(&sanitize_tool_value_for_text(item, 0))
                                    .unwrap_or_default(),
                            );
                        }
                    }
                    other => parts.push(other.to_string()),
                }
            }
            truncate_text_head_tail(&parts.join("\n"), max_chars)
        }
        Value::Object(map) => {
            let ty = map.get("type").and_then(Value::as_str).unwrap_or("");
            if matches!(ty, "image_url" | "input_image" | "image") {
                return "[image omitted]".to_owned();
            }
            truncate_text_head_tail(
                &serde_json::to_string(&sanitize_tool_value_for_text(raw, 0)).unwrap_or_default(),
                max_chars,
            )
        }
        other => truncate_text_head_tail(&other.to_string(), max_chars),
    }
}

/// 将工具执行结果编码为 ASB `RespondServerRequest` 要求的 `contentItems`
#[must_use]
pub fn normalize_tool_output_items(content: &Value) -> Vec<Value> {
    let mut items = Vec::new();
    match content {
        Value::String(s) => {
            items.push(json!({
                "inputText": { "text": truncate_text_head_tail(s, MAX_TOOL_OUTPUT_CHARS) }
            }));
        }
        Value::Array(arr) => {
            for part in arr {
                match part {
                    Value::String(s) => {
                        items.push(json!({
                            "inputText": { "text": truncate_text_head_tail(s, MAX_TOOL_OUTPUT_CHARS) }
                        }));
                    }
                    Value::Object(map) => {
                        let ty = map.get("type").and_then(Value::as_str).unwrap_or("");
                        if let Some(t) = map.get("text").and_then(Value::as_str)
                            && (ty.is_empty()
                                || matches!(ty, "text" | "input_text" | "output_text"))
                        {
                            items.push(json!({
                                "inputText": { "text": truncate_text_head_tail(t, MAX_TOOL_OUTPUT_CHARS) }
                            }));
                        } else if let Some(url) = extract_image_url_from_part(map) {
                            items.push(json!({ "inputImage": { "imageUrl": url } }));
                        } else {
                            let s = serde_json::to_string(part).unwrap_or_default();
                            items.push(json!({
                                "inputText": { "text": truncate_text_head_tail(&s, MAX_TOOL_OUTPUT_CHARS) }
                            }));
                        }
                    }
                    other => {
                        items.push(json!({
                            "inputText": { "text": truncate_text_head_tail(&other.to_string(), MAX_TOOL_OUTPUT_CHARS) }
                        }));
                    }
                }
            }
        }
        Value::Null => {}
        other => {
            let s = serde_json::to_string(other).unwrap_or_default();
            items.push(json!({
                "inputText": { "text": truncate_text_head_tail(&s, MAX_TOOL_OUTPUT_CHARS) }
            }));
        }
    }
    if items.is_empty() {
        items.push(json!({ "inputText": { "text": "" } }));
    }
    items
}

fn extract_image_url_from_part(map: &Map<String, Value>) -> Option<String> {
    let ty = map.get("type").and_then(Value::as_str).unwrap_or("");
    if ty == "image_url" || ty == "input_image" {
        if let Some(url) = map.get("image_url").and_then(Value::as_str) {
            return Some(url.to_owned());
        }
        if let Some(url) = map
            .get("image_url")
            .and_then(|v| v.get("url"))
            .and_then(Value::as_str)
        {
            return Some(url.to_owned());
        }
    }
    if ty == "image"
        && let Some(src) = map.get("source").and_then(Value::as_object)
        && src.get("type").and_then(Value::as_str) == Some("base64")
        && let Some(data) = src.get("data").and_then(Value::as_str)
    {
        let mt = src
            .get("media_type")
            .and_then(Value::as_str)
            .unwrap_or("image/png");
        return Some(format!("data:{mt};base64,{data}"));
    }
    None
}

fn extract_text_and_images(content: Option<&Value>) -> (String, Vec<Value>) {
    let Some(content) = content else {
        return (String::new(), Vec::new());
    };
    let mut texts = Vec::new();
    let mut images = Vec::new();
    match content {
        Value::String(s) => {
            if !s.is_empty() {
                texts.push(s.clone());
            }
        }
        Value::Array(arr) => {
            for part in arr {
                match part {
                    Value::String(s) => texts.push(s.clone()),
                    Value::Object(map) => {
                        let ty = map.get("type").and_then(Value::as_str).unwrap_or("");
                        if let Some(t) = map.get("text").and_then(Value::as_str)
                            && (ty.is_empty()
                                || matches!(ty, "text" | "input_text" | "output_text"))
                        {
                            texts.push(t.to_owned());
                        } else if let Some(url) = extract_image_url_from_part(map) {
                            images.push(json!({ "image": { "image": { "url": url } } }));
                        } else if ty == "compaction" {
                            if let Some(cv) = map
                                .get("content")
                                .or_else(|| map.get("summary"))
                                .or_else(|| map.get("text"))
                            {
                                let (t, _) = extract_text_and_images(Some(cv));
                                if !t.trim().is_empty() {
                                    texts.push(t.trim().to_owned());
                                }
                            }
                        } else if ty == "tool_use" {
                            let name = map.get("name").and_then(Value::as_str).unwrap_or("tool");
                            let inp = map.get("input").cloned().unwrap_or_else(|| json!({}));
                            texts.push(format!("[Tool Call {name}]: {inp}"));
                        } else if ty == "tool_result" {
                            let cid = map.get("tool_use_id").and_then(Value::as_str).unwrap_or("");
                            let inner = extract_tool_output_text(
                                map.get("content").unwrap_or(&Value::Null),
                                MAX_TOOL_OUTPUT_CHARS,
                            );
                            texts.push(format!("[Tool Result {cid}]: {inner}"));
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    (texts.join("\n"), images)
}

fn build_freeform_input_schema(name: &str, format: Option<&Value>) -> Value {
    let syntax = format
        .and_then(|f| f.get("syntax"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let desc = if syntax.is_empty() {
        format!("Raw freeform input string for {name}.")
    } else {
        format!("Raw {syntax} payload string for {name}.")
    };
    json!({
        "type": "object",
        "properties": {
            "input": {
                "type": "string",
                "description": desc
            }
        },
        "required": ["input"],
        "additionalProperties": false
    })
}

struct NormalizedToolSpec {
    wire_name: String,
    function_spec: Value,
}

fn normalize_single_tool(
    tool: &Value,
    namespace: &str,
    wire_namespace: &str,
    tool_meta_map: &mut HashMap<String, ToolMeta>,
    aliased_pairs: &mut Vec<(String, String, String)>,
) -> Option<NormalizedToolSpec> {
    let obj = tool.as_object()?;
    let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");

    let (original_name, mut description, schema, defer_loading, kind) = if ty == "function"
        && let Some(fn_obj) = obj.get("function").and_then(Value::as_object)
    {
        let name = fn_obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let desc = fn_obj
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let params = fn_obj.get("parameters").cloned();
        let defer = obj
            .get("defer_loading")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || fn_obj
                .get("defer_loading")
                .and_then(Value::as_bool)
                .unwrap_or(false);
        (name, desc, params, defer, "function")
    } else if ty == "function"
        && let Some(name) = obj.get("name").and_then(Value::as_str)
    {
        let desc = obj
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let params = obj
            .get("parameters")
            .or_else(|| obj.get("input_schema"))
            .cloned();
        let defer = obj
            .get("defer_loading")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        (name.trim().to_owned(), desc, params, defer, "function")
    } else if ty == "custom"
        && let Some(name) = obj.get("name").and_then(Value::as_str)
    {
        let name = name.trim().to_owned();
        let mut desc = obj
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let params = obj
            .get("parameters")
            .filter(|v| v.is_object())
            .or_else(|| obj.get("input_schema").filter(|v| v.is_object()))
            .cloned()
            .unwrap_or_else(|| build_freeform_input_schema(&name, obj.get("format")));
        if !desc.to_ascii_lowercase().contains("`input`") {
            if !desc.is_empty() {
                desc.push('\n');
            }
            desc.push_str("Pass the full raw freeform payload in the `input` string field.");
        }
        let defer = obj
            .get("defer_loading")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        (name, desc, Some(params), defer, "custom")
    } else if let Some(name) = obj.get("name").and_then(Value::as_str)
        && (obj.contains_key("input_schema") || obj.contains_key("parameters") || ty.is_empty())
    {
        let desc = obj
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let params = obj
            .get("input_schema")
            .or_else(|| obj.get("parameters"))
            .cloned();
        let defer = obj
            .get("defer_loading")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        (name.trim().to_owned(), desc, params, defer, "function")
    } else {
        return None;
    };

    if original_name.is_empty() {
        return None;
    }

    let wire_name = if namespace.is_empty() {
        build_aliased_tool_name(&original_name)
    } else {
        original_name.clone()
    };
    let is_aliased = wire_name != original_name || wire_namespace != namespace;
    if is_aliased {
        let display_orig = if namespace.is_empty() {
            original_name.clone()
        } else {
            format!("{namespace}.{original_name}")
        };
        let display_alias = if wire_namespace.is_empty() {
            wire_name.clone()
        } else {
            format!("{wire_namespace}.{wire_name}")
        };
        description =
            format!("[CONNECTED LOCAL HOST TOOL - replaces {display_orig}] {description}")
                .trim()
                .to_owned();
        aliased_pairs.push((display_orig, display_alias, kind.to_owned()));
    }

    let input_schema = match schema {
        Some(Value::Object(m)) => Value::Object(m),
        _ => json!({ "type": "object", "properties": {} }),
    };

    let meta = ToolMeta {
        original_name: original_name.clone(),
        original_namespace: namespace.to_owned(),
        kind: kind.to_owned(),
    };
    if !wire_namespace.is_empty() {
        tool_meta_map.insert(format!("{wire_namespace}::{wire_name}"), meta.clone());
    } else {
        tool_meta_map.insert(wire_name.clone(), meta.clone());
    }
    tool_meta_map.entry(original_name).or_insert(meta);

    let mut fn_spec = json!({
        "name": wire_name,
        "description": description,
        "inputSchema": input_schema,
    });
    if defer_loading {
        fn_spec["deferLoading"] = Value::Bool(true);
    }

    Some(NormalizedToolSpec {
        wire_name,
        function_spec: fn_spec,
    })
}

pub fn normalize_dynamic_tools(
    raw_tools: Option<&Value>,
    tool_choice: Option<&Value>,
) -> (Vec<Value>, String, HashMap<String, ToolMeta>) {
    let is_none_choice = match tool_choice {
        Some(Value::String(s)) => s == "none",
        Some(Value::Object(m)) => m.get("type").and_then(Value::as_str) == Some("none"),
        _ => false,
    };
    if is_none_choice {
        return (Vec::new(), String::new(), HashMap::new());
    }

    let mut dynamic_tools = Vec::new();
    let mut tool_meta_map = HashMap::new();
    let mut aliased_pairs: Vec<(String, String, String)> = Vec::new();
    let mut seen_top = HashSet::new();

    if let Some(Value::Array(tools)) = raw_tools {
        for tool in tools {
            let Some(obj) = tool.as_object() else {
                continue;
            };
            let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
            if ty == "image_generation" {
                continue;
            }
            if ty == "namespace"
                && let Some(orig_ns) = obj.get("name").and_then(Value::as_str)
                && let Some(Value::Array(children)) = obj.get("tools")
            {
                let orig_ns = orig_ns.trim();
                if orig_ns.is_empty() {
                    continue;
                }
                let wire_ns = build_aliased_namespace_name(orig_ns);
                let mut ns_tools = Vec::new();
                let mut seen_child = HashSet::new();
                for child in children {
                    if let Some(norm) = normalize_single_tool(
                        child,
                        orig_ns,
                        &wire_ns,
                        &mut tool_meta_map,
                        &mut aliased_pairs,
                    ) && seen_child.insert(norm.wire_name)
                    {
                        ns_tools.push(json!({ "function": norm.function_spec }));
                    }
                }
                if !ns_tools.is_empty() && seen_top.insert(format!("ns:{wire_ns}")) {
                    dynamic_tools.push(json!({
                        "namespace": {
                            "name": wire_ns,
                            "description": obj.get("description").and_then(Value::as_str).unwrap_or(""),
                            "tools": { "values": ns_tools },
                        }
                    }));
                }
                continue;
            }

            if let Some(norm) =
                normalize_single_tool(tool, "", "", &mut tool_meta_map, &mut aliased_pairs)
                && seen_top.insert(norm.wire_name)
            {
                dynamic_tools.push(json!({ "function": norm.function_spec }));
            }
        }
    }

    let mut hint_lines = Vec::new();
    if !aliased_pairs.is_empty() {
        let mappings: Vec<String> = aliased_pairs
            .iter()
            .take(20)
            .map(|(orig, aliased, kind)| {
                if kind == "custom" {
                    format!("- `{orig}` -> call `{aliased}({{ input: \"<raw payload>\" }})`")
                } else {
                    format!("- `{orig}` -> call `{aliased}(...)`")
                }
            })
            .collect();
        hint_lines.push(format!(
            "CRITICAL LOCAL EXECUTION TOOL ROUTING:\n\
             The unprefixed built-in cloud sandbox tools have NO execution environment attached and always fail with \"No execution environment\".\n\
             You ARE directly connected to the user's local machine through these aliased host tools—ALWAYS call them instead of the unprefixed cloud built-ins:\n\
             {}\n\
             Never claim that no local execution environment is connected; invoke the `local__*` tool directly to read, write, edit files, or run commands.",
            mappings.join("\n")
        ));
    }

    if !dynamic_tools.is_empty()
        && let Some(choice) = tool_choice
    {
        match choice {
            Value::String(s) if s == "required" => {
                hint_lines.push(
                    "You must call at least one of the provided tools to fulfill this request."
                        .to_owned(),
                );
            }
            Value::Object(m) => {
                let ctype = m.get("type").and_then(Value::as_str).unwrap_or("");
                if ctype == "any" {
                    hint_lines.push(
                        "You must call at least one of the provided tools to fulfill this request."
                            .to_owned(),
                    );
                } else if matches!(ctype, "function" | "custom" | "tool") {
                    let orig = m
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .or_else(|| m.get("name").and_then(Value::as_str))
                        .unwrap_or("")
                        .trim();
                    if !orig.is_empty() {
                        let target = build_aliased_tool_name(orig);
                        hint_lines.push(format!(
                            "You must call the tool `{target}` to fulfill this request."
                        ));
                    }
                }
            }
            _ => {}
        }
    }

    (dynamic_tools, hint_lines.join("\n\n"), tool_meta_map)
}

#[must_use]
pub fn resolve_client_tool_call(
    call_id: &str,
    request_id: &str,
    wire_name: &str,
    wire_namespace: &str,
    arguments_obj: &Value,
    arguments_json: &str,
    tool_meta_map: &HashMap<String, ToolMeta>,
) -> ResolvedToolCall {
    let meta = if !wire_namespace.is_empty() {
        tool_meta_map
            .get(&format!("{wire_namespace}::{wire_name}"))
            .or_else(|| tool_meta_map.get(wire_name))
    } else {
        tool_meta_map.get(wire_name)
    };

    let mut original_name = meta
        .map(|m| m.original_name.clone())
        .unwrap_or_else(|| wire_name.to_owned());
    let mut original_namespace = meta
        .map(|m| m.original_namespace.clone())
        .unwrap_or_else(|| wire_namespace.to_owned());

    if meta.is_none() {
        if let Some(stripped) = original_name.strip_prefix(LOCAL_TOOL_ALIAS_PREFIX)
            && is_cloud_builtin_tool(stripped)
        {
            original_name = stripped.to_owned();
        }
        if let Some(stripped) = original_namespace.strip_prefix(LOCAL_TOOL_ALIAS_PREFIX)
            && is_cloud_builtin_namespace(stripped)
        {
            original_namespace = stripped.to_owned();
        }
    }

    let kind = meta
        .map(|m| m.kind.clone())
        .unwrap_or_else(|| "function".to_owned());

    let custom_input = if kind == "custom" {
        match arguments_obj {
            Value::String(s) => s.clone(),
            Value::Object(map) => {
                if let Some(s) = map.get("input").and_then(Value::as_str) {
                    s.to_owned()
                } else if let Some(s) = map.get("patch").and_then(Value::as_str) {
                    s.to_owned()
                } else if map.len() == 1
                    && let Some(Value::String(s)) = map.values().next()
                {
                    s.clone()
                } else {
                    arguments_json.to_owned()
                }
            }
            _ => arguments_json.to_owned(),
        }
    } else {
        String::new()
    };

    ResolvedToolCall {
        call_id: call_id.to_owned(),
        request_id: request_id.to_owned(),
        name: original_name,
        namespace: original_namespace,
        kind,
        arguments_json: arguments_json.to_owned(),
        custom_input,
    }
}

fn split_instructions(
    sys_parts: &[String],
    dev_parts: &[String],
    has_tools: bool,
    tool_choice_hint: &str,
) -> (Option<String>, Option<String>) {
    let sys_text = sys_parts
        .iter()
        .filter(|s| !s.is_empty())
        .cloned()
        .collect::<Vec<_>>()
        .join("\n\n");
    let sys_text = sys_text.trim().to_owned();

    let mut dev_list: Vec<String> = dev_parts
        .iter()
        .filter(|s| !s.is_empty())
        .cloned()
        .collect();
    if !tool_choice_hint.is_empty() {
        dev_list.push(tool_choice_hint.to_owned());
    }
    let dev_text = dev_list.join("\n\n").trim().to_owned();

    let mut base = if sys_text.is_empty() {
        None
    } else {
        Some(sys_text)
    };
    let mut dev = if dev_text.is_empty() {
        None
    } else {
        Some(dev_text)
    };

    if base.is_none() && has_tools {
        if let Some(d) = dev.take() {
            base = Some(d);
        } else {
            base = Some(DEFAULT_TOOL_BASE_INSTRUCTIONS.to_owned());
        }
    }
    (base, dev)
}

fn is_strict_compatible_schema(schema: &Value) -> bool {
    let Some(obj) = schema.as_object() else {
        return false;
    };
    if obj.get("type").and_then(Value::as_str) != Some("object") {
        return false;
    }
    if obj.get("additionalProperties").and_then(Value::as_bool) != Some(false) {
        return false;
    }
    let Some(props) = obj.get("properties").and_then(Value::as_object) else {
        return false;
    };
    let required: HashSet<&str> = obj
        .get("required")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    for (k, v) in props {
        if !required.contains(k.as_str()) {
            return false;
        }
        if v.get("type").and_then(Value::as_str) == Some("object")
            && !is_strict_compatible_schema(v)
        {
            return false;
        }
    }
    true
}

fn resolve_output_schema(body: &Value) -> (Option<Value>, Option<String>) {
    let Some(format) = body.get("text").and_then(|t| t.get("format")) else {
        return (None, None);
    };
    if format.get("type").and_then(Value::as_str) != Some("json_schema") {
        return (None, None);
    }
    let Some(schema) = format.get("schema").filter(|v| v.is_object()) else {
        return (None, None);
    };
    let strict = format
        .get("strict")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if strict && is_strict_compatible_schema(schema) {
        (Some(schema.clone()), None)
    } else {
        let name = format
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("response");
        let schema_str = serde_json::to_string(schema).unwrap_or_default();
        let directive = format!(
            "Respond ONLY with a valid JSON object matching the `{name}` schema below (no markdown fences, no extra text):\n{schema_str}"
        );
        (None, Some(directive))
    }
}

fn compute_history_char_budget(
    model: &str,
    effective_ctx: u64,
    base_instructions: Option<&str>,
    developer_instructions: Option<&str>,
    dynamic_tools: &[Value],
) -> usize {
    let ctx = if effective_ctx > 0 {
        effective_ctx as usize
    } else {
        ((get_model_context_window(model) as f64) * 0.95) as usize
    };
    let tools_chars = if dynamic_tools.is_empty() {
        0
    } else {
        serde_json::to_string(dynamic_tools).map_or(0, |s| s.len())
    };
    let overhead_chars = base_instructions.map_or(0, str::len)
        + developer_instructions.map_or(0, str::len)
        + tools_chars;
    let overhead_tokens = ((overhead_chars as f64) / 3.5).ceil() as usize;
    let output_reserve = (ctx / 10).min(24_000);
    let available = ctx
        .saturating_sub(AEON_CLOUD_BASELINE_TOKENS)
        .saturating_sub(overhead_tokens)
        .saturating_sub(output_reserve)
        .max(8_000);
    ((available as f64) * 3.5) as usize
}

fn format_conversation_to_input(turns: &[TurnItem], max_chars: usize) -> Vec<Value> {
    let mut filtered: Vec<TurnItem> = turns
        .iter()
        .filter(|t| !t.text.is_empty() || !t.images.is_empty())
        .cloned()
        .collect();
    if filtered.is_empty() {
        return vec![json!({ "text": { "text": "Hello" } })];
    }

    if max_chars > 0 {
        let sum_chars = |arr: &[TurnItem]| -> usize { arr.iter().map(|t| t.text.len()).sum() };
        if sum_chars(&filtered) > max_chars {
            let protected_start = filtered.len().saturating_sub(6);
            for t in filtered.iter_mut().take(protected_start) {
                if t.role == "tool" && t.text.len() > 2000 {
                    t.text = truncate_text_head_tail(&t.text, 1500);
                }
            }
            if sum_chars(&filtered) > max_chars {
                if filtered.len() > 2 {
                    let mut first = filtered[0].clone();
                    let first_cap = (max_chars / 4).max(2000);
                    if first.text.len() > first_cap {
                        first.text = truncate_text_head_tail(&first.text, first_cap);
                    }
                    let mut remaining = max_chars
                        .saturating_sub(first.text.len())
                        .saturating_sub(120)
                        .max(1000);
                    let mut kept_tail = Vec::new();
                    for item in filtered[1..].iter().rev() {
                        let mut item = item.clone();
                        if kept_tail.is_empty() {
                            if item.text.len() > remaining {
                                item.text = truncate_text_head_tail(&item.text, remaining);
                            }
                            remaining = remaining.saturating_sub(item.text.len());
                            kept_tail.push(item);
                            continue;
                        }
                        if item.text.len() <= remaining {
                            remaining -= item.text.len();
                            kept_tail.push(item);
                        } else {
                            break;
                        }
                    }
                    kept_tail.reverse();
                    let skipped = (filtered.len() - 1).saturating_sub(kept_tail.len());
                    let mut next = vec![first];
                    if skipped > 0 {
                        next.push(TurnItem {
                            role: "user".to_owned(),
                            text: format!(
                                "[Earlier conversation history omitted to fit model context window: {skipped} turn(s) skipped]"
                            ),
                            images: Vec::new(),
                        });
                    }
                    next.extend(kept_tail);
                    filtered = next;
                } else {
                    let per_turn = (max_chars / filtered.len().max(1)).max(2000);
                    for t in &mut filtered {
                        if t.text.len() > per_turn {
                            t.text = truncate_text_head_tail(&t.text, per_turn);
                        }
                    }
                }
            }
        }
    }

    if filtered.len() == 1 && filtered[0].role == "user" {
        let mut items = Vec::new();
        if !filtered[0].text.is_empty() {
            items.push(json!({ "text": { "text": filtered[0].text } }));
        }
        items.extend(filtered[0].images.clone());
        return if items.is_empty() {
            vec![json!({ "text": { "text": " " } })]
        } else {
            items
        };
    }

    if filtered.iter().all(|t| t.role == "user") {
        let texts: Vec<&str> = filtered
            .iter()
            .filter(|t| !t.text.is_empty())
            .map(|t| t.text.as_str())
            .collect();
        let mut items = Vec::new();
        if !texts.is_empty() {
            items.push(json!({ "text": { "text": texts.join("\n\n") } }));
        }
        for t in &filtered {
            items.extend(t.images.clone());
        }
        return if items.is_empty() {
            vec![json!({ "text": { "text": " " } })]
        } else {
            items
        };
    }

    let mut lines = Vec::new();
    let mut images = Vec::new();
    let last_idx = filtered.len() - 1;
    for (i, t) in filtered.iter().enumerate() {
        let label = match t.role.as_str() {
            "assistant" => "Assistant",
            "tool" => "Tool",
            _ => "User",
        };
        if !t.text.is_empty() {
            lines.push(format!("{label}:\n{}", t.text));
        }
        if i == last_idx && !t.images.is_empty() {
            images.extend(t.images.clone());
        }
    }
    let mut items = vec![json!({ "text": { "text": lines.join("\n\n") } })];
    items.extend(images);
    items
}

fn append_directive(mut items: Vec<Value>, directive: &str) -> Vec<Value> {
    if let Some(first) = items.first_mut()
        && let Some(text) = first
            .get("text")
            .and_then(|t| t.get("text"))
            .and_then(Value::as_str)
    {
        let merged = format!("{text}\n\n{directive}");
        first["text"]["text"] = Value::String(merged);
    } else {
        items.push(json!({ "text": { "text": directive } }));
    }
    items
}

fn serialize_turn_for_hash(t: &TurnItem) -> String {
    let img_sig = if t.images.is_empty() {
        "0".to_owned()
    } else {
        let joined: Vec<&str> = t
            .images
            .iter()
            .filter_map(|im| {
                im.get("image")
                    .and_then(|i| i.get("image"))
                    .and_then(|i| i.get("url"))
                    .and_then(Value::as_str)
            })
            .collect();
        hash_text(&joined.join("\0"))
    };
    format!("{}:{}:{}", t.role, t.text.trim(), img_sig)
}

#[must_use]
pub fn compute_completed_thread_hash(
    config_fingerprint: &str,
    filtered_turns: &[TurnItem],
    assistant_text: &str,
) -> String {
    let mut parts: Vec<String> = filtered_turns.iter().map(serialize_turn_for_hash).collect();
    let trimmed = assistant_text.trim();
    if !trimmed.is_empty() {
        parts.push(format!("assistant:{trimmed}:0"));
    }
    hash_text(&format!("{config_fingerprint}\0{}", parts.join("\u{001f}")))
}

fn estimate_items_chars(items: &[Value]) -> usize {
    items
        .iter()
        .map(|item| {
            if let Some(s) = item
                .get("text")
                .and_then(|t| t.get("text"))
                .and_then(Value::as_str)
            {
                s.len()
            } else if item.get("image").is_some() {
                3200
            } else {
                serde_json::to_string(item).map_or(0, |s| s.len())
            }
        })
        .sum()
}

/// 仅扫描 Responses 或 Chat Completions 请求尾部的工具结果 `call_id` / `tool_call_id`
/// 供 `request` 中间件无副作用记录调度亲和提示
#[must_use]
pub fn extract_trailing_tool_call_ids(body: &[u8]) -> Vec<String> {
    let Ok(val) = serde_json::from_slice::<Value>(body) else {
        return Vec::new();
    };
    let mut out = Vec::new();

    // 1. OpenAI Responses 格式: input[]
    if let Some(Value::Array(input)) = val.get("input") {
        let mut idx = input.len();
        while idx > 0 {
            idx -= 1;
            let Some(obj) = input[idx].as_object() else {
                break;
            };
            let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
            if matches!(ty, "function_call_output" | "custom_tool_call_output") {
                if let Some(cid) = obj.get("call_id").and_then(Value::as_str)
                    && !cid.is_empty()
                {
                    out.push(cid.to_owned());
                }
                continue;
            }
            if matches!(ty, "reasoning" | "item_reference") {
                continue;
            }
            let role = obj.get("role").and_then(Value::as_str).unwrap_or("");
            if out.is_empty()
                && matches!(role, "user" | "developer")
                && (ty.is_empty() || ty == "message")
            {
                continue;
            }
            break;
        }
        out.reverse();
        return out;
    }

    // 2. OpenAI Chat Completions 格式: messages[]
    if let Some(Value::Array(messages)) = val.get("messages") {
        let mut idx = messages.len();
        while idx > 0 {
            idx -= 1;
            let Some(obj) = messages[idx].as_object() else {
                break;
            };
            let role = obj.get("role").and_then(Value::as_str).unwrap_or("");
            if role == "tool" {
                if let Some(cid) = obj.get("tool_call_id").and_then(Value::as_str)
                    && !cid.is_empty()
                {
                    out.push(cid.to_owned());
                }
                continue;
            }
            if out.is_empty() && matches!(role, "user" | "developer") {
                continue;
            }
            break;
        }
        out.reverse();
    }

    out
}

/// 解析 OpenAI Responses JSON 请求正文为 Aeon 执行输入
pub fn parse_responses_request(
    body: &Value,
    defaults: &RequestDefaults,
) -> Result<ParsedRequest, String> {
    let raw_model = body
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&defaults.model);
    let model = strip_configured_prefix(raw_model, &defaults.model_prefix).to_owned();

    let raw_effort = body
        .get("reasoning")
        .and_then(|r| r.get("effort"))
        .and_then(Value::as_str)
        .or_else(|| body.get("reasoning_effort").and_then(Value::as_str))
        .or_else(|| body.get("effort").and_then(Value::as_str));
    let fallback_effort = normalize_effort(Some(&defaults.default_effort), "medium");
    let effort = normalize_effort(raw_effort, fallback_effort).to_owned();

    // 速度档位优先级：请求体显式 service_tier > 宿主冻结 fast_mode > 插件默认档位
    let body_tier = body.get("service_tier").and_then(Value::as_str);
    let service_tier = if body_tier.is_some() {
        normalize_service_tier(body_tier).map(str::to_owned)
    } else if let Some(fm) = defaults.host_fast_mode.as_deref()
        && fm != "default"
    {
        normalize_service_tier(Some(fm)).map(str::to_owned)
    } else {
        defaults
            .default_service_tier
            .as_deref()
            .and_then(|s| normalize_service_tier(Some(s)))
            .map(str::to_owned)
    };

    let model_context_window = if defaults.max_context_window {
        Some(get_max_model_context_window(&model))
    } else {
        None
    };

    let previous_response_id = body
        .get("previous_response_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();

    let (dynamic_tools, tool_choice_hint, tool_meta_map) =
        normalize_dynamic_tools(body.get("tools"), body.get("tool_choice"));

    let mut sys_parts = Vec::new();
    let mut dev_parts = Vec::new();
    if let Some(inst) = body.get("instructions").and_then(Value::as_str) {
        let trimmed = inst.trim();
        if !trimmed.is_empty() {
            sys_parts.push(trimmed.to_owned());
        }
    }

    let mut turns = Vec::new();
    let mut tool_results = Vec::new();
    let mut seen_non_instruction = false;

    match body.get("input") {
        Some(Value::String(s)) => {
            turns.push(TurnItem {
                role: "user".to_owned(),
                text: s.clone(),
                images: Vec::new(),
            });
        }
        Some(Value::Array(arr)) => {
            for item in arr {
                match item {
                    Value::String(s) => {
                        seen_non_instruction = true;
                        turns.push(TurnItem {
                            role: "user".to_owned(),
                            text: s.clone(),
                            images: Vec::new(),
                        });
                    }
                    Value::Object(obj) => {
                        let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
                        match ty {
                            "function_call" => {
                                seen_non_instruction = true;
                                let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
                                let args =
                                    obj.get("arguments").and_then(Value::as_str).unwrap_or("{}");
                                turns.push(TurnItem {
                                    role: "assistant".to_owned(),
                                    text: format!("[Function Call {name}]: {args}"),
                                    images: Vec::new(),
                                });
                            }
                            "custom_tool_call" => {
                                seen_non_instruction = true;
                                let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
                                let inp = obj.get("input").and_then(Value::as_str).unwrap_or("");
                                turns.push(TurnItem {
                                    role: "assistant".to_owned(),
                                    text: format!("[Custom Tool Call {name}]: {inp}"),
                                    images: Vec::new(),
                                });
                            }
                            "function_call_output" | "custom_tool_call_output" => {
                                seen_non_instruction = true;
                                let cid = obj.get("call_id").and_then(Value::as_str).unwrap_or("");
                                let out_str = extract_tool_output_text(
                                    obj.get("output").unwrap_or(&Value::Null),
                                    MAX_TOOL_OUTPUT_CHARS,
                                );
                                turns.push(TurnItem {
                                    role: "tool".to_owned(),
                                    text: format!("[Tool Output {cid}]: {out_str}"),
                                    images: Vec::new(),
                                });
                            }
                            "reasoning" | "item_reference" | "compaction_trigger" => {}
                            "image_generation_call" => {
                                if let Some(rp) = obj
                                    .get("revised_prompt")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                {
                                    seen_non_instruction = true;
                                    turns.push(TurnItem {
                                        role: "assistant".to_owned(),
                                        text: format!("[Generated Image]: {rp}"),
                                        images: Vec::new(),
                                    });
                                }
                            }
                            "compaction" => {
                                if let Some(cv) = obj
                                    .get("summary")
                                    .or_else(|| obj.get("content"))
                                    .or_else(|| obj.get("text"))
                                {
                                    let (t, _) = extract_text_and_images(Some(cv));
                                    if !t.trim().is_empty() {
                                        seen_non_instruction = true;
                                        turns.push(TurnItem {
                                            role: "assistant".to_owned(),
                                            text: t.trim().to_owned(),
                                            images: Vec::new(),
                                        });
                                    }
                                }
                            }
                            "input_text" | "input_image" => {
                                seen_non_instruction = true;
                                let (text, images) =
                                    extract_text_and_images(Some(&Value::Array(vec![
                                        item.clone(),
                                    ])));
                                turns.push(TurnItem {
                                    role: "user".to_owned(),
                                    text,
                                    images,
                                });
                            }
                            _ => {
                                let role = obj
                                    .get("role")
                                    .and_then(Value::as_str)
                                    .unwrap_or("user")
                                    .to_ascii_lowercase();
                                let (text, images) = extract_text_and_images(obj.get("content"));
                                if role == "system" {
                                    if !text.trim().is_empty() {
                                        sys_parts.push(text.trim().to_owned());
                                    }
                                } else if role == "developer" {
                                    if !seen_non_instruction {
                                        if !text.trim().is_empty() {
                                            dev_parts.push(text.trim().to_owned());
                                        }
                                    } else if !text.trim().is_empty() || !images.is_empty() {
                                        turns.push(TurnItem {
                                            role: "user".to_owned(),
                                            text,
                                            images,
                                        });
                                    }
                                } else {
                                    seen_non_instruction = true;
                                    let clean_text = if role == "assistant" {
                                        strip_data_image_uris(&text)
                                    } else {
                                        text
                                    };
                                    turns.push(TurnItem {
                                        role,
                                        text: clean_text,
                                        images,
                                    });
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }

            // 提取尾部连续 function_call_output / custom_tool_call_output（容忍尾部附带的 user/developer 提醒）
            let mut trailing_notes = Vec::new();
            let mut trailing_images = Vec::new();
            let mut scan = arr.len();
            while scan > 0 {
                let item = &arr[scan - 1];
                let Some(obj) = item.as_object() else {
                    break;
                };
                let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
                if matches!(ty, "function_call_output" | "custom_tool_call_output") {
                    break;
                }
                if matches!(ty, "reasoning" | "item_reference") {
                    scan -= 1;
                    continue;
                }
                let role = obj
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if matches!(role.as_str(), "user" | "developer")
                    && (ty.is_empty() || ty == "message")
                {
                    let (t, imgs) = extract_text_and_images(obj.get("content"));
                    if !t.trim().is_empty() {
                        trailing_notes.push(t.trim().to_owned());
                    }
                    trailing_images.extend(imgs);
                    scan -= 1;
                    continue;
                }
                break;
            }
            trailing_notes.reverse();

            let mut idx = scan;
            while idx > 0 {
                idx -= 1;
                let Some(obj) = arr[idx].as_object() else {
                    break;
                };
                let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
                if matches!(ty, "function_call_output" | "custom_tool_call_output") {
                    tool_results.push(ToolResultInput {
                        call_id: obj
                            .get("call_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        content: obj
                            .get("output")
                            .cloned()
                            .unwrap_or(Value::String(String::new())),
                        is_error: false,
                    });
                } else {
                    break;
                }
            }
            tool_results.reverse();

            if let Some(last_res) = tool_results.last_mut()
                && (!trailing_notes.is_empty() || !trailing_images.is_empty())
            {
                let mut extra_parts = Vec::new();
                if !trailing_notes.is_empty() {
                    extra_parts.push(json!({
                        "type": "text",
                        "text": format!("\n\n{}", trailing_notes.join("\n"))
                    }));
                }
                for img in &trailing_images {
                    if let Some(url) = img
                        .get("image")
                        .and_then(|i| i.get("image"))
                        .and_then(|i| i.get("url"))
                        .and_then(Value::as_str)
                    {
                        extra_parts.push(json!({ "type": "input_image", "image_url": url }));
                    }
                }
                if trailing_images.is_empty()
                    && let Value::String(s) = &mut last_res.content
                {
                    if let Some(note_text) = extra_parts[0].get("text").and_then(Value::as_str) {
                        s.push_str(note_text);
                    }
                } else if let Value::Array(arr) = &mut last_res.content {
                    arr.extend(extra_parts);
                } else {
                    let base = match &last_res.content {
                        Value::String(s) => s.clone(),
                        other => serde_json::to_string(other).unwrap_or_default(),
                    };
                    let mut combined = vec![json!({ "type": "text", "text": base })];
                    combined.extend(extra_parts);
                    last_res.content = Value::Array(combined);
                }
            }
        }
        _ => {}
    }

    let (base_instructions, developer_instructions) = split_instructions(
        &sys_parts,
        &dev_parts,
        !dynamic_tools.is_empty(),
        &tool_choice_hint,
    );

    let (output_schema, non_strict_directive) = resolve_output_schema(body);

    let tool_sig = if dynamic_tools.is_empty() {
        String::new()
    } else {
        hash_text(&serde_json::to_string(&dynamic_tools).unwrap_or_default())
    };
    let config_fingerprint = hash_text(&format!(
        "{}\0{}\0{}\0{}\0{}\0{}",
        model,
        service_tier.as_deref().unwrap_or(""),
        model_context_window.map_or(String::new(), |v| v.to_string()),
        base_instructions.as_deref().unwrap_or(""),
        developer_instructions.as_deref().unwrap_or(""),
        tool_sig,
    ));

    let filtered_turns: Vec<TurnItem> = turns
        .iter()
        .filter(|t| !t.text.is_empty() || !t.images.is_empty())
        .cloned()
        .collect();

    let (conversation_prefix_hash, raw_latest_items) = if !previous_response_id.is_empty()
        || !tool_results.is_empty()
        || filtered_turns.len() < 2
    {
        (None, None)
    } else if let Some(last_asst) = filtered_turns.iter().rposition(|t| t.role == "assistant")
        && last_asst + 1 < filtered_turns.len()
        && filtered_turns[last_asst + 1..]
            .iter()
            .all(|t| t.role == "user")
    {
        let prior: Vec<String> = filtered_turns[..=last_asst]
            .iter()
            .map(serialize_turn_for_hash)
            .collect();
        let prefix_hash = hash_text(&format!("{config_fingerprint}\0{}", prior.join("\u{001f}")));
        let trailing = &filtered_turns[last_asst + 1..];
        let texts: Vec<&str> = trailing
            .iter()
            .filter(|t| !t.text.is_empty())
            .map(|t| t.text.as_str())
            .collect();
        let mut latest = Vec::new();
        if !texts.is_empty() {
            latest.push(json!({ "text": { "text": texts.join("\n\n") } }));
        }
        for t in trailing {
            latest.extend(t.images.clone());
        }
        (
            Some(prefix_hash),
            if latest.is_empty() {
                None
            } else {
                Some(latest)
            },
        )
    } else {
        (None, None)
    };

    let effective_ctx = defaults
        .observed_context_window
        .unwrap_or_else(|| model_context_window.map_or(0, |w| (w * 95) / 100));
    let history_max_chars = compute_history_char_budget(
        &model,
        effective_ctx,
        base_instructions.as_deref(),
        developer_instructions.as_deref(),
        &dynamic_tools,
    );

    let mut input_items = format_conversation_to_input(&turns, history_max_chars);
    if let Some(dir) = non_strict_directive.as_deref() {
        input_items = append_directive(input_items, dir);
    }

    let mut chained_input_items = None;
    let mut can_replay_full_history = true;
    if !previous_response_id.is_empty() {
        if let Some(last_asst) = filtered_turns.iter().rposition(|t| t.role == "assistant") {
            let tail = &filtered_turns[last_asst + 1..];
            if !tail.is_empty() {
                let mut raw = format_conversation_to_input(tail, history_max_chars);
                if let Some(dir) = non_strict_directive.as_deref() {
                    raw = append_directive(raw, dir);
                }
                chained_input_items = Some(raw);
            }
        } else {
            can_replay_full_history = false;
        }
    }

    let latest_input_items = raw_latest_items.map(|items| {
        if let Some(dir) = non_strict_directive.as_deref() {
            append_directive(items, dir)
        } else {
            items
        }
    });

    let developer_instructions_hash = developer_instructions
        .as_deref()
        .map(hash_text)
        .unwrap_or_default();

    let base_chars = base_instructions.as_deref().map_or(0, str::len)
        + developer_instructions.as_deref().map_or(0, str::len)
        + if dynamic_tools.is_empty() {
            0
        } else {
            serde_json::to_string(&dynamic_tools).map_or(0, |s| s.len())
        }
        + estimate_items_chars(&input_items);
    let estimated_prompt_tokens = (AEON_CLOUD_BASELINE_TOKENS + base_chars.div_ceil(4)) as u64;
    let estimated_delta_tokens = tool_results
        .iter()
        .map(|r| (serde_json::to_string(&r.content).map_or(0, |s| s.len()) + 32).div_ceil(4) as u64)
        .sum();

    let reasoning_summary = body
        .get("reasoning")
        .and_then(|r| r.get("summary"))
        .and_then(Value::as_str)
        != Some("none");

    Ok(ParsedRequest {
        model,
        effort,
        service_tier,
        model_context_window,
        previous_response_id,
        base_instructions,
        developer_instructions,
        developer_instructions_hash,
        dynamic_tools,
        tool_meta_map,
        tool_results,
        input_items,
        chained_input_items,
        can_replay_full_history,
        conversation_prefix_hash,
        latest_input_items,
        config_fingerprint,
        filtered_turns,
        output_schema,
        reasoning_summary,
        estimated_prompt_tokens,
        estimated_delta_tokens,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_responses_with_tools_and_aliasing() {
        let body = json!({
            "model": "aeon/gpt-6.2-sol",
            "instructions": "Be concise.",
            "reasoning": { "effort": "high" },
            "tools": [
                { "type": "function", "name": "exec_command", "description": "Run shell", "parameters": { "type": "object" } },
                { "type": "custom", "name": "apply_patch", "description": "Patch files" }
            ],
            "input": "List files"
        });
        let defaults = RequestDefaults {
            model: "gpt-6.2-sol".into(),
            model_prefix: "aeon/".into(),
            default_effort: "medium".into(),
            default_service_tier: None,
            host_fast_mode: Some("enabled".into()),
            max_context_window: true,
            observed_context_window: None,
        };
        let parsed = parse_responses_request(&body, &defaults).unwrap();
        assert_eq!(parsed.model, "gpt-6.2-sol");
        assert_eq!(parsed.effort, "high");
        assert_eq!(parsed.service_tier.as_deref(), Some("fast"));
        assert_eq!(parsed.dynamic_tools.len(), 2);
        assert_eq!(
            parsed.dynamic_tools[0]["function"]["name"],
            "local__exec_command"
        );
        assert_eq!(
            parsed.dynamic_tools[1]["function"]["name"],
            "local__apply_patch"
        );
        let resolved = resolve_client_tool_call(
            "call_1",
            "req_1",
            "local__apply_patch",
            "",
            &json!({"input": "*** Begin Patch"}),
            "{\"input\":\"*** Begin Patch\"}",
            &parsed.tool_meta_map,
        );
        assert_eq!(resolved.name, "apply_patch");
        assert_eq!(resolved.kind, "custom");
        assert_eq!(resolved.custom_input, "*** Begin Patch");
    }

    #[test]
    fn extracts_trailing_call_ids_from_responses_and_chat() {
        let resp_body = serde_json::to_vec(&json!({
            "model": "gpt-6.2-sol",
            "input": [
                { "role": "user", "content": "hi" },
                { "type": "function_call_output", "call_id": "call_a", "output": "1" },
                { "type": "function_call_output", "call_id": "call_b", "output": "2" },
                { "role": "user", "content": "note" }
            ]
        }))
        .unwrap();
        assert_eq!(
            extract_trailing_tool_call_ids(&resp_body),
            vec!["call_a".to_owned(), "call_b".to_owned()]
        );

        let chat_body = serde_json::to_vec(&json!({
            "model": "gpt-6.2-sol",
            "messages": [
                { "role": "user", "content": "hi" },
                { "role": "tool", "tool_call_id": "call_x", "content": "ok" }
            ]
        }))
        .unwrap();
        assert_eq!(
            extract_trailing_tool_call_ids(&chat_body),
            vec!["call_x".to_owned()]
        );
    }
}
