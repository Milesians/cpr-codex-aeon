//! Codex Cloud App Server Backend（ASB）`aeon_child` 流式客户端
//!
//! 通过 CPR 受管上游 `HostClient::upstream_http` 发起请求：
//! - 宿主自动注入 `Authorization` 与 `ChatGPT-Account-Id` 并经账号绑定代理出站
//! - 单次调用内支持并发维持 `ThreadService/Attach`（`application/x-ndjson`）与
//!   `Prewarm` / `Resume` / `AddUserMessage` / `RespondServerRequest` / `InterruptTurn`

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use gateway_plugin_sdk::{
    PluginFault,
    call::{
        host::{AccountHttpRequest, HttpRequest, LogLevel},
        upstream_adapter::{UpstreamFailure, UpstreamFailureKind, UpstreamHttpRequest},
    },
    client::{CallCancellation, HostClient, HostHttpBody, HostHttpResponse},
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::host;

use crate::models::{
    ASB_GRPC_FULL_URL, ASB_GRPC_PATH, CODEX_ORIGINATOR, CODEX_PRODUCT_SKU, CODEX_USER_AGENT,
    RPC_ADD_USER_MESSAGE, RPC_ATTACH, RPC_INTERRUPT_TURN, RPC_LIST_MODELS, RPC_PREWARM,
    RPC_RESPOND_SERVER_REQUEST, RPC_RESUME, clamp_effort_for_model, normalize_effort,
    normalize_service_tier,
};
use crate::session::{AeonUsage, PendingCallEntry, PendingTurn, SessionManager, ToolMeta};
use crate::translator::{
    ParsedRequest, ResolvedToolCall, normalize_tool_output_items, resolve_client_tool_call,
};

const MAX_UNARY_BYTES: usize = 8 * 1024 * 1024;
const MAX_NDJSON_LINE_BYTES: usize = 32 * 1024 * 1024;
const TOOL_CALL_SETTLE_MS: u64 = 250;
/// 工具调用挂起后若 250ms 内尚未收到真实 `threadTokenUsageUpdated`，最多额外等待的宽限窗口（收到即刻返回）
const TOOL_USAGE_GRACE_MS: u64 = 150;
/// CPR `failure_error` 硬性约束：`retry_after_ms <= 24h`、`code/error_type <= 256B`、`message <= 64KiB`
const MAX_UPSTREAM_RETRY_AFTER_MS: u64 = 24 * 60 * 60 * 1000;
const MAX_UPSTREAM_ERROR_MESSAGE_BYTES: usize = 8 * 1024;
const MAX_UPSTREAM_ERROR_TAG_BYTES: usize = 256;

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

#[derive(Debug, Clone)]
pub struct AsbError {
    pub message: String,
    pub http_status: Option<u16>,
    pub error_type: Option<String>,
    pub error_code: Option<String>,
    pub codex_error_info: Option<String>,
    pub retry_after_ms: Option<u64>,
    pub context_window_exceeded: bool,
}

impl AsbError {
    #[must_use]
    pub fn to_upstream_failure(&self) -> UpstreamFailure {
        let status = self.http_status.filter(|s| (400..=599).contains(s));
        let kind = if self.context_window_exceeded {
            UpstreamFailureKind::InvalidRequest
        } else {
            match status {
                Some(400 | 413 | 422) => UpstreamFailureKind::InvalidRequest,
                Some(401) => UpstreamFailureKind::Unauthorized,
                Some(403) => UpstreamFailureKind::PermissionDenied,
                Some(429) => {
                    if is_quota_exhausted_signal(
                        self.codex_error_info.as_deref(),
                        self.error_type.as_deref(),
                        self.error_code.as_deref(),
                        &self.message,
                    ) {
                        UpstreamFailureKind::QuotaExhausted
                    } else {
                        UpstreamFailureKind::RateLimited
                    }
                }
                Some(408 | 504) => UpstreamFailureKind::Timeout,
                Some(500..=599) => UpstreamFailureKind::Unavailable,
                _ => UpstreamFailureKind::Protocol,
            }
        };
        let code = if self.context_window_exceeded {
            Some("context_length_exceeded".to_owned())
        } else {
            self.error_code
                .as_deref()
                .or(self.codex_error_info.as_deref())
                .map(|c| truncate_utf8_bytes(c, MAX_UPSTREAM_ERROR_TAG_BYTES))
        };
        UpstreamFailure {
            kind,
            error_type: self
                .error_type
                .as_deref()
                .map(|t| truncate_utf8_bytes(t, MAX_UPSTREAM_ERROR_TAG_BYTES)),
            status: if self.context_window_exceeded {
                Some(status.unwrap_or(400))
            } else {
                status
            },
            retry_after_ms: self
                .retry_after_ms
                .map(|ms| ms.min(MAX_UPSTREAM_RETRY_AFTER_MS)),
            message: truncate_utf8_bytes(&self.message, MAX_UPSTREAM_ERROR_MESSAGE_BYTES),
            code,
        }
    }
}

#[derive(Debug, Clone)]
pub enum AeonEvent {
    ThreadReady {
        thread_id: String,
        applied_service_tier: Option<String>,
        http_version: Option<String>,
    },
    ReasoningDelta(String),
    TextDelta(String),
    AgentMessageCompleted(String),
    ToolCall(ResolvedToolCall),
    Usage(AeonUsage),
    TurnCompleted {
        thread_id: String,
        turn_id: String,
        parked_for_tools: bool,
        effective_model: String,
        service_tier: Option<String>,
        usage: Option<AeonUsage>,
        tool_calls: Vec<ResolvedToolCall>,
        pending_snapshot: Option<Box<PendingSnapshot>>,
    },
    Failed(AsbError),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PendingSnapshot {
    pub thread_id: String,
    pub turn_id: String,
    pub model: String,
    pub applied_service_tier: Option<String>,
    pub calls: Vec<PendingCallEntry>,
    pub answered_request_ids: Vec<String>,
    pub tool_meta_map: HashMap<String, ToolMeta>,
    pub last_usage: Option<AeonUsage>,
}

fn asb_extra_headers(accept: &str) -> Vec<(String, Vec<u8>)> {
    vec![
        ("content-type".to_owned(), b"application/json".to_vec()),
        ("accept".to_owned(), accept.as_bytes().to_vec()),
        (
            "x-openai-product-sku".to_owned(),
            CODEX_PRODUCT_SKU.as_bytes().to_vec(),
        ),
        (
            "originator".to_owned(),
            CODEX_ORIGINATOR.as_bytes().to_vec(),
        ),
        (
            "user-agent".to_owned(),
            CODEX_USER_AGENT.as_bytes().to_vec(),
        ),
    ]
}

fn find_header(headers: &[(String, Vec<u8>)], name: &str) -> Option<String> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| String::from_utf8_lossy(v).into_owned())
}

fn parse_retry_after_ms(headers: &[(String, Vec<u8>)]) -> Option<u64> {
    let raw = find_header(headers, "retry-after")?;
    let secs = raw.trim().parse::<f64>().ok()?;
    if secs.is_finite() && secs >= 0.0 {
        Some((secs * 1000.0) as u64)
    } else {
        None
    }
}

fn is_quota_exhausted_signal(
    codex_info: Option<&str>,
    error_type: Option<&str>,
    error_code: Option<&str>,
    message: &str,
) -> bool {
    const NEEDLES: [&str; 5] = [
        "usage_limit",
        "quota",
        "insufficient_quota",
        "billing_hard_limit",
        "usage limit",
    ];
    for candidate in [codex_info, error_type, error_code, Some(message)]
        .into_iter()
        .flatten()
    {
        let lower = candidate.to_ascii_lowercase();
        if NEEDLES.iter().any(|n| lower.contains(n)) {
            return true;
        }
    }
    false
}

fn extract_retry_after_ms_from_json(val: &Value) -> Option<u64> {
    let inner = val.get("error").filter(|v| v.is_object()).unwrap_or(val);
    for obj in [inner, val] {
        if let Some(ms) = obj
            .get("retry_after_ms")
            .or_else(|| obj.get("retryAfterMs"))
            .and_then(json_as_u64)
            && ms > 0
        {
            return Some(ms);
        }
        if let Some(secs) = obj
            .get("resets_in_seconds")
            .or_else(|| obj.get("resetsInSeconds"))
            .or_else(|| obj.get("retry_after"))
            .or_else(|| obj.get("retryAfter"))
            .and_then(json_as_u64)
            && secs > 0
        {
            return Some(secs.saturating_mul(1000));
        }
    }
    None
}

fn json_as_u64(v: &Value) -> Option<u64> {
    if let Some(n) = v.as_u64() {
        return Some(n);
    }
    if let Some(n) = v.as_i64() {
        return u64::try_from(n).ok();
    }
    if let Some(s) = v.as_str() {
        let trimmed = s.trim();
        if let Ok(n) = trimmed.parse::<u64>() {
            return Some(n);
        }
        if let Ok(f) = trimmed.parse::<f64>()
            && f.is_finite()
            && f >= 0.0
        {
            return Some(f as u64);
        }
    }
    if let Some(f) = v.as_f64()
        && f.is_finite()
        && f >= 0.0
    {
        return Some(f as u64);
    }
    None
}

fn json_as_i64(v: &Value) -> Option<i64> {
    if let Some(n) = v.as_i64() {
        return Some(n);
    }
    if let Some(n) = v.as_u64() {
        return i64::try_from(n).ok();
    }
    if let Some(s) = v.as_str() {
        return s.trim().parse::<i64>().ok();
    }
    None
}

fn map_grpc_code_to_http(val: &Value) -> Option<u16> {
    if let Some(n) = json_as_i64(val) {
        return Some(match n {
            3 => 400,
            5 => 404,
            7 => 403,
            8 => 429,
            14 => 503,
            16 => 401,
            _ => 502,
        });
    }
    if let Some(s) = val.as_str() {
        return Some(match s.to_ascii_uppercase().as_str() {
            "INVALID_ARGUMENT" => 400,
            "NOT_FOUND" => 404,
            "PERMISSION_DENIED" => 403,
            "RESOURCE_EXHAUSTED" => 429,
            "UNAVAILABLE" => 503,
            "UNAUTHENTICATED" => 401,
            _ => 502,
        });
    }
    None
}

fn extract_codex_error_info(val: &Value) -> Option<String> {
    let obj = val.as_object()?;
    let info = obj
        .get("codexErrorInfo")
        .or_else(|| obj.get("codex_error_info"))
        .or_else(|| obj.get("errorInfo"))?;
    if let Some(s) = info.as_str()
        && !s.trim().is_empty()
    {
        return Some(s.trim().to_owned());
    }
    if let Some(m) = info.as_object() {
        if let Some(s) = m.get("string").and_then(Value::as_str)
            && !s.trim().is_empty()
        {
            return Some(s.trim().to_owned());
        }
        return m.keys().next().cloned();
    }
    None
}

fn is_context_window_exceeded(msg: &str, codex_info: Option<&str>, status: Option<u16>) -> bool {
    if status == Some(413) {
        return true;
    }
    if let Some(info) = codex_info {
        let norm = info
            .to_ascii_lowercase()
            .trim_start_matches("codex_error_info_string_")
            .to_owned();
        if matches!(
            norm.as_str(),
            "contextwindowexceeded"
                | "context_window_exceeded"
                | "context_length_exceeded"
                | "model_context_window_exceeded"
                | "modelcontextwindowexceeded"
                | "input_too_long"
                | "prompt_too_long"
                | "payload_too_large"
                | "request_too_large"
                | "websocket_message_too_large"
        ) {
            return true;
        }
    }
    let lower = msg.to_ascii_lowercase();
    [
        "ran out of room in the model's context window",
        "context_length_exceeded",
        "context_window_exceeded",
        "model_context_window_exceeded",
        "context window exceeded",
        "maximum context length",
        "exceeds the context window",
        "prompt is too long",
        "input is too long",
        "input_too_long",
        "prompt_too_long",
        "too many tokens",
        "payload_too_large",
        "request_too_large",
        "received message larger than max",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

struct EmbeddedError {
    http_status: Option<u16>,
    error_type: Option<String>,
    error_code: Option<String>,
    message: Option<String>,
    retry_after_ms: Option<u64>,
}

fn parse_embedded_error(raw: &str) -> Option<EmbeddedError> {
    let trimmed = raw.trim();
    let start = trimmed.find('{')?;
    let end = trimmed.rfind('}')?;
    if end <= start {
        return None;
    }
    let obj: Value = serde_json::from_str(&trimmed[start..=end]).ok()?;
    let inner = obj.get("error").filter(|v| v.is_object()).unwrap_or(&obj);
    let raw_status = obj
        .get("status")
        .or_else(|| inner.get("status"))
        .and_then(json_as_u64)
        .and_then(|s| u16::try_from(s).ok())
        .filter(|s| (400..600).contains(s));
    let error_type = inner
        .get("type")
        .or_else(|| obj.get("type"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && *s != "error")
        .map(str::to_owned);
    let error_code = inner
        .get("code")
        .or_else(|| obj.get("code"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let message = inner
        .get("message")
        .or_else(|| obj.get("message"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let retry_after_ms = extract_retry_after_ms_from_json(&obj);
    let inferred = raw_status.or_else(|| {
        match (
            error_type.as_deref().unwrap_or(""),
            error_code.as_deref().unwrap_or(""),
        ) {
            ("invalid_request_error", _)
            | (_, "invalid_json_schema" | "invalid_value" | "context_length_exceeded") => Some(400),
            ("authentication_error", _) | (_, "invalid_api_key" | "token_revoked") => Some(401),
            ("permission_error", _) | (_, "permission_denied") => Some(403),
            ("rate_limit_error" | "usage_limit_reached", _)
            | (_, "rate_limit_exceeded" | "usage_limit_reached" | "insufficient_quota") => {
                Some(429)
            }
            ("overloaded_error", _) | (_, "server_overloaded") => Some(503),
            _ => None,
        }
    });
    if inferred.is_some()
        || error_type.is_some()
        || error_code.is_some()
        || retry_after_ms.is_some()
    {
        Some(EmbeddedError {
            http_status: inferred,
            error_type,
            error_code,
            message,
            retry_after_ms,
        })
    } else {
        None
    }
}

fn build_asb_error(
    raw_msg: String,
    http_status: Option<u16>,
    codex_info: Option<String>,
    retry_after_ms: Option<u64>,
) -> AsbError {
    let embedded = parse_embedded_error(&raw_msg);
    let status = http_status.or_else(|| embedded.as_ref().and_then(|e| e.http_status));
    let message = embedded
        .as_ref()
        .and_then(|e| e.message.clone())
        .unwrap_or(raw_msg);
    let effective_retry =
        retry_after_ms.or_else(|| embedded.as_ref().and_then(|e| e.retry_after_ms));
    let ctx_exceeded = is_context_window_exceeded(&message, codex_info.as_deref(), status);
    AsbError {
        message,
        http_status: status,
        error_type: embedded.as_ref().and_then(|e| e.error_type.clone()),
        error_code: embedded.as_ref().and_then(|e| e.error_code.clone()),
        codex_error_info: codex_info,
        retry_after_ms: effective_retry,
        context_window_exceeded: ctx_exceeded,
    }
}

fn fault_to_asb_error(fault: PluginFault) -> AsbError {
    AsbError {
        message: fault.message,
        http_status: fault.http_status.or(Some(502)),
        error_type: None,
        error_code: None,
        codex_error_info: None,
        retry_after_ms: None,
        context_window_exceeded: false,
    }
}

fn extract_server_request_id(id_val: Option<&Value>) -> String {
    let Some(v) = id_val else {
        return String::new();
    };
    if let Some(s) = v.as_str() {
        return s.to_owned();
    }
    if let Some(n) = json_as_i64(v) {
        return n.to_string();
    }
    if let Some(obj) = v.as_object() {
        if let Some(n) = obj.get("integer").and_then(json_as_i64) {
            return n.to_string();
        }
        if let Some(s) = obj.get("string").and_then(Value::as_str) {
            return s.to_owned();
        }
    }
    String::new()
}

fn sanitize_call_id(raw: &str) -> String {
    let clean: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    if clean.is_empty() {
        format!("call_{}", random_hex(8))
    } else {
        clean
    }
}

pub fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    let _ = getrandom::fill(&mut buf);
    hex::encode(buf)
}

fn random_uuid_v4() -> String {
    let mut b = [0u8; 16];
    let _ = getrandom::fill(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{}-{}-{}-{}-{}",
        hex::encode(&b[0..4]),
        hex::encode(&b[4..6]),
        hex::encode(&b[6..8]),
        hex::encode(&b[8..10]),
        hex::encode(&b[10..16]),
    )
}

async fn call_asb_unary(
    host: &HostClient,
    method: &str,
    request: Value,
) -> Result<(Value, String), AsbError> {
    let body = serde_json::to_vec(&json!({
        "method": method,
        "request": request,
    }))
    .map_err(|e| AsbError {
        message: format!("serialize ASB request failed: {e}"),
        http_status: Some(500),
        error_type: None,
        error_code: None,
        codex_error_info: None,
        retry_after_ms: None,
        context_window_exceeded: false,
    })?;

    let resp: HostHttpResponse = host
        .upstream_http(
            UpstreamHttpRequest {
                method: "POST".to_owned(),
                path: ASB_GRPC_PATH.to_owned(),
                headers: asb_extra_headers("application/json"),
                query: Vec::new(),
            },
            body,
        )
        .await
        .map_err(fault_to_asb_error)?;

    let status = resp.status;
    let http_version = resp.http_version.clone();
    let retry_after_ms = parse_retry_after_ms(&resp.headers);
    let bytes = resp
        .body
        .collect(MAX_UNARY_BYTES)
        .await
        .map_err(fault_to_asb_error)?;

    let parsed: Option<Value> = serde_json::from_slice(&bytes).ok();
    if !(200..300).contains(&status) {
        let msg = parsed
            .as_ref()
            .and_then(|v| {
                v.get("message")
                    .or_else(|| v.get("detail"))
                    .or_else(|| v.get("error").and_then(|e| e.get("message")))
                    .and_then(Value::as_str)
            })
            .map(str::to_owned)
            .unwrap_or_else(|| {
                let raw = String::from_utf8_lossy(&bytes);
                let slice: String = raw.chars().take(300).collect();
                if slice.is_empty() {
                    format!("ASB {method} failed (HTTP {status})")
                } else {
                    slice
                }
            });
        let codex_info = parsed
            .as_ref()
            .and_then(|v| extract_codex_error_info(v.get("error").unwrap_or(v)));
        let effective_retry =
            retry_after_ms.or_else(|| parsed.as_ref().and_then(extract_retry_after_ms_from_json));
        let mut asb_err = build_asb_error(msg, Some(status), codex_info, effective_retry);
        if asb_err.error_type.is_none() {
            asb_err.error_type = parsed.as_ref().and_then(|v| {
                v.get("error")
                    .and_then(|e| e.get("type"))
                    .or_else(|| v.get("type"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty() && *s != "error")
                    .map(str::to_owned)
            });
        }
        if asb_err.error_code.is_none() {
            asb_err.error_code = parsed.as_ref().and_then(|v| {
                v.get("error")
                    .and_then(|e| e.get("code"))
                    .or_else(|| v.get("code"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });
        }
        return Err(asb_err);
    }

    let val = parsed.unwrap_or_else(|| json!({}));
    if let Some(err_obj) = val.get("error").filter(|v| !v.is_null()) {
        let msg = err_obj
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("ASB RPC error")
            .to_owned();
        let grpc_http = err_obj.get("code").and_then(map_grpc_code_to_http);
        let codex_info = extract_codex_error_info(err_obj);
        let effective_retry = retry_after_ms.or_else(|| extract_retry_after_ms_from_json(err_obj));
        return Err(build_asb_error(msg, grpc_http, codex_info, effective_retry));
    }

    Ok((val.get("result").cloned().unwrap_or(val), http_version))
}

async fn open_attach(
    host: &HostClient,
    thread_id: &str,
) -> Result<(HostHttpBody, String), AsbError> {
    let body = serde_json::to_vec(&json!({
        "method": RPC_ATTACH,
        "request": { "threadId": thread_id },
    }))
    .map_err(|e| AsbError {
        message: format!("serialize Attach failed: {e}"),
        http_status: Some(500),
        error_type: None,
        error_code: None,
        codex_error_info: None,
        retry_after_ms: None,
        context_window_exceeded: false,
    })?;

    let mut resp = host
        .upstream_http(
            UpstreamHttpRequest {
                method: "POST".to_owned(),
                path: ASB_GRPC_PATH.to_owned(),
                headers: asb_extra_headers("application/x-ndjson"),
                query: Vec::new(),
            },
            body,
        )
        .await
        .map_err(fault_to_asb_error)?;

    let status = resp.status;
    let http_version = resp.http_version.clone();
    let retry_after_ms = parse_retry_after_ms(&resp.headers);
    if !(200..300).contains(&status) {
        let bytes = resp.body.collect(256 * 1024).await.unwrap_or_default();
        let parsed: Option<Value> = serde_json::from_slice(&bytes).ok();
        let msg = parsed
            .as_ref()
            .and_then(|v| {
                v.get("message")
                    .or_else(|| v.get("detail"))
                    .or_else(|| v.get("error").and_then(|e| e.get("message")))
                    .and_then(Value::as_str)
            })
            .map(str::to_owned)
            .unwrap_or_else(|| format!("ASB ThreadService/Attach failed (HTTP {status})"));
        let codex_info = parsed
            .as_ref()
            .and_then(|v| extract_codex_error_info(v.get("error").unwrap_or(v)));
        let effective_retry =
            retry_after_ms.or_else(|| parsed.as_ref().and_then(extract_retry_after_ms_from_json));
        let mut asb_err = build_asb_error(msg, Some(status), codex_info, effective_retry);
        if asb_err.error_type.is_none() {
            asb_err.error_type = parsed.as_ref().and_then(|v| {
                v.get("error")
                    .and_then(|e| e.get("type"))
                    .or_else(|| v.get("type"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty() && *s != "error")
                    .map(str::to_owned)
            });
        }
        return Err(asb_err);
    }

    let ct = find_header(&resp.headers, "content-type")
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if ct != "application/x-ndjson" {
        let _ = resp.body.close().await;
        return Err(AsbError {
            message: format!("ASB ThreadService/Attach expected application/x-ndjson, got {ct}"),
            http_status: Some(502),
            error_type: None,
            error_code: None,
            codex_error_info: None,
            retry_after_ms: None,
            context_window_exceeded: false,
        });
    }

    Ok((resp.body, http_version))
}

struct PrewarmResult {
    thread_id: String,
    applied_service_tier: Option<String>,
    relaxed_sandbox: bool,
}

async fn prewarm_aeon_child(
    host: &HostClient,
    parsed: &ParsedRequest,
    relaxed_sandbox: bool,
) -> Result<PrewarmResult, AsbError> {
    let mut req = json!({
        "ephemeral": true,
        "threadSource": "aeon_child",
        "model": parsed.model,
        "deferredEnvironment": true,
        "enableTokenUsageProjection": true,
    });
    if let Some(tier) = parsed.service_tier.as_deref() {
        req["serviceTier"] = json!({ "string": tier });
    }
    if !relaxed_sandbox {
        req["sandbox"] = json!("SANDBOX_MODE_DANGER_FULL_ACCESS");
        req["approvalPolicy"] = json!({ "string": "ASK_FOR_APPROVAL_STRING_NEVER" });
    }
    let mut cfg = json!({
        "features": { "flags": { "apps": false } }
    });
    if let Some(win) = parsed.model_context_window {
        cfg["model_context_window"] = json!(win);
    }
    req["config"] = cfg;
    if !parsed.dynamic_tools.is_empty() {
        req["dynamicTools"] = json!({ "values": parsed.dynamic_tools });
    }
    if let Some(dev) = parsed.developer_instructions.as_deref() {
        req["developerInstructions"] = Value::String(dev.to_owned());
    }
    if let Some(base) = parsed.base_instructions.as_deref() {
        req["baseInstructions"] = Value::String(base.to_owned());
    }

    let (res, _http_version) = call_asb_unary(host, RPC_PREWARM, req).await?;
    let thread_id = res
        .get("thread")
        .and_then(|t| t.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    if thread_id.is_empty() {
        return Err(AsbError {
            message: "ASB ThreadService/Prewarm returned no thread.id".to_owned(),
            http_status: Some(502),
            error_type: None,
            error_code: None,
            codex_error_info: None,
            retry_after_ms: None,
            context_window_exceeded: false,
        });
    }
    let mut applied = parsed.service_tier.clone();
    if let Some(st) = res.get("serviceTier").and_then(Value::as_object) {
        if let Some(s) = st.get("string").and_then(Value::as_str) {
            applied = normalize_service_tier(Some(s)).map(str::to_owned);
        } else if st.contains_key("null") {
            applied = None;
        }
    }
    Ok(PrewarmResult {
        thread_id,
        applied_service_tier: applied,
        relaxed_sandbox,
    })
}

async fn prewarm_with_403_fallback(
    host: &HostClient,
    session: &SessionManager,
    account_id: &str,
    parsed: &ParsedRequest,
) -> Result<PrewarmResult, AsbError> {
    if session.is_relaxed_account(account_id) {
        return prewarm_aeon_child(host, parsed, true).await;
    }
    match prewarm_aeon_child(host, parsed, false).await {
        Ok(res) => Ok(res),
        Err(err) if err.http_status == Some(403) => {
            let res = prewarm_aeon_child(host, parsed, true).await?;
            session.mark_relaxed_account(account_id);
            Ok(res)
        }
        Err(err) => Err(err),
    }
}

struct NdjsonStream {
    body: HostHttpBody,
    buf: Vec<u8>,
    eof: bool,
}

impl NdjsonStream {
    fn new(body: HostHttpBody) -> Self {
        Self {
            body,
            buf: Vec::new(),
            eof: false,
        }
    }

    async fn next_envelope(&mut self) -> Result<Option<Value>, AsbError> {
        loop {
            if let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.buf.drain(..=pos).collect();
                let trimmed = std::str::from_utf8(&line)
                    .map_err(|e| AsbError {
                        message: format!("invalid UTF-8 in NDJSON line: {e}"),
                        http_status: Some(502),
                        error_type: None,
                        error_code: None,
                        codex_error_info: None,
                        retry_after_ms: None,
                        context_window_exceeded: false,
                    })?
                    .trim();
                if trimmed.is_empty() {
                    continue;
                }
                let val: Value = serde_json::from_str(trimmed).map_err(|e| AsbError {
                    message: format!("invalid JSON in NDJSON line: {e}"),
                    http_status: Some(502),
                    error_type: None,
                    error_code: None,
                    codex_error_info: None,
                    retry_after_ms: None,
                    context_window_exceeded: false,
                })?;
                return Ok(Some(val));
            }
            if self.eof {
                let tail = std::str::from_utf8(&self.buf)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                self.buf.clear();
                if tail.is_empty() {
                    return Ok(None);
                }
                let val: Value = serde_json::from_str(&tail).map_err(|e| AsbError {
                    message: format!("invalid JSON tail in NDJSON: {e}"),
                    http_status: Some(502),
                    error_type: None,
                    error_code: None,
                    codex_error_info: None,
                    retry_after_ms: None,
                    context_window_exceeded: false,
                })?;
                return Ok(Some(val));
            }
            match self.body.read().await.map_err(fault_to_asb_error)? {
                Some(chunk) => {
                    if self.buf.len() + chunk.len() > MAX_NDJSON_LINE_BYTES {
                        let _ = self.body.close().await;
                        return Err(AsbError {
                            message: "ASB NDJSON line exceeded 32 MiB limit".to_owned(),
                            http_status: Some(502),
                            error_type: None,
                            error_code: None,
                            codex_error_info: None,
                            retry_after_ms: None,
                            context_window_exceeded: false,
                        });
                    }
                    self.buf.extend_from_slice(&chunk);
                }
                None => {
                    self.eof = true;
                }
            }
        }
    }

    async fn close(mut self) {
        let _ = self.body.close().await;
    }
}

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl AbortOnDrop {
    fn abort(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }

    async fn abort_and_wait(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
            let _ = tokio::time::timeout(Duration::from_millis(200), h).await;
        }
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.abort();
    }
}

fn align_down_cache_block(tokens: u64) -> u64 {
    if tokens < 1024 {
        0
    } else {
        (tokens / 128) * 128
    }
}

fn has_real_usage(usage: &Option<AeonUsage>) -> bool {
    usage
        .as_ref()
        .is_some_and(|u| !u.estimated && (u.input_tokens > 0 || u.output_tokens > 0))
}

fn synthesize_estimated_usage(
    parsed: &ParsedRequest,
    prior_usage: Option<&AeonUsage>,
    emitted_output_chars: usize,
) -> Option<AeonUsage> {
    let est_out = (emitted_output_chars.div_ceil(4) as u64).max(1);
    let prior_in = prior_usage.map_or(0, |u| u.input_tokens);
    let prior_out = prior_usage.map_or(0, |u| u.output_tokens);
    let est_in = if prior_in > 0 {
        (prior_in + prior_out + parsed.estimated_delta_tokens).max(parsed.estimated_prompt_tokens)
    } else {
        parsed.estimated_prompt_tokens
    };
    if est_in == 0 && est_out == 0 {
        return None;
    }
    // 续接已有云端线程时，上一轮已处理的前缀（prior_in）已进入 Prompt Cache，
    // 按 OpenAI 128-token 缓存块向下对齐估算，避免把热线程工具轮误记成 0% 缓存命中导致全额计费
    let est_cached = if prior_in >= 1024 {
        align_down_cache_block(prior_in.min(est_in))
    } else {
        0
    };
    Some(AeonUsage {
        input_tokens: est_in,
        cached_input_tokens: est_cached,
        cache_write_input_tokens: 0,
        output_tokens: est_out,
        reasoning_output_tokens: 0,
        total_tokens: est_in + est_out,
        estimated: true,
    })
}

async fn ensure_usage_or_estimate(
    latest_usage: &mut Option<AeonUsage>,
    parsed: &ParsedRequest,
    prior_usage: Option<&AeonUsage>,
    emitted_output_chars: usize,
    tx: &mpsc::Sender<AeonEvent>,
) {
    if latest_usage
        .as_ref()
        .is_none_or(|u| u.input_tokens == 0 && u.output_tokens == 0)
        && let Some(est) = synthesize_estimated_usage(parsed, prior_usage, emitted_output_chars)
    {
        *latest_usage = Some(est.clone());
        let _ = tx.send(AeonEvent::Usage(est)).await;
    }
}

async fn interrupt_turn_best_effort(host: &HostClient, thread_id: &str, turn_id: &str) {
    if thread_id.is_empty() || turn_id.is_empty() {
        return;
    }
    let _ = tokio::time::timeout(
        Duration::from_secs(3),
        call_asb_unary(
            host,
            RPC_INTERRUPT_TURN,
            json!({ "threadId": thread_id, "turnId": turn_id }),
        ),
    )
    .await;
}

struct PumpOutcome {
    completed: bool,
    parked_for_tools: bool,
    context_overflow_recoverable: bool,
}

#[allow(clippy::too_many_arguments)]
async fn pump_attach_stream(
    host: &HostClient,
    session: &Arc<SessionManager>,
    account_id: &str,
    parsed: &ParsedRequest,
    attach_body: HostHttpBody,
    thread_id: &str,
    turn_id: &mut String,
    applied_service_tier: Option<String>,
    answered_request_ids: &mut HashSet<String>,
    active_tool_meta: &HashMap<String, ToolMeta>,
    prior_usage: Option<&AeonUsage>,
    is_resumed_tool_turn: bool,
    allow_overflow_fallback: bool,
    standby_prewarm: bool,
    cancellation: &CallCancellation,
    tx: &mpsc::Sender<AeonEvent>,
) -> Result<PumpOutcome, AsbError> {
    let mut stream = NdjsonStream::new(attach_body);
    let mut latest_usage: Option<AeonUsage> = None;
    let mut rerouted_model: Option<String> = None;
    let completed = false;
    let mut parked_for_tools = false;
    let mut client_cancelled = false;
    let mut emitted_final_output = false;
    let mut emitted_reasoning = false;
    let mut saw_step_progress = false;
    let mut emitted_output_chars: usize = 0;
    let mut collected_tool_calls: Vec<ResolvedToolCall> = Vec::new();
    let mut seen_new_req_ids: HashSet<String> = HashSet::new();
    let mut tool_settle_deadline: Option<Instant> = None;
    let mut usage_grace_deadline: Option<Instant> = None;
    let mut reattached_once = false;
    let mut standby_spawned = false;
    let mut standby_guard = AbortOnDrop(None);

    loop {
        if standby_prewarm
            && !standby_spawned
            && (emitted_final_output || emitted_reasoning)
            && !parsed.config_fingerprint.is_empty()
            && !session.has_standby_thread(account_id, &parsed.config_fingerprint)
        {
            standby_spawned = true;
            let bg_host = host.clone();
            let bg_session = Arc::clone(session);
            let bg_account = account_id.to_owned();
            let bg_parsed = parsed.clone();
            standby_guard = AbortOnDrop(Some(tokio::spawn(async move {
                if let Ok(Ok(pre)) = tokio::time::timeout(
                    Duration::from_secs(15),
                    prewarm_with_403_fallback(&bg_host, &bg_session, &bg_account, &bg_parsed),
                )
                .await
                {
                    bg_session.put_standby_thread(
                        &bg_account,
                        &bg_parsed.config_fingerprint,
                        pre.thread_id,
                        pre.applied_service_tier,
                    );
                }
            })));
        }

        let active_deadline = if parked_for_tools {
            if has_real_usage(&latest_usage) {
                tool_settle_deadline
            } else {
                usage_grace_deadline.or(tool_settle_deadline)
            }
        } else {
            None
        };

        let next_env = if let Some(deadline) = active_deadline {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    client_cancelled = true;
                    break;
                }
                () = tx.closed() => {
                    client_cancelled = true;
                    break;
                }
                res = tokio::time::timeout(deadline - now, stream.next_envelope()) => {
                    match res {
                        Ok(inner) => inner?,
                        Err(_) => break,
                    }
                }
            }
        } else {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    client_cancelled = true;
                    break;
                }
                () = tx.closed() => {
                    client_cancelled = true;
                    break;
                }
                res = stream.next_envelope() => res?,
            }
        };

        let Some(env) = next_env else {
            // 流在无任何输出前意外关闭，重连一次 Attach
            if !completed
                && !parked_for_tools
                && !emitted_final_output
                && !emitted_reasoning
                && !reattached_once
            {
                reattached_once = true;
                let (new_body, _) = open_attach(host, thread_id).await?;
                stream = NdjsonStream::new(new_body);
                continue;
            }
            break;
        };

        if let Some(err_obj) = env.get("error").filter(|v| !v.is_null()) {
            let msg = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("ASB stream error")
                .to_owned();
            let status = err_obj.get("code").and_then(map_grpc_code_to_http);
            let info = extract_codex_error_info(err_obj);
            let asb_err = build_asb_error(msg, status, info, None);
            stream.close().await;
            return Err(asb_err);
        }

        // 处理动态工具调用 serverRequest
        if let Some(sr) = env
            .get("result")
            .and_then(|r| r.get("serverRequest"))
            .and_then(Value::as_object)
        {
            if let Some(tc) = sr.get("itemToolCall").and_then(Value::as_object) {
                let req_id = extract_server_request_id(tc.get("id"));
                if !req_id.is_empty()
                    && (answered_request_ids.contains(&req_id)
                        || seen_new_req_ids.contains(&req_id))
                {
                    continue;
                }
                let p = tc.get("params").and_then(Value::as_object);
                let p_turn = p
                    .and_then(|m| m.get("turnId"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !turn_id.is_empty() && !p_turn.is_empty() && p_turn != turn_id {
                    continue;
                }
                if !req_id.is_empty() {
                    seen_new_req_ids.insert(req_id.clone());
                }
                if turn_id.is_empty() && !p_turn.is_empty() {
                    *turn_id = p_turn.to_owned();
                }
                let raw_call_id = p
                    .and_then(|m| m.get("callId"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&req_id);
                let call_id = sanitize_call_id(raw_call_id);
                let wire_name = p
                    .and_then(|m| m.get("tool"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let wire_ns = p
                    .and_then(|m| m.get("namespace"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let raw_args = p.and_then(|m| m.get("arguments"));
                let (args_obj, args_json) = match raw_args {
                    Some(Value::String(s)) => {
                        let obj = serde_json::from_str::<Value>(s)
                            .ok()
                            .filter(|v| v.is_object())
                            .unwrap_or_else(|| json!({}));
                        (obj, s.clone())
                    }
                    Some(v @ Value::Object(_)) => (
                        v.clone(),
                        serde_json::to_string(v).unwrap_or_else(|_| "{}".to_owned()),
                    ),
                    _ => (json!({}), "{}".to_owned()),
                };

                let resolved = resolve_client_tool_call(
                    &call_id,
                    &req_id,
                    wire_name,
                    wire_ns,
                    &args_obj,
                    &args_json,
                    active_tool_meta,
                );
                emitted_final_output = true;
                saw_step_progress = true;
                emitted_output_chars += resolved.name.len() + resolved.arguments_json.len() + 16;
                collected_tool_calls.push(resolved.clone());
                let _ = tx.send(AeonEvent::ToolCall(resolved)).await;
                parked_for_tools = true;
                let now = Instant::now();
                tool_settle_deadline = Some(now + Duration::from_millis(TOOL_CALL_SETTLE_MS));
                usage_grace_deadline =
                    Some(now + Duration::from_millis(TOOL_CALL_SETTLE_MS + TOOL_USAGE_GRACE_MS));
                continue;
            }

            // 拒绝非 dynamicTool 的云端沙箱审批请求，避免云端 turn 永久挂起
            if let Some((_, first_val)) = sr.iter().next() {
                let other_req_id = extract_server_request_id(first_val.get("id"));
                if !other_req_id.is_empty() && answered_request_ids.insert(other_req_id.clone()) {
                    let _ = call_asb_unary(
                        host,
                        RPC_RESPOND_SERVER_REQUEST,
                        json!({
                            "threadId": thread_id,
                            "requestId": other_req_id,
                            "error": {
                                "code": -32000,
                                "message": "Use the provided client dynamic tools instead of built-in cloud sandbox tools."
                            }
                        }),
                    )
                    .await;
                }
            }
            continue;
        }

        let Some(notif) = env
            .get("result")
            .and_then(|r| r.get("notification"))
            .and_then(Value::as_object)
        else {
            continue;
        };

        if let Some(ep) = notif
            .get("error")
            .and_then(|e| e.get("params"))
            .and_then(Value::as_object)
        {
            let p_turn = ep.get("turnId").and_then(Value::as_str).unwrap_or("");
            if !turn_id.is_empty() && !p_turn.is_empty() && p_turn != turn_id {
                continue;
            }
            let raw_msg = ep
                .get("error")
                .and_then(|e| e.get("message"))
                .or_else(|| ep.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("Cloud turn error")
                .to_owned();
            let info = ep
                .get("error")
                .and_then(extract_codex_error_info)
                .or_else(|| extract_codex_error_info(&Value::Object(ep.clone())));
            let asb_err = build_asb_error(raw_msg, None, info, None);
            let will_retry = ep
                .get("willRetry")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !will_retry {
                stream.close().await;
                if allow_overflow_fallback
                    && asb_err.context_window_exceeded
                    && !emitted_final_output
                    && !emitted_reasoning
                {
                    return Ok(PumpOutcome {
                        completed: false,
                        parked_for_tools: false,
                        context_overflow_recoverable: true,
                    });
                }
                return Err(asb_err);
            }
            continue;
        }

        if let Some(p) = notif
            .get("turnStarted")
            .and_then(|v| v.get("params"))
            .and_then(Value::as_object)
        {
            if let Some(tid) = p
                .get("turn")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                && turn_id.is_empty()
            {
                *turn_id = tid.to_owned();
            }
            continue;
        }

        if let Some(p) = notif
            .get("modelRerouted")
            .and_then(|v| v.get("params"))
            .and_then(Value::as_object)
        {
            let p_turn = p.get("turnId").and_then(Value::as_str).unwrap_or("");
            if !turn_id.is_empty() && !p_turn.is_empty() && p_turn != turn_id {
                continue;
            }
            if let Some(to) = p.get("toModel").and_then(Value::as_str)
                && !to.is_empty()
            {
                rerouted_model = Some(to.to_owned());
            }
            continue;
        }

        if let Some(p) = notif
            .get("itemReasoningSummaryTextDelta")
            .or_else(|| notif.get("itemReasoningTextDelta"))
            .and_then(|v| v.get("params"))
            .and_then(Value::as_object)
        {
            let p_turn = p.get("turnId").and_then(Value::as_str).unwrap_or("");
            if !turn_id.is_empty() && !p_turn.is_empty() && p_turn != turn_id {
                continue;
            }
            if let Some(delta) = p.get("delta").and_then(Value::as_str)
                && !delta.is_empty()
            {
                emitted_reasoning = true;
                saw_step_progress = true;
                emitted_output_chars += delta.len();
                let _ = tx.send(AeonEvent::ReasoningDelta(delta.to_owned())).await;
            }
            continue;
        }

        if let Some(p) = notif
            .get("itemAgentMessageDelta")
            .and_then(|v| v.get("params"))
            .and_then(Value::as_object)
        {
            let p_turn = p.get("turnId").and_then(Value::as_str).unwrap_or("");
            if !turn_id.is_empty() && !p_turn.is_empty() && p_turn != turn_id {
                continue;
            }
            if let Some(delta) = p.get("delta").and_then(Value::as_str)
                && !delta.is_empty()
            {
                emitted_final_output = true;
                saw_step_progress = true;
                emitted_output_chars += delta.len();
                let _ = tx.send(AeonEvent::TextDelta(delta.to_owned())).await;
            }
            continue;
        }

        if let Some(p) = notif
            .get("itemCompleted")
            .and_then(|v| v.get("params"))
            .and_then(Value::as_object)
        {
            let p_turn = p.get("turnId").and_then(Value::as_str).unwrap_or("");
            if !turn_id.is_empty() && !p_turn.is_empty() && p_turn != turn_id {
                continue;
            }
            if let Some(text) = p
                .get("item")
                .and_then(|i| i.get("agentMessage"))
                .and_then(|m| m.get("text"))
                .and_then(Value::as_str)
                && !text.is_empty()
            {
                emitted_final_output = true;
                saw_step_progress = true;
                if emitted_output_chars == 0 {
                    emitted_output_chars += text.len();
                }
                let _ = tx
                    .send(AeonEvent::AgentMessageCompleted(text.to_owned()))
                    .await;
            }
            continue;
        }

        if let Some(p) = notif
            .get("threadTokenUsageUpdated")
            .and_then(|v| v.get("params"))
            .and_then(Value::as_object)
        {
            let p_turn = p.get("turnId").and_then(Value::as_str).unwrap_or("");
            if !turn_id.is_empty() && !p_turn.is_empty() && p_turn != turn_id {
                continue;
            }
            if let Some(mcw) = p
                .get("tokenUsage")
                .and_then(|t| t.get("modelContextWindow"))
                .and_then(json_as_u64)
                && mcw > 0
            {
                session
                    .record_context_window(rerouted_model.as_deref().unwrap_or(&parsed.model), mcw);
            }
            let usage_bucket = p
                .get("tokenUsage")
                .and_then(|t| t.get("last"))
                .and_then(Value::as_object)
                .or_else(|| {
                    if prior_usage.is_none() {
                        p.get("tokenUsage")
                            .and_then(|t| t.get("total"))
                            .and_then(Value::as_object)
                    } else {
                        None
                    }
                });
            if let Some(last) = usage_bucket {
                // Proto3 JSON 将 int64 编码为字符串（如 "1234"），同时兼容数字与字符串格式
                let input_tokens = last.get("inputTokens").and_then(json_as_u64).unwrap_or(0);
                let output_tokens = last.get("outputTokens").and_then(json_as_u64).unwrap_or(0);
                let raw_cached = last
                    .get("cachedInputTokens")
                    .and_then(json_as_u64)
                    .unwrap_or(0);
                let raw_cache_write = last
                    .get("cacheWriteInputTokens")
                    .and_then(json_as_u64)
                    .unwrap_or(0);
                let cached = raw_cached.min(input_tokens);
                let cache_write = raw_cache_write.min(input_tokens.saturating_sub(cached));
                let reasoning = last
                    .get("reasoningOutputTokens")
                    .and_then(json_as_u64)
                    .unwrap_or(0);
                let total = last
                    .get("totalTokens")
                    .and_then(json_as_u64)
                    .filter(|&v| v > 0)
                    .unwrap_or(input_tokens + output_tokens);
                let candidate = AeonUsage {
                    input_tokens,
                    cached_input_tokens: cached,
                    cache_write_input_tokens: cache_write,
                    output_tokens,
                    reasoning_output_tokens: reasoning,
                    total_tokens: total,
                    estimated: false,
                };
                let is_stale_replay = is_resumed_tool_turn
                    && !saw_step_progress
                    && prior_usage.is_some_and(|pu| {
                        !pu.estimated
                            && pu.input_tokens == candidate.input_tokens
                            && pu.output_tokens == candidate.output_tokens
                            && pu.cached_input_tokens == candidate.cached_input_tokens
                            && pu.reasoning_output_tokens == candidate.reasoning_output_tokens
                    });
                if !is_stale_replay {
                    latest_usage = Some(candidate.clone());
                    let _ = tx.send(AeonEvent::Usage(candidate)).await;
                    if parked_for_tools
                        && has_real_usage(&latest_usage)
                        && tool_settle_deadline.is_some_and(|d| Instant::now() >= d)
                    {
                        break;
                    }
                }
            }
            continue;
        }

        if let Some(p) = notif
            .get("turnCompleted")
            .and_then(|v| v.get("params"))
            .and_then(Value::as_object)
        {
            let turn_obj = p.get("turn").and_then(Value::as_object);
            let tid = turn_obj
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if !turn_id.is_empty() && !tid.is_empty() && tid != turn_id {
                continue;
            }
            if turn_id.is_empty() && !tid.is_empty() {
                *turn_id = tid.to_owned();
            }
            let status_str = turn_obj
                .and_then(|t| t.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("TURN_STATUS_COMPLETED");
            let err_val = turn_obj
                .and_then(|t| t.get("error"))
                .filter(|v| !v.is_null());
            if err_val.is_some() || status_str == "TURN_STATUS_FAILED" {
                let info = err_val.and_then(extract_codex_error_info);
                let raw_msg = err_val
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .or_else(|| info.clone())
                    .unwrap_or_else(|| "Cloud turn failed".to_owned());
                let asb_err = build_asb_error(raw_msg, None, info, None);
                stream.close().await;
                if allow_overflow_fallback
                    && asb_err.context_window_exceeded
                    && !emitted_final_output
                    && !emitted_reasoning
                {
                    return Ok(PumpOutcome {
                        completed: false,
                        parked_for_tools: false,
                        context_overflow_recoverable: true,
                    });
                }
                return Err(asb_err);
            }

            // 先回收后台预热任务并关闭上游 Attach 流，再发出 TurnCompleted，
            // 避免 emitter 提前结束 RPC 流后 stream.close / standby 回调竞争已关闭的父调用
            standby_guard.abort_and_wait().await;
            stream.close().await;
            ensure_usage_or_estimate(
                &mut latest_usage,
                parsed,
                prior_usage,
                emitted_output_chars,
                tx,
            )
            .await;

            let effective_model = rerouted_model.unwrap_or_else(|| parsed.model.clone());
            let _ = tx
                .send(AeonEvent::TurnCompleted {
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.clone(),
                    parked_for_tools: false,
                    effective_model,
                    service_tier: applied_service_tier,
                    usage: latest_usage,
                    tool_calls: collected_tool_calls,
                    pending_snapshot: None,
                })
                .await;
            return Ok(PumpOutcome {
                completed: true,
                parked_for_tools: false,
                context_overflow_recoverable: false,
            });
        }
    }

    standby_guard.abort_and_wait().await;
    stream.close().await;

    if client_cancelled {
        return Ok(PumpOutcome {
            completed: false,
            parked_for_tools: false,
            context_overflow_recoverable: false,
        });
    }

    if parked_for_tools && !collected_tool_calls.is_empty() && !completed {
        // 挂起等待客户端工具结果：若 ASB 尚未推送 usage，按保守估算兜底
        ensure_usage_or_estimate(
            &mut latest_usage,
            parsed,
            prior_usage,
            emitted_output_chars,
            tx,
        )
        .await;

        let effective_model = rerouted_model.unwrap_or_else(|| parsed.model.clone());
        let pending_entries: Vec<PendingCallEntry> = collected_tool_calls
            .iter()
            .map(|c| PendingCallEntry {
                call_id: c.call_id.clone(),
                request_id: c.request_id.clone(),
                name: c.name.clone(),
                answered: false,
            })
            .collect();

        session.register_pending_tool_calls(
            account_id,
            thread_id,
            turn_id,
            &effective_model,
            applied_service_tier.clone(),
            pending_entries.clone(),
            answered_request_ids.clone(),
            active_tool_meta.clone(),
            latest_usage.clone(),
        );

        let snapshot = PendingSnapshot {
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.clone(),
            model: effective_model.clone(),
            applied_service_tier: applied_service_tier.clone(),
            calls: pending_entries,
            answered_request_ids: answered_request_ids.iter().cloned().collect(),
            tool_meta_map: active_tool_meta.clone(),
            last_usage: latest_usage.clone(),
        };

        let _ = tx
            .send(AeonEvent::TurnCompleted {
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.clone(),
                parked_for_tools: true,
                effective_model,
                service_tier: applied_service_tier,
                usage: latest_usage,
                tool_calls: collected_tool_calls,
                pending_snapshot: Some(Box::new(snapshot)),
            })
            .await;

        return Ok(PumpOutcome {
            completed: false,
            parked_for_tools: true,
            context_overflow_recoverable: false,
        });
    }

    if !completed {
        if !emitted_final_output {
            return Err(AsbError {
                message: "ASB ThreadService/Attach stream closed before turn completion".to_owned(),
                http_status: Some(502),
                error_type: None,
                error_code: None,
                codex_error_info: None,
                retry_after_ms: None,
                context_window_exceeded: false,
            });
        }
        ensure_usage_or_estimate(
            &mut latest_usage,
            parsed,
            prior_usage,
            emitted_output_chars,
            tx,
        )
        .await;
        let effective_model = rerouted_model.unwrap_or_else(|| parsed.model.clone());
        let _ = tx
            .send(AeonEvent::TurnCompleted {
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.clone(),
                parked_for_tools: false,
                effective_model,
                service_tier: applied_service_tier,
                usage: latest_usage,
                tool_calls: Vec::new(),
                pending_snapshot: None,
            })
            .await;
    }

    Ok(PumpOutcome {
        completed: true,
        parked_for_tools: false,
        context_overflow_recoverable: false,
    })
}

/// 宿主持久化续接状态中保存的私有字段
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ContinuationPayload {
    pub thread_id: String,
    #[serde(default)]
    pub dev_hash: String,
    #[serde(default)]
    pub pending: Option<PendingSnapshot>,
    #[serde(default)]
    pub last_usage: Option<AeonUsage>,
}

/// 执行完整 Aeon 推理轮次，实时通过 `tx` 发出 `AeonEvent`
#[allow(clippy::too_many_arguments)]
pub async fn execute_aeon_turn(
    host: HostClient,
    session: Arc<SessionManager>,
    account_id: String,
    parsed: ParsedRequest,
    continuation: Option<ContinuationPayload>,
    standby_prewarm: bool,
    cancellation: CallCancellation,
    tx: mpsc::Sender<AeonEvent>,
) {
    if let Err(err) = run_aeon_turn_inner(
        &host,
        &session,
        &account_id,
        &parsed,
        continuation,
        standby_prewarm,
        &cancellation,
        &tx,
    )
    .await
    {
        let _ = tx.send(AeonEvent::Failed(err)).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_aeon_turn_inner(
    host: &HostClient,
    session: &Arc<SessionManager>,
    account_id: &str,
    parsed: &ParsedRequest,
    continuation: Option<ContinuationPayload>,
    standby_prewarm: bool,
    cancellation: &CallCancellation,
    tx: &mpsc::Sender<AeonEvent>,
) -> Result<(), AsbError> {
    if parsed.input_items.is_empty() && parsed.tool_results.is_empty() {
        return Err(AsbError {
            message: "AddUserMessage requires at least one input item".to_owned(),
            http_status: Some(400),
            error_type: Some("invalid_request_error".to_owned()),
            error_code: None,
            codex_error_info: None,
            retry_after_ms: None,
            context_window_exceeded: false,
        });
    }

    // --- Path 1: 尝试恢复挂起的工具调用 turn ---
    let mut fallback_from_path1 = false;
    if !parsed.tool_results.is_empty() {
        let call_ids: Vec<String> = parsed
            .tool_results
            .iter()
            .map(|r| r.call_id.clone())
            .filter(|s| !s.is_empty())
            .collect();

        // 先查进程内 pending_turns，再看宿主 continuation 带来的持久化快照
        let matched_pending: Option<PendingTurn> = session
            .checkout_pending_turn(account_id, &call_ids)
            .or_else(|| {
                let snap = continuation.as_ref()?.pending.as_ref()?;
                if snap
                    .calls
                    .iter()
                    .any(|c| !c.answered && call_ids.contains(&c.call_id))
                {
                    Some(PendingTurn {
                        account_id: account_id.to_owned(),
                        thread_id: snap.thread_id.clone(),
                        turn_id: snap.turn_id.clone(),
                        model: snap.model.clone(),
                        applied_service_tier: snap.applied_service_tier.clone(),
                        calls: snap.calls.clone(),
                        answered_request_ids: snap.answered_request_ids.iter().cloned().collect(),
                        tool_meta_map: snap.tool_meta_map.clone(),
                        last_usage: snap.last_usage.clone(),
                        in_flight: true,
                        updated_at: Instant::now(),
                    })
                } else {
                    None
                }
            });

        if let Some(mut pending) = matched_pending {
            let can_fallback = parsed.can_replay_full_history && !parsed.input_items.is_empty();
            let thread_id = pending.thread_id.clone();
            let mut turn_id = pending.turn_id.clone();
            let mut resumed = false;
            let mut path1_stage = "open_attach";

            let path1_res: Result<PumpOutcome, AsbError> = async {
                let (mut attach_body, http_ver) = open_attach(host, &thread_id).await?;
                path1_stage = "respond_server_request";
                let by_call_id: HashMap<&str, &crate::translator::ToolResultInput> = parsed
                    .tool_results
                    .iter()
                    .map(|r| (r.call_id.as_str(), r))
                    .collect();

                for entry in pending.calls.iter_mut().filter(|c| !c.answered) {
                    if pending.answered_request_ids.contains(&entry.request_id) {
                        entry.answered = true;
                        continue;
                    }
                    entry.answered = true;
                    pending
                        .answered_request_ids
                        .insert(entry.request_id.clone());
                    let (content, success) = match by_call_id.get(entry.call_id.as_str()) {
                        Some(res_item) => (&res_item.content, !res_item.is_error),
                        None => (
                            &Value::String("Tool call was not executed by the client.".to_owned()),
                            false,
                        ),
                    };
                    let content_items = normalize_tool_output_items(content);
                    // ASB Proto3 JSON 要求 repeated 包装消息使用 `{ "values": [...] }`
                    if let Err(err) = call_asb_unary(
                        host,
                        RPC_RESPOND_SERVER_REQUEST,
                        json!({
                            "threadId": thread_id,
                            "requestId": entry.request_id,
                            "result": {
                                "dynamicToolCallResponse": {
                                    "contentItems": { "values": content_items },
                                    "success": success,
                                }
                            }
                        }),
                    )
                    .await
                    {
                        let _ = attach_body.close().await;
                        return Err(err);
                    }
                }
                resumed = true;
                path1_stage = "pump";

                let _ = tx
                    .send(AeonEvent::ThreadReady {
                        thread_id: thread_id.clone(),
                        applied_service_tier: pending.applied_service_tier.clone(),
                        http_version: Some(http_ver),
                    })
                    .await;

                let active_meta = if parsed.tool_meta_map.is_empty() {
                    &pending.tool_meta_map
                } else {
                    &parsed.tool_meta_map
                };
                let pump_res = pump_attach_stream(
                    host,
                    session,
                    account_id,
                    parsed,
                    attach_body,
                    &thread_id,
                    &mut turn_id,
                    pending.applied_service_tier.clone(),
                    &mut pending.answered_request_ids,
                    active_meta,
                    pending.last_usage.as_ref(),
                    true,
                    can_fallback,
                    standby_prewarm,
                    cancellation,
                    tx,
                )
                .await;
                let cancelled = cancellation.is_cancelled() || tx.is_closed();
                if cancelled
                    && !matches!(
                        &pump_res,
                        Ok(outcome) if outcome.completed || outcome.parked_for_tools
                    )
                {
                    interrupt_turn_best_effort(host, &thread_id, &turn_id).await;
                }
                pump_res
            }
            .await;

            match path1_res {
                Ok(outcome) if outcome.context_overflow_recoverable && can_fallback => {
                    session.clear_pending_turn(&thread_id);
                    fallback_from_path1 = true;
                    let mut fields = BTreeMap::new();
                    fields.insert("reason".to_owned(), json!("context_overflow"));
                    fields.insert("resumed".to_owned(), json!(resumed));
                    host::log(host, LogLevel::Warn, "aeon.path1.fallback", fields).await;
                }
                Ok(outcome) => {
                    if !outcome.parked_for_tools {
                        session.clear_pending_turn(&thread_id);
                    }
                    return Ok(());
                }
                Err(err) => {
                    session.clear_pending_turn(&thread_id);
                    let fatal =
                        resumed || matches!(err.http_status, Some(401 | 429)) || !can_fallback;
                    if !fatal || (can_fallback && err.context_window_exceeded && !resumed) {
                        fallback_from_path1 = true;
                        let mut fields = BTreeMap::new();
                        fields.insert("reason".to_owned(), json!("rpc_error"));
                        fields.insert("stage".to_owned(), json!(path1_stage));
                        fields.insert("http_status".to_owned(), json!(err.http_status));
                        fields.insert("resumed".to_owned(), json!(resumed));
                        if let Some(code) = err
                            .error_code
                            .as_deref()
                            .or(err.codex_error_info.as_deref())
                        {
                            fields.insert(
                                "error_code".to_owned(),
                                json!(truncate_utf8_bytes(code, 64)),
                            );
                        }
                        host::log(host, LogLevel::Warn, "aeon.path1.fallback", fields).await;
                    } else {
                        return Err(err);
                    }
                }
            }
        } else {
            let mut fields = BTreeMap::new();
            fields.insert("tool_result_count".to_owned(), json!(call_ids.len()));
            fields.insert(
                "has_continuation".to_owned(),
                json!(
                    continuation
                        .as_ref()
                        .and_then(|c| c.pending.as_ref())
                        .is_some()
                ),
            );
            host::log(host, LogLevel::Debug, "aeon.path1.miss", fields).await;
        }
    }

    // --- Path 2: 标准轮次（优先复用会话线程 / previous_response_id，否则全新 Prewarm） ---
    // 2a. 尝试无状态多轮会话线程复用
    if !fallback_from_path1
        && parsed.previous_response_id.is_empty()
        && let Some(prefix_hash) = parsed.conversation_prefix_hash.as_deref()
        && let Some(latest_items) = parsed.latest_input_items.as_ref()
        && let Some(conv) = session.checkout_conversation_thread(account_id, prefix_hash)
    {
        let conv_tid = conv.thread_id.clone();
        let _ = call_asb_unary(
            host,
            RPC_RESUME,
            json!({ "threadId": conv_tid, "wait": true, "sharedAccess": false }),
        )
        .await;
        match run_single_turn_on_thread(
            host,
            session,
            account_id,
            parsed,
            &conv_tid,
            conv.applied_service_tier.clone(),
            latest_items,
            false,
            conv.last_usage.as_ref(),
            true,
            true,
            standby_prewarm,
            cancellation,
            tx,
        )
        .await
        {
            Ok(outcome) if !outcome.context_overflow_recoverable => {
                session.release_conversation_thread(
                    account_id,
                    prefix_hash,
                    &conv_tid,
                    outcome.parked_for_tools,
                );
                return Ok(());
            }
            _ => {
                session.release_conversation_thread(account_id, prefix_hash, &conv_tid, true);
            }
        }
    }

    // 2b. 尝试 previous_response_id（来自宿主持久化 continuation）
    if !fallback_from_path1
        && !parsed.previous_response_id.is_empty()
        && let Some(cont) = continuation.as_ref()
        && !cont.thread_id.is_empty()
    {
        let resume_ok = call_asb_unary(
            host,
            RPC_RESUME,
            json!({ "threadId": cont.thread_id, "wait": true, "sharedAccess": false }),
        )
        .await;
        let can_use_chained = match resume_ok {
            Ok(_) => true,
            Err(e) if matches!(e.http_status, Some(401 | 429)) => return Err(e),
            Err(e) if matches!(e.http_status, Some(403 | 404)) => false,
            Err(_) => true,
        };
        if can_use_chained {
            let items = parsed
                .chained_input_items
                .as_deref()
                .unwrap_or(&parsed.input_items);
            let send_dev = parsed.developer_instructions.is_some()
                && (cont.dev_hash.is_empty()
                    || cont.dev_hash != parsed.developer_instructions_hash);
            match run_single_turn_on_thread(
                host,
                session,
                account_id,
                parsed,
                &cont.thread_id,
                parsed.service_tier.clone(),
                items,
                send_dev,
                cont.last_usage.as_ref(),
                true,
                false,
                standby_prewarm,
                cancellation,
                tx,
            )
            .await
            {
                Ok(outcome) if !outcome.context_overflow_recoverable => return Ok(()),
                Err(e) if !matches!(e.http_status, Some(403 | 404)) => return Err(e),
                _ => {}
            }
        }
    }

    // 2c. 优先命中 Standby 预热线程（跳过一次 Prewarm 往返）；未命中或失效时回退全新 Prewarm
    if let Some(st) = session.take_standby_thread(account_id, &parsed.config_fingerprint) {
        match run_single_turn_on_thread(
            host,
            session,
            account_id,
            parsed,
            &st.thread_id,
            st.applied_service_tier,
            &parsed.input_items,
            false,
            None,
            true,
            false,
            standby_prewarm,
            cancellation,
            tx,
        )
        .await
        {
            Ok(outcome) if !outcome.context_overflow_recoverable => return Ok(()),
            Err(e) if matches!(e.http_status, Some(401 | 429)) => return Err(e),
            _ => {}
        }
    }

    // 2d. 全新 Prewarm → Attach → AddUserMessage
    let pre = prewarm_with_403_fallback(host, session, account_id, parsed).await?;
    let outcome = run_single_turn_on_thread(
        host,
        session,
        account_id,
        parsed,
        &pre.thread_id,
        pre.applied_service_tier.clone(),
        &parsed.input_items,
        false,
        None,
        false,
        false,
        standby_prewarm,
        cancellation,
        tx,
    )
    .await;

    match outcome {
        Ok(_) => Ok(()),
        Err(err) if err.http_status == Some(403) && !pre.relaxed_sandbox => {
            // 新线程在 Attach/AddUserMessage 阶段遭遇 workspace 403，降级省略 sandbox 再试一次
            let retry_pre = prewarm_aeon_child(host, parsed, true).await?;
            session.mark_relaxed_account(account_id);
            run_single_turn_on_thread(
                host,
                session,
                account_id,
                parsed,
                &retry_pre.thread_id,
                retry_pre.applied_service_tier,
                &parsed.input_items,
                false,
                None,
                false,
                false,
                standby_prewarm,
                cancellation,
                tx,
            )
            .await?;
            Ok(())
        }
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_turn_on_thread(
    host: &HostClient,
    session: &Arc<SessionManager>,
    account_id: &str,
    parsed: &ParsedRequest,
    thread_id: &str,
    applied_service_tier: Option<String>,
    items_to_send: &[Value],
    send_developer_instructions: bool,
    prior_usage: Option<&AeonUsage>,
    allow_pre_admit_fallback: bool,
    allow_overflow_fallback: bool,
    standby_prewarm: bool,
    cancellation: &CallCancellation,
    tx: &mpsc::Sender<AeonEvent>,
) -> Result<PumpOutcome, AsbError> {
    let (mut attach_body, http_ver) = match open_attach(host, thread_id).await {
        Ok(v) => v,
        Err(err) => {
            if allow_pre_admit_fallback && !matches!(err.http_status, Some(400 | 401 | 429)) {
                return Ok(PumpOutcome {
                    completed: false,
                    parked_for_tools: false,
                    context_overflow_recoverable: true,
                });
            }
            return Err(err);
        }
    };
    let mut add_req = json!({
        "threadId": thread_id,
        "clientUserMessageId": random_uuid_v4(),
        "model": parsed.model,
        "effort": clamp_effort_for_model(&parsed.model, &parsed.effort),
        "input": { "values": items_to_send },
    });
    if let Some(tier) = parsed.service_tier.as_deref() {
        add_req["serviceTier"] = json!({ "string": tier });
    }
    if parsed.reasoning_summary {
        add_req["summary"] = json!({ "string": "REASONING_SUMMARY_STRING_AUTO" });
    }
    if send_developer_instructions && let Some(dev) = parsed.developer_instructions.as_deref() {
        add_req["developerInstructions"] = Value::String(dev.to_owned());
    }
    if let Some(schema) = parsed.output_schema.as_ref() {
        add_req["outputSchema"] = schema.clone();
    }

    let add_res = match call_asb_unary(host, RPC_ADD_USER_MESSAGE, add_req).await {
        Ok((val, _)) => val,
        Err(err) => {
            let _ = attach_body.close().await;
            if allow_pre_admit_fallback && !matches!(err.http_status, Some(400 | 401 | 429)) {
                return Ok(PumpOutcome {
                    completed: false,
                    parked_for_tools: false,
                    context_overflow_recoverable: true,
                });
            }
            return Err(err);
        }
    };

    let mut turn_id = add_res
        .get("turn")
        .and_then(|t| t.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    let _ = tx
        .send(AeonEvent::ThreadReady {
            thread_id: thread_id.to_owned(),
            applied_service_tier: applied_service_tier.clone(),
            http_version: Some(http_ver),
        })
        .await;

    let mut answered = HashSet::new();
    let res = pump_attach_stream(
        host,
        session,
        account_id,
        parsed,
        attach_body,
        thread_id,
        &mut turn_id,
        applied_service_tier,
        &mut answered,
        &parsed.tool_meta_map,
        prior_usage,
        false,
        allow_overflow_fallback,
        standby_prewarm,
        cancellation,
        tx,
    )
    .await;

    // 仅当客户端提前取消（调用被取消或流关闭，且 turn 既未完成也未因工具调用挂起）时，尽力中断云端 turn
    let should_interrupt = (cancellation.is_cancelled() || tx.is_closed())
        && !turn_id.is_empty()
        && !matches!(
            &res,
            Ok(outcome) if outcome.completed || outcome.parked_for_tools
        );
    if should_interrupt {
        interrupt_turn_best_effort(host, thread_id, &turn_id).await;
    }

    res
}

/// 管理页连通性探活：用指定账号凭据与代理调一次 `DiscoveryService/ListModels`
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeModelInfo {
    pub id: String,
    pub display_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_context_window: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    pub default_effort: String,
    pub efforts: Vec<String>,
    pub image_input: bool,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeAccountResult {
    pub latency_ms: u64,
    pub models: Vec<ProbeModelInfo>,
}

pub async fn probe_account_models(
    host: &HostClient,
    account_id: &str,
    credential_revision: u64,
    access_token: &str,
    upstream_account_id: Option<&str>,
) -> Result<ProbeAccountResult, String> {
    let started = Instant::now();
    let mut headers = asb_extra_headers("application/json");
    headers.push((
        "authorization".to_owned(),
        format!("Bearer {access_token}").into_bytes(),
    ));
    if let Some(acct) = upstream_account_id
        && !acct.trim().is_empty()
    {
        headers.push((
            "chatgpt-account-id".to_owned(),
            acct.trim().as_bytes().to_vec(),
        ));
    }
    let body = serde_json::to_vec(&json!({
        "method": RPC_LIST_MODELS,
        "request": { "limit": 100 },
    }))
    .map_err(|e| format!("编码请求失败: {e}"))?;

    let resp = host
        .account_http(
            AccountHttpRequest {
                account_id: account_id.to_owned(),
                credential_revision,
                request: HttpRequest {
                    method: "POST".to_owned(),
                    url: ASB_GRPC_FULL_URL.to_owned(),
                    headers,
                },
            },
            body,
        )
        .await
        .map_err(|e| format!("请求上游失败: {}", e.message))?;

    let status = resp.status;
    let bytes = resp
        .body
        .collect(2 * 1024 * 1024)
        .await
        .map_err(|e| format!("读取响应失败: {}", e.message))?;
    let latency_ms = started.elapsed().as_millis() as u64;

    if !(200..300).contains(&status) {
        let snippet: String = String::from_utf8_lossy(&bytes).chars().take(240).collect();
        return Err(format!("HTTP {status}: {snippet}"));
    }

    let val: Value = serde_json::from_slice(&bytes).map_err(|e| format!("解析 JSON 失败: {e}"))?;
    if let Some(err_obj) = val.get("error").filter(|v| !v.is_null()) {
        let msg = err_obj
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("ASB RPC 返回错误");
        let code = err_obj
            .get("code")
            .and_then(|c| {
                c.as_str()
                    .map(str::to_owned)
                    .or_else(|| json_as_i64(c).map(|n| n.to_string()))
            })
            .unwrap_or_default();
        return Err(if code.is_empty() {
            format!("上游 RPC 错误: {msg}")
        } else {
            format!("上游 RPC 错误 ({code}): {msg}")
        });
    }

    // ASB DiscoveryService/ListModels 真实 Proto3 JSON 结构为 result.data.values[]，同时兼容裸数组格式
    let data = val
        .get("result")
        .and_then(|r| r.get("data"))
        .and_then(|d| {
            d.get("values")
                .and_then(Value::as_array)
                .or_else(|| d.as_array())
        })
        .or_else(|| {
            val.get("data").and_then(|d| {
                d.get("values")
                    .and_then(Value::as_array)
                    .or_else(|| d.as_array())
            })
        })
        .ok_or_else(|| "上游未返回模型列表（缺少 data.values）".to_owned())?;

    let mut models = Vec::new();
    for item in data {
        if item.get("hidden").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let id = item
            .get("id")
            .or_else(|| item.get("model"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        if id.is_empty() {
            continue;
        }
        let display_name = item
            .get("displayName")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&id)
            .to_owned();
        let efforts_arr = item.get("supportedReasoningEfforts").and_then(|v| {
            v.get("values")
                .and_then(Value::as_array)
                .or_else(|| v.as_array())
        });
        let mut efforts = Vec::new();
        if let Some(arr) = efforts_arr {
            for e in arr {
                let raw = e
                    .get("reasoningEffort")
                    .or_else(|| e.get("effort"))
                    .and_then(Value::as_str)
                    .or_else(|| e.as_str());
                let norm = normalize_effort(raw, "");
                if !norm.is_empty() && !efforts.iter().any(|x| x == norm) {
                    efforts.push(norm.to_owned());
                }
            }
        }
        let default_effort = normalize_effort(
            item.get("defaultReasoningEffort").and_then(Value::as_str),
            efforts.first().map_or("medium", |s| match s.as_str() {
                "low" => "low",
                "high" => "high",
                "xhigh" => "xhigh",
                "max" => "max",
                _ => "medium",
            }),
        )
        .to_owned();
        let context_window = item
            .get("contextWindow")
            .and_then(json_as_u64)
            .filter(|&v| v > 0);
        let max_context_window = item
            .get("maxContextWindow")
            .and_then(json_as_u64)
            .filter(|&v| v > 0);
        let max_output_tokens = item
            .get("maxOutputTokens")
            .and_then(json_as_u64)
            .filter(|&v| v > 0);
        let image_input = item
            .get("inputModalities")
            .and_then(|v| {
                v.get("values")
                    .and_then(Value::as_array)
                    .or_else(|| v.as_array())
            })
            .is_none_or(|arr| {
                arr.iter().any(|m| {
                    m.as_str()
                        .is_some_and(|s| s.to_ascii_lowercase().contains("image"))
                })
            });
        models.push(ProbeModelInfo {
            id,
            display_name,
            context_window,
            max_context_window,
            max_output_tokens,
            default_effort,
            efforts,
            image_input,
        });
    }
    Ok(ProbeAccountResult { latency_ms, models })
}
