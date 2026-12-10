//! CPR 上游适配器（v5）、模型目录（v2）、调度亲和（v4）与只读请求中间件

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use gateway_plugin_sdk::{
    ErrorCode, PluginFault,
    call::{
        catalog::{AdaptedModel, ModelCatalogRegistrationV2, ModelPresentation},
        host::LogLevel,
        middleware::RequestFeature,
        model::{
            CanonicalEvent, ContentKind, ExecutionEvent, FinishReason, Usage, WireEvent,
            WirePayload, facts::ResponseObservation,
        },
        upstream_adapter::{
            BuiltinProvider, ContinuationScope, UpstreamAdapterDeclaration, UpstreamAdapterEvent,
            UpstreamAdapterRegistration, UpstreamAdapterRequest, UpstreamContinuation,
            UpstreamPath, UpstreamPathPurpose, UpstreamTransport,
        },
    },
    client::{Empty, ResponseStream, StreamSender, TypedCall, TypedReply},
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::aeon::{AeonEvent, ContinuationPayload, execute_aeon_turn, random_hex};
use crate::config::PluginConfig;
use crate::groups::resolve_group_accounts;
use crate::host;
use crate::models::{ADAPTER_ID, ASB_BASE_URL, ASB_GRPC_PATH, clamp_effort_for_model};
use crate::session::{AeonUsage, SessionManager};
use crate::translator::{
    ParsedRequest, RequestDefaults, ResolvedToolCall, compute_completed_thread_hash,
    parse_responses_request,
};

const OPENAI_PROTOCOL: &str = "openai";
/// 单次 delta 切片上限（远低于 CPR 256 KiB 流信用窗口，同时兼容 CanonicalEvent + WireEvent 双份编码）
const MAX_DELTA_CHUNK_BYTES: usize = 32 * 1024;
/// 单个 `UpstreamAdapterEvent` 编码后的安全字节上限（CPR 宿主响应流信用窗口上限为 256 KiB）
const MAX_SAFE_EVENT_BYTES: usize = 220 * 1024;
/// `UpstreamContinuation` 序列化安全上限（CPR 宿主 `attach_continuation` 硬上限为 32 KiB）
const MAX_CONTINUATION_BYTES: usize = 28 * 1024;

fn split_utf8_chunks(s: &str, max_bytes: usize) -> Vec<&str> {
    if s.is_empty() || s.len() <= max_bytes {
        return vec![s];
    }
    let mut chunks = Vec::new();
    let mut start = 0;
    while start < s.len() {
        let mut end = (start + max_bytes).min(s.len());
        while end > start && !s.is_char_boundary(end) {
            end -= 1;
        }
        if end == start {
            // 极端容错：至少推进 1 个 Unicode 字符
            end = s[start..]
                .chars()
                .next()
                .map_or(s.len(), |c| start + c.len_utf8());
        }
        chunks.push(&s[start..end]);
        start = end;
    }
    chunks
}

fn compact_output_items_for_summary(items: &[Value]) -> Vec<Value> {
    items
        .iter()
        .map(|item| {
            let Some(obj) = item.as_object() else {
                return item.clone();
            };
            let mut copy = obj.clone();
            let ty = copy.get("type").and_then(Value::as_str).unwrap_or("");
            match ty {
                "message" => {
                    copy.insert("content".to_owned(), json!([]));
                }
                "reasoning" => {
                    copy.insert("summary".to_owned(), json!([]));
                }
                "function_call"
                    if copy
                        .get("arguments")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.len() > 16 * 1024) =>
                {
                    copy.insert("arguments".to_owned(), Value::String(String::new()));
                }
                "custom_tool_call"
                    if copy
                        .get("input")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.len() > 16 * 1024) =>
                {
                    copy.insert("input".to_owned(), Value::String(String::new()));
                }
                _ => {}
            }
            Value::Object(copy)
        })
        .collect()
}

fn pack_bounded_continuation(
    resp_id: &str,
    mut payload: ContinuationPayload,
) -> Option<UpstreamContinuation> {
    if let Some(pending) = payload.pending.as_mut() {
        // 仅保留非默认映射（custom 工具或加过别名/命名空间），显著缩小持久化续接载荷
        pending.tool_meta_map.retain(|wire_key, meta| {
            meta.kind != "function"
                || wire_key != &meta.original_name
                || !meta.original_namespace.is_empty()
        });
    }
    let try_build = |p: &ContinuationPayload| -> Option<UpstreamContinuation> {
        let Ok(Value::Object(state)) = serde_json::to_value(p) else {
            return None;
        };
        let cont = UpstreamContinuation {
            scope: ContinuationScope::Persisted,
            upstream_response_id: resp_id.to_owned(),
            state,
        };
        serde_json::to_vec(&cont)
            .ok()
            .filter(|bytes| bytes.len() <= MAX_CONTINUATION_BYTES)
            .map(|_| cont)
    };
    if let Some(cont) = try_build(&payload) {
        return Some(cont);
    }
    if let Some(pending) = payload.pending.as_mut()
        && !pending.tool_meta_map.is_empty()
    {
        pending.tool_meta_map.clear();
        if let Some(cont) = try_build(&payload) {
            return Some(cont);
        }
    }
    if payload.pending.is_some() {
        payload.pending = None;
        if let Some(cont) = try_build(&payload) {
            return Some(cont);
        }
    }
    None
}

/// 进程内共享的注册快照与会话状态
pub struct AeonRuntime {
    pub instance_id: String,
    pub config: PluginConfig,
    pub session: Arc<SessionManager>,
    /// 本次启动注册阶段实际生效并上报给 CPR 的账号 ID 列表
    registered_account_ids: RwLock<Vec<String>>,
}

impl AeonRuntime {
    #[must_use]
    pub fn new(instance_id: String, config: PluginConfig) -> Self {
        Self {
            instance_id,
            config,
            session: Arc::new(SessionManager::new()),
            registered_account_ids: RwLock::new(Vec::new()),
        }
    }

    pub fn set_registered_account_ids(&self, ids: Vec<String>) {
        let mut guard = self
            .registered_account_ids
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = ids;
    }

    #[must_use]
    pub fn registered_account_ids(&self) -> Vec<String> {
        self.registered_account_ids
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// `upstream_adapter.register`：按配置分组筛出启用的 OpenAI OAuth 账号并注册 Aeon 上游适配器
pub async fn register_upstream_adapter(
    runtime: Arc<AeonRuntime>,
    call: TypedCall<Empty>,
) -> Result<TypedReply<UpstreamAdapterRegistration>, PluginFault> {
    if runtime.config.group_ids.is_empty() {
        runtime.set_registered_account_ids(Vec::new());
        return Ok(TypedReply::new(UpstreamAdapterRegistration {
            adapters: Vec::new(),
        }));
    }

    let resolution = resolve_group_accounts(&call.host, &runtime.config.group_ids).await?;
    let account_ids = resolution.active_account_ids;
    runtime.set_registered_account_ids(account_ids.clone());

    let mut fields = BTreeMap::new();
    fields.insert(
        "group_count".to_owned(),
        json!(runtime.config.group_ids.len()),
    );
    fields.insert("account_count".to_owned(), json!(account_ids.len()));
    fields.insert(
        "model_prefix".to_owned(),
        json!(runtime.config.model_prefix),
    );
    host::log(&call.host, LogLevel::Info, "aeon.adapter.register", fields).await;

    if account_ids.is_empty() {
        return Ok(TypedReply::new(UpstreamAdapterRegistration {
            adapters: Vec::new(),
        }));
    }

    let effective_models = runtime.config.effective_models();
    let models: Vec<String> = effective_models
        .iter()
        .map(|m| runtime.config.public_model_id(&m.id))
        .collect();
    let declaration = UpstreamAdapterDeclaration {
        id: ADAPTER_ID.to_owned(),
        provider: BuiltinProvider::OpenAi,
        base_url: ASB_BASE_URL.to_owned(),
        paths: vec![UpstreamPath {
            path: ASB_GRPC_PATH.to_owned(),
            purpose: UpstreamPathPurpose::Inference,
        }],
        authentication_kinds: vec!["oauth".to_owned()],
        transport: UpstreamTransport::HttpSse,
        protocol: OPENAI_PROTOCOL.to_owned(),
        models,
        account_ids,
    };

    Ok(TypedReply::new(UpstreamAdapterRegistration {
        adapters: vec![declaration],
    }))
}

/// `model_catalog.register`：当存在已生效账号时，发布 8 个 Aeon 模型到 `/v1/models`
pub async fn register_model_catalog(
    runtime: Arc<AeonRuntime>,
    _call: TypedCall<Empty>,
) -> Result<TypedReply<ModelCatalogRegistrationV2>, PluginFault> {
    let registered = runtime.registered_account_ids();
    if registered.is_empty() {
        return Ok(TypedReply::new(ModelCatalogRegistrationV2 {
            aliases: Vec::new(),
            models: Vec::new(),
        }));
    }

    let max_ctx_enabled = runtime.config.max_context_window;
    let has_prefix = !runtime.config.model_prefix.is_empty();
    let models = runtime
        .config
        .effective_models()
        .into_iter()
        .map(|spec| AdaptedModel {
            id: runtime.config.public_model_id(&spec.id),
            adapter_id: ADAPTER_ID.to_owned(),
            features: vec![
                RequestFeature::Tools,
                RequestFeature::Vision,
                RequestFeature::Reasoning,
                RequestFeature::JsonSchema,
            ],
            max_output_tokens: Some(spec.max_output_tokens),
            presentation: ModelPresentation {
                display_name: Some(if has_prefix {
                    format!("Aeon · {}", spec.display_name)
                } else {
                    spec.display_name
                }),
                description: Some("Codex Cloud Aeon 上游适配模型".to_owned()),
                default_reasoning_effort: Some(spec.default_effort),
                supported_reasoning_efforts: spec.efforts,
                reasoning_summary: true,
                context_window_tokens: Some(if max_ctx_enabled {
                    spec.max_context_window
                } else {
                    spec.context_window
                }),
                max_context_window_tokens: Some(spec.max_context_window),
                image_input: spec.image_input,
                agent_tools: true,
                parallel_tool_calls: true,
                search_tool: false,
                image_detail_original: false,
                verbosity: false,
                hidden: false,
            },
        })
        .collect();

    Ok(TypedReply::new(ModelCatalogRegistrationV2 {
        aliases: Vec::new(),
        models,
    }))
}

/// `upstream_adapter.execute`：执行 Aeon 流并将结果编码为 CPR `UpstreamAdapterEvent` 响应流
pub async fn execute_upstream_adapter(
    runtime: Arc<AeonRuntime>,
    call: TypedCall<UpstreamAdapterRequest>,
) -> Result<TypedReply<Empty>, PluginFault> {
    let req = call.request;
    let body_json: Value = serde_json::from_slice(&call.payload).map_err(|e| {
        PluginFault::new(
            ErrorCode::InvalidInput,
            format!("无法解析 OpenAI Responses 请求 JSON: {e}"),
        )
    })?;

    let canonical_model = runtime
        .config
        .strip_model_prefix(&req.upstream_model)
        .to_owned();
    let public_model = if req.upstream_model.trim().is_empty() {
        runtime.config.public_model_id(&canonical_model)
    } else {
        req.upstream_model.clone()
    };

    let effective_spec = runtime.config.find_effective_model(&canonical_model);
    let defaults = RequestDefaults {
        model: canonical_model.clone(),
        model_prefix: runtime.config.model_prefix.clone(),
        default_effort: runtime.config.default_effort.clone(),
        default_service_tier: runtime.config.configured_service_tier().map(str::to_owned),
        host_fast_mode: Some(req.fast_mode.clone()),
        max_context_window: runtime.config.max_context_window,
        observed_context_window: runtime.session.observed_context_window(&canonical_model),
        model_context_window_tokens: effective_spec.as_ref().map(|m| m.context_window),
        model_max_context_window_tokens: effective_spec.as_ref().map(|m| m.max_context_window),
    };

    let parsed = parse_responses_request(&body_json, &defaults)
        .map_err(|msg| PluginFault::new(ErrorCode::InvalidInput, msg))?;

    let continuation: Option<ContinuationPayload> = req
        .continuation
        .as_ref()
        .and_then(|c| serde_json::from_value(Value::Object(c.state.clone())).ok());

    let (tx, mut rx) = mpsc::channel::<AeonEvent>(64);
    let host = call.host.clone();
    let session = Arc::clone(&runtime.session);
    let account_id = req.account_id.clone();
    let parsed_for_task = parsed.clone();
    let standby_prewarm = runtime.config.standby_prewarm;
    let aeon_cancel = call.cancellation.clone();

    tokio::spawn(async move {
        execute_aeon_turn(
            host,
            session,
            account_id,
            parsed_for_task,
            continuation,
            standby_prewarm,
            aeon_cancel,
            tx,
        )
        .await;
    });

    let (sender, stream) = ResponseStream::channel(NonZeroUsize::new(32).expect("non-zero"));
    let session_for_save = Arc::clone(&runtime.session);
    let account_id_for_save = req.account_id;
    let model_prefix_for_emit = runtime.config.model_prefix.clone();
    let zero_usage = runtime.config.zero_usage;
    let emitter_cancel = call.cancellation;

    tokio::spawn(async move {
        let mut emitter = ResponsesStreamEmitter::new(
            &parsed,
            public_model,
            model_prefix_for_emit,
            zero_usage,
            sender,
            session_for_save,
            account_id_for_save,
        );
        loop {
            tokio::select! {
                biased;
                () = emitter_cancel.cancelled() => break,
                ev = rx.recv() => {
                    let Some(ev) = ev else {
                        break;
                    };
                    if !emitter.handle_event(ev).await {
                        break;
                    }
                }
            }
        }
    });

    Ok(TypedReply::new(Empty {}).with_stream(stream))
}

struct ResponsesStreamEmitter {
    parsed: ParsedRequest,
    public_model: String,
    model_prefix: String,
    zero_usage: bool,
    sender: StreamSender,
    session: Arc<SessionManager>,
    account_id: String,
    resp_id: String,
    created_at: u64,
    seq: u64,
    started: bool,
    applied_service_tier: Option<String>,
    http_version: Option<String>,
    next_output_index: u32,
    reasoning_open: bool,
    reasoning_item_id: String,
    reasoning_output_index: u32,
    reasoning_text: String,
    text_open: bool,
    text_item_id: String,
    text_output_index: u32,
    text_buf: String,
    total_text: String,
    fallback_text: String,
    output_items: Vec<Value>,
}

impl ResponsesStreamEmitter {
    fn new(
        parsed: &ParsedRequest,
        public_model: String,
        model_prefix: String,
        zero_usage: bool,
        sender: StreamSender,
        session: Arc<SessionManager>,
        account_id: String,
    ) -> Self {
        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Self {
            parsed: parsed.clone(),
            public_model,
            model_prefix,
            zero_usage,
            sender,
            session,
            account_id,
            resp_id: format!("resp_{}", random_hex(12)),
            created_at,
            seq: 0,
            started: false,
            applied_service_tier: parsed.service_tier.clone(),
            http_version: None,
            next_output_index: 0,
            reasoning_open: false,
            reasoning_item_id: String::new(),
            reasoning_output_index: 0,
            reasoning_text: String::new(),
            text_open: false,
            text_item_id: String::new(),
            text_output_index: 0,
            text_buf: String::new(),
            total_text: String::new(),
            fallback_text: String::new(),
            output_items: Vec::new(),
        }
    }

    fn next_seq(&mut self) -> u64 {
        let s = self.seq;
        self.seq += 1;
        s
    }

    async fn emit(&self, msg: UpstreamAdapterEvent) -> bool {
        let Ok(bytes) = msg.encode() else {
            return false;
        };
        self.sender.send(bytes).await.is_ok()
    }

    /// 对纯 wire 汇总帧（`.done` 等）执行 256 KiB 窗口保护：超限时跳过冗余汇总帧，避免中断整条流
    async fn emit_wire_if_bounded(&self, msg: UpstreamAdapterEvent) -> bool {
        let Ok(bytes) = msg.encode() else {
            return true;
        };
        if bytes.len() > MAX_SAFE_EVENT_BYTES {
            return true;
        }
        self.sender.send(bytes).await.is_ok()
    }

    fn wire_sse(event: &str, data: Value) -> WireEvent {
        WireEvent {
            protocol: OPENAI_PROTOCOL.to_owned(),
            payload: WirePayload::Json {
                event: Some(event.to_owned()),
                data,
                id: None,
                retry: None,
                raw_sse: None,
            },
        }
    }

    fn build_response_object(
        &self,
        model: &str,
        status: &str,
        output: Vec<Value>,
        usage: Option<&AeonUsage>,
        include_output_text: bool,
    ) -> Value {
        let usage_val = if status == "completed" {
            let u = usage.cloned().unwrap_or_default();
            json!({
                "input_tokens": u.input_tokens,
                "input_tokens_details": { "cached_tokens": u.cached_input_tokens },
                "output_tokens": u.output_tokens,
                "output_tokens_details": { "reasoning_tokens": u.reasoning_output_tokens },
                "total_tokens": if u.total_tokens > 0 { u.total_tokens } else { u.input_tokens + u.output_tokens },
            })
        } else {
            Value::Null
        };

        json!({
            "id": self.resp_id,
            "object": "response",
            "created_at": self.created_at,
            "status": status,
            "error": Value::Null,
            "incomplete_details": Value::Null,
            "instructions": Value::Null,
            "model": model,
            "output": output,
            "output_text": if include_output_text { self.total_text.as_str() } else { "" },
            "parallel_tool_calls": true,
            "reasoning": {
                "effort": clamp_effort_for_model(&self.parsed.model, &self.parsed.effort),
                "summary": if self.reasoning_text.is_empty() { Value::Null } else { json!("auto") },
            },
            "service_tier": self.applied_service_tier.as_deref().unwrap_or("default"),
            "usage": usage_val,
        })
    }

    async fn ensure_started(&mut self) -> bool {
        if self.started {
            return true;
        }
        self.started = true;
        let initial =
            self.build_response_object(&self.public_model, "in_progress", Vec::new(), None, true);
        let seq0 = self.next_seq();
        let mut obs = ResponseObservation::new("http_sse");
        obs.status_code = Some(200);
        obs.http_version = self.http_version.clone();
        obs.service_tier = self.applied_service_tier.clone();

        let mut ev0 = UpstreamAdapterEvent::new(ExecutionEvent {
            facts: vec![CanonicalEvent::Started {
                id: self.resp_id.clone(),
                model: Some(self.public_model.clone()),
            }],
            wire: Some(Self::wire_sse(
                "response.created",
                json!({
                    "type": "response.created",
                    "sequence_number": seq0,
                    "response": initial,
                }),
            )),
            host: None,
        });
        ev0.observation = Some(obs);
        if !self.emit(ev0).await {
            return false;
        }

        let seq1 = self.next_seq();
        let ev1 = UpstreamAdapterEvent::new(ExecutionEvent::wire(Self::wire_sse(
            "response.in_progress",
            json!({
                "type": "response.in_progress",
                "sequence_number": seq1,
                "response": initial,
            }),
        )));
        self.emit(ev1).await
    }

    async fn close_reasoning_if_open(&mut self) -> bool {
        if !self.reasoning_open {
            return true;
        }
        self.reasoning_open = false;
        let item = json!({
            "id": self.reasoning_item_id,
            "type": "reasoning",
            "status": "completed",
            "summary": [{ "type": "summary_text", "text": self.reasoning_text }],
        });
        self.output_items.push(item.clone());

        let seq1 = self.next_seq();
        if !self
            .emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                Self::wire_sse(
                    "response.reasoning_summary_text.done",
                    json!({
                        "type": "response.reasoning_summary_text.done",
                        "sequence_number": seq1,
                        "item_id": self.reasoning_item_id,
                        "output_index": self.reasoning_output_index,
                        "summary_index": 0,
                        "text": self.reasoning_text,
                    }),
                ),
            )))
            .await
        {
            return false;
        }

        let seq2 = self.next_seq();
        if !self
            .emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                Self::wire_sse(
                    "response.reasoning_summary_part.done",
                    json!({
                        "type": "response.reasoning_summary_part.done",
                        "sequence_number": seq2,
                        "item_id": self.reasoning_item_id,
                        "output_index": self.reasoning_output_index,
                        "summary_index": 0,
                        "part": { "type": "summary_text", "text": self.reasoning_text },
                    }),
                ),
            )))
            .await
        {
            return false;
        }

        let seq3 = self.next_seq();
        self.emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
            Self::wire_sse(
                "response.output_item.done",
                json!({
                    "type": "response.output_item.done",
                    "sequence_number": seq3,
                    "output_index": self.reasoning_output_index,
                    "item": item,
                }),
            ),
        )))
        .await
    }

    async fn close_text_if_open(&mut self) -> bool {
        if !self.text_open {
            return true;
        }
        self.text_open = false;
        let item = json!({
            "id": self.text_item_id,
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{ "type": "output_text", "text": self.text_buf, "annotations": [] }],
        });
        self.output_items.push(item.clone());

        let seq1 = self.next_seq();
        if !self
            .emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                Self::wire_sse(
                    "response.output_text.done",
                    json!({
                        "type": "response.output_text.done",
                        "sequence_number": seq1,
                        "item_id": self.text_item_id,
                        "output_index": self.text_output_index,
                        "content_index": 0,
                        "text": self.text_buf,
                    }),
                ),
            )))
            .await
        {
            return false;
        }

        let seq2 = self.next_seq();
        if !self
            .emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                Self::wire_sse(
                    "response.content_part.done",
                    json!({
                        "type": "response.content_part.done",
                        "sequence_number": seq2,
                        "item_id": self.text_item_id,
                        "output_index": self.text_output_index,
                        "content_index": 0,
                        "part": { "type": "output_text", "text": self.text_buf, "annotations": [] },
                    }),
                ),
            )))
            .await
        {
            return false;
        }

        let seq3 = self.next_seq();
        self.text_buf.clear();
        self.emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
            Self::wire_sse(
                "response.output_item.done",
                json!({
                    "type": "response.output_item.done",
                    "sequence_number": seq3,
                    "output_index": self.text_output_index,
                    "item": item,
                }),
            ),
        )))
        .await
    }

    async fn open_reasoning_if_needed(&mut self) -> bool {
        if self.reasoning_open {
            return true;
        }
        if !self.close_text_if_open().await {
            return false;
        }
        self.reasoning_open = true;
        self.reasoning_item_id = format!("rs_{}", random_hex(8));
        self.reasoning_output_index = self.next_output_index;
        self.next_output_index += 1;
        self.reasoning_text.clear();

        let seq1 = self.next_seq();
        if !self
            .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                facts: vec![CanonicalEvent::ContentAdded {
                    index: self.reasoning_output_index,
                    kind: ContentKind::Reasoning,
                }],
                wire: Some(Self::wire_sse(
                    "response.output_item.added",
                    json!({
                        "type": "response.output_item.added",
                        "sequence_number": seq1,
                        "output_index": self.reasoning_output_index,
                        "item": {
                            "id": self.reasoning_item_id,
                            "type": "reasoning",
                            "status": "in_progress",
                            "summary": [],
                        },
                    }),
                )),
                host: None,
            }))
            .await
        {
            return false;
        }

        let seq2 = self.next_seq();
        self.emit(UpstreamAdapterEvent::new(ExecutionEvent::wire(
            Self::wire_sse(
                "response.reasoning_summary_part.added",
                json!({
                    "type": "response.reasoning_summary_part.added",
                    "sequence_number": seq2,
                    "item_id": self.reasoning_item_id,
                    "output_index": self.reasoning_output_index,
                    "summary_index": 0,
                    "part": { "type": "summary_text", "text": "" },
                }),
            ),
        )))
        .await
    }

    async fn open_text_if_needed(&mut self) -> bool {
        if self.text_open {
            return true;
        }
        if !self.close_reasoning_if_open().await {
            return false;
        }
        self.text_open = true;
        self.text_item_id = format!("msg_{}", random_hex(8));
        self.text_output_index = self.next_output_index;
        self.next_output_index += 1;
        self.text_buf.clear();

        let seq1 = self.next_seq();
        if !self
            .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                facts: vec![CanonicalEvent::ContentAdded {
                    index: self.text_output_index,
                    kind: ContentKind::Text,
                }],
                wire: Some(Self::wire_sse(
                    "response.output_item.added",
                    json!({
                        "type": "response.output_item.added",
                        "sequence_number": seq1,
                        "output_index": self.text_output_index,
                        "item": {
                            "id": self.text_item_id,
                            "type": "message",
                            "status": "in_progress",
                            "role": "assistant",
                            "content": [],
                        },
                    }),
                )),
                host: None,
            }))
            .await
        {
            return false;
        }

        let seq2 = self.next_seq();
        self.emit(UpstreamAdapterEvent::new(ExecutionEvent::wire(
            Self::wire_sse(
                "response.content_part.added",
                json!({
                    "type": "response.content_part.added",
                    "sequence_number": seq2,
                    "item_id": self.text_item_id,
                    "output_index": self.text_output_index,
                    "content_index": 0,
                    "part": { "type": "output_text", "text": "", "annotations": [] },
                }),
            ),
        )))
        .await
    }

    async fn emit_tool_call(&mut self, tc: &ResolvedToolCall) -> bool {
        if !self.close_reasoning_if_open().await || !self.close_text_if_open().await {
            return false;
        }
        let out_idx = self.next_output_index;
        self.next_output_index += 1;
        let is_custom = tc.kind == "custom";
        let item_id = format!("{}_{}", if is_custom { "ctc" } else { "fc" }, random_hex(8));

        if is_custom {
            let done_item = json!({
                "id": item_id,
                "type": "custom_tool_call",
                "status": "completed",
                "call_id": tc.call_id,
                "name": tc.name,
                "input": tc.custom_input,
            });
            self.output_items.push(done_item.clone());

            let seq1 = self.next_seq();
            if !self
                .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                    facts: vec![CanonicalEvent::ContentAdded {
                        index: out_idx,
                        kind: ContentKind::ToolCall,
                    }],
                    wire: Some(Self::wire_sse(
                        "response.output_item.added",
                        json!({
                            "type": "response.output_item.added",
                            "sequence_number": seq1,
                            "output_index": out_idx,
                            "item": {
                                "id": item_id,
                                "type": "custom_tool_call",
                                "status": "in_progress",
                                "call_id": tc.call_id,
                                "name": tc.name,
                                "input": "",
                            },
                        }),
                    )),
                    host: None,
                }))
                .await
            {
                return false;
            }

            for (chunk_idx, piece) in split_utf8_chunks(&tc.custom_input, MAX_DELTA_CHUNK_BYTES)
                .into_iter()
                .enumerate()
            {
                let seq2 = self.next_seq();
                if !self
                    .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                        facts: vec![CanonicalEvent::ToolCallDelta {
                            index: out_idx,
                            id: tc.call_id.clone(),
                            name: (chunk_idx == 0).then(|| tc.name.clone()),
                            arguments: piece.to_owned(),
                        }],
                        wire: Some(Self::wire_sse(
                            "response.custom_tool_call_input.delta",
                            json!({
                                "type": "response.custom_tool_call_input.delta",
                                "sequence_number": seq2,
                                "item_id": item_id,
                                "output_index": out_idx,
                                "delta": piece,
                            }),
                        )),
                        host: None,
                    }))
                    .await
                {
                    return false;
                }
            }

            let seq3 = self.next_seq();
            if !self
                .emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                    Self::wire_sse(
                        "response.custom_tool_call_input.done",
                        json!({
                            "type": "response.custom_tool_call_input.done",
                            "sequence_number": seq3,
                            "item_id": item_id,
                            "output_index": out_idx,
                            "input": tc.custom_input,
                        }),
                    ),
                )))
                .await
            {
                return false;
            }

            let seq4 = self.next_seq();
            self.emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                Self::wire_sse(
                    "response.output_item.done",
                    json!({
                        "type": "response.output_item.done",
                        "sequence_number": seq4,
                        "output_index": out_idx,
                        "item": done_item,
                    }),
                ),
            )))
            .await
        } else {
            let mut done_item = json!({
                "id": item_id,
                "type": "function_call",
                "status": "completed",
                "call_id": tc.call_id,
                "name": tc.name,
                "arguments": tc.arguments_json,
            });
            let mut added_item = json!({
                "id": item_id,
                "type": "function_call",
                "status": "in_progress",
                "call_id": tc.call_id,
                "name": tc.name,
                "arguments": "",
            });
            if !tc.namespace.is_empty() {
                done_item["namespace"] = Value::String(tc.namespace.clone());
                added_item["namespace"] = Value::String(tc.namespace.clone());
            }
            self.output_items.push(done_item.clone());

            let seq1 = self.next_seq();
            if !self
                .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                    facts: vec![CanonicalEvent::ContentAdded {
                        index: out_idx,
                        kind: ContentKind::ToolCall,
                    }],
                    wire: Some(Self::wire_sse(
                        "response.output_item.added",
                        json!({
                            "type": "response.output_item.added",
                            "sequence_number": seq1,
                            "output_index": out_idx,
                            "item": added_item,
                        }),
                    )),
                    host: None,
                }))
                .await
            {
                return false;
            }

            for (chunk_idx, piece) in split_utf8_chunks(&tc.arguments_json, MAX_DELTA_CHUNK_BYTES)
                .into_iter()
                .enumerate()
            {
                let seq2 = self.next_seq();
                if !self
                    .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                        facts: vec![CanonicalEvent::ToolCallDelta {
                            index: out_idx,
                            id: tc.call_id.clone(),
                            name: (chunk_idx == 0).then(|| tc.name.clone()),
                            arguments: piece.to_owned(),
                        }],
                        wire: Some(Self::wire_sse(
                            "response.function_call_arguments.delta",
                            json!({
                                "type": "response.function_call_arguments.delta",
                                "sequence_number": seq2,
                                "item_id": item_id,
                                "output_index": out_idx,
                                "delta": piece,
                            }),
                        )),
                        host: None,
                    }))
                    .await
                {
                    return false;
                }
            }

            let seq3 = self.next_seq();
            if !self
                .emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                    Self::wire_sse(
                        "response.function_call_arguments.done",
                        json!({
                            "type": "response.function_call_arguments.done",
                            "sequence_number": seq3,
                            "item_id": item_id,
                            "output_index": out_idx,
                            "arguments": tc.arguments_json,
                        }),
                    ),
                )))
                .await
            {
                return false;
            }

            let seq4 = self.next_seq();
            self.emit_wire_if_bounded(UpstreamAdapterEvent::new(ExecutionEvent::wire(
                Self::wire_sse(
                    "response.output_item.done",
                    json!({
                        "type": "response.output_item.done",
                        "sequence_number": seq4,
                        "output_index": out_idx,
                        "item": done_item,
                    }),
                ),
            )))
            .await
        }
    }

    async fn handle_event(&mut self, ev: AeonEvent) -> bool {
        match ev {
            AeonEvent::ThreadReady {
                applied_service_tier,
                http_version,
                ..
            } => {
                if applied_service_tier.is_some() {
                    self.applied_service_tier = applied_service_tier;
                }
                self.http_version = http_version;
                self.ensure_started().await
            }
            AeonEvent::ReasoningDelta(delta) => {
                if !self.ensure_started().await || !self.open_reasoning_if_needed().await {
                    return false;
                }
                self.reasoning_text.push_str(&delta);
                for piece in split_utf8_chunks(&delta, MAX_DELTA_CHUNK_BYTES) {
                    let seq = self.next_seq();
                    if !self
                        .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                            facts: vec![CanonicalEvent::ReasoningDelta {
                                index: self.reasoning_output_index,
                                text: piece.to_owned(),
                            }],
                            wire: Some(Self::wire_sse(
                                "response.reasoning_summary_text.delta",
                                json!({
                                    "type": "response.reasoning_summary_text.delta",
                                    "sequence_number": seq,
                                    "item_id": self.reasoning_item_id,
                                    "output_index": self.reasoning_output_index,
                                    "summary_index": 0,
                                    "delta": piece,
                                }),
                            )),
                            host: None,
                        }))
                        .await
                    {
                        return false;
                    }
                }
                true
            }
            AeonEvent::TextDelta(delta) => {
                if !self.ensure_started().await || !self.open_text_if_needed().await {
                    return false;
                }
                self.text_buf.push_str(&delta);
                self.total_text.push_str(&delta);
                for piece in split_utf8_chunks(&delta, MAX_DELTA_CHUNK_BYTES) {
                    let seq = self.next_seq();
                    if !self
                        .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                            facts: vec![CanonicalEvent::TextDelta {
                                index: self.text_output_index,
                                text: piece.to_owned(),
                            }],
                            wire: Some(Self::wire_sse(
                                "response.output_text.delta",
                                json!({
                                    "type": "response.output_text.delta",
                                    "sequence_number": seq,
                                    "item_id": self.text_item_id,
                                    "output_index": self.text_output_index,
                                    "content_index": 0,
                                    "delta": piece,
                                }),
                            )),
                            host: None,
                        }))
                        .await
                    {
                        return false;
                    }
                }
                true
            }
            AeonEvent::AgentMessageCompleted(text) => {
                self.fallback_text = text;
                true
            }
            AeonEvent::ToolCall(tc) => {
                if !self.ensure_started().await {
                    return false;
                }
                self.emit_tool_call(&tc).await
            }
            AeonEvent::Usage(u) => {
                if self.zero_usage {
                    return true;
                }
                if !self.ensure_started().await {
                    return false;
                }
                self.emit(UpstreamAdapterEvent::new(ExecutionEvent::canonical(
                    CanonicalEvent::Usage {
                        usage: to_sdk_usage(&u),
                    },
                )))
                .await
            }
            AeonEvent::TurnCompleted {
                thread_id,
                parked_for_tools,
                effective_model,
                service_tier,
                usage,
                tool_calls,
                pending_snapshot,
                ..
            } => {
                if !self.ensure_started().await {
                    return false;
                }
                if service_tier.is_some() {
                    self.applied_service_tier = service_tier;
                }

                // 若上游未推 text_delta 但推了 agentMessage.text，补齐文本输出
                if self.total_text.is_empty()
                    && !self.fallback_text.is_empty()
                    && tool_calls.is_empty()
                {
                    let fb = self.fallback_text.clone();
                    if !self.open_text_if_needed().await {
                        return false;
                    }
                    self.text_buf.push_str(&fb);
                    self.total_text.push_str(&fb);
                    for piece in split_utf8_chunks(&fb, MAX_DELTA_CHUNK_BYTES) {
                        let seq = self.next_seq();
                        if !self
                            .emit(UpstreamAdapterEvent::new(ExecutionEvent {
                                facts: vec![CanonicalEvent::TextDelta {
                                    index: self.text_output_index,
                                    text: piece.to_owned(),
                                }],
                                wire: Some(Self::wire_sse(
                                    "response.output_text.delta",
                                    json!({
                                        "type": "response.output_text.delta",
                                        "sequence_number": seq,
                                        "item_id": self.text_item_id,
                                        "output_index": self.text_output_index,
                                        "content_index": 0,
                                        "delta": piece,
                                    }),
                                )),
                                host: None,
                            }))
                            .await
                        {
                            return false;
                        }
                    }
                }

                if !self.close_reasoning_if_open().await || !self.close_text_if_open().await {
                    return false;
                }

                // 保存多轮无状态对话线程（用于下一轮 Chat Completions 复用）
                if !parked_for_tools
                    && self.parsed.previous_response_id.is_empty()
                    && tool_calls.is_empty()
                    && !self.parsed.filtered_turns.is_empty()
                {
                    let next_hash = compute_completed_thread_hash(
                        &self.parsed.config_fingerprint,
                        &self.parsed.filtered_turns,
                        &self.total_text,
                    );
                    self.session.save_conversation_thread(
                        &self.account_id,
                        &next_hash,
                        &thread_id,
                        &effective_model,
                        self.applied_service_tier.clone(),
                        usage.clone(),
                    );
                }

                let reported_usage = if self.zero_usage {
                    Some(AeonUsage::default())
                } else {
                    usage.clone()
                };
                let mut facts = Vec::new();
                if let Some(u) = reported_usage.as_ref() {
                    facts.push(CanonicalEvent::Usage {
                        usage: to_sdk_usage(u),
                    });
                }
                let reason = if tool_calls.is_empty() {
                    FinishReason::Stop
                } else {
                    FinishReason::ToolCall
                };
                let public_effective_model = if self.model_prefix.is_empty()
                    || effective_model.starts_with(&self.model_prefix)
                {
                    effective_model.clone()
                } else {
                    format!("{}{}", self.model_prefix, effective_model)
                };
                facts.push(CanonicalEvent::Completed {
                    id: self.resp_id.clone(),
                    model: Some(public_effective_model.clone()),
                    reason,
                });

                let seq = self.next_seq();
                let mut obs = ResponseObservation::new("http_sse");
                obs.service_tier = self.applied_service_tier.clone();

                // 附带受控大小的持久化续接状态（严格不超过 CPR 32 KiB 上限）
                let cont_payload = ContinuationPayload {
                    thread_id,
                    dev_hash: self.parsed.developer_instructions_hash.clone(),
                    pending: pending_snapshot.map(|b| *b),
                    last_usage: usage,
                };
                let bounded_cont = pack_bounded_continuation(&self.resp_id, cont_payload);

                // 确保终态 response.completed 单帧不超过 CPR 256 KiB 流信用窗口
                let encode_completed =
                    |output: Vec<Value>, include_output_text: bool| -> Option<Vec<u8>> {
                        let done_resp = self.build_response_object(
                            &public_effective_model,
                            "completed",
                            output,
                            reported_usage.as_ref(),
                            include_output_text,
                        );
                        let mut ev = UpstreamAdapterEvent::new(ExecutionEvent {
                            facts: facts.clone(),
                            wire: Some(Self::wire_sse(
                                "response.completed",
                                json!({
                                    "type": "response.completed",
                                    "sequence_number": seq,
                                    "response": done_resp,
                                }),
                            )),
                            host: None,
                        });
                        ev.observation = Some(obs.clone());
                        ev.continuation = bounded_cont.clone();
                        ev.encode().ok()
                    };

                let encoded = encode_completed(self.output_items.clone(), true)
                    .filter(|b| b.len() <= MAX_SAFE_EVENT_BYTES)
                    .or_else(|| {
                        encode_completed(self.output_items.clone(), false)
                            .filter(|b| b.len() <= MAX_SAFE_EVENT_BYTES)
                    })
                    .or_else(|| {
                        encode_completed(
                            compact_output_items_for_summary(&self.output_items),
                            false,
                        )
                    });
                if let Some(bytes) = encoded {
                    let _ = self.sender.send(bytes).await;
                }
                false
            }
            AeonEvent::Failed(err) => {
                let mut fail_ev = UpstreamAdapterEvent::new(ExecutionEvent::default());
                fail_ev.failure = Some(err.to_upstream_failure());
                let _ = self.emit(fail_ev).await;
                false
            }
        }
    }
}

fn to_sdk_usage(u: &AeonUsage) -> Usage {
    let total = if u.total_tokens > 0 {
        u.total_tokens
    } else {
        u.input_tokens + u.output_tokens
    };
    Usage {
        input_tokens: Some(u.input_tokens),
        output_tokens: Some(u.output_tokens),
        cached_tokens: Some(u.cached_input_tokens),
        cache_write_tokens: (u.cache_write_input_tokens > 0).then_some(u.cache_write_input_tokens),
        reasoning_tokens: (u.reasoning_output_tokens > 0).then_some(u.reasoning_output_tokens),
        image_input_tokens: None,
        image_output_tokens: None,
        total_tokens: Some(total),
    }
}
