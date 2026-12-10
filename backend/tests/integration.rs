//! 端到端 RPC v7 集成测试：验证按分组注册、模型目录发布、Aeon 流式推理、工具调用闭环调度亲和与分组自动热同步

use std::collections::{HashMap, VecDeque};

use cpr_codex_aeon::{manifest, models::PLUGIN_ID, serve};
use gateway_plugin_sdk::{
    CallContext, Frame, Handshake, Message, PROTOCOL_VERSION, PluginFault, ResolvedCallBudgets,
    Stage,
    call::{
        catalog::ModelCatalogRegistrationV2,
        model::{CanonicalEvent, FinishReason, WirePayload},
        upstream_adapter::{
            BuiltinProvider, UpstreamAdapterEvent, UpstreamAdapterRegistration,
            UpstreamAdapterRequest, UpstreamFailureKind,
        },
    },
    client::{read_frame, write_frame},
};
use serde_json::{Value, json};
use tokio::{
    io::{DuplexStream, ReadHalf, WriteHalf},
    task::JoinHandle,
};

struct MockUpstreamReply {
    status: u16,
    content_type: String,
    headers: Vec<(String, Vec<u8>)>,
    body: Vec<u8>,
}

struct FakeHost {
    accounts_runtime: Vec<Value>,
    accounts_facts: Vec<Value>,
    admin_accounts: Vec<Value>,
    upstream_replies: VecDeque<MockUpstreamReply>,
    upstream_seen: Vec<(String, Value)>,
    account_http_replies: HashMap<String, MockUpstreamReply>,
    account_http_seen: Vec<(String, Value)>,
    streams: HashMap<String, Vec<u8>>,
    next_stream_id: u64,
    state: HashMap<(String, String), (Value, u64)>,
    admin_groups: Vec<Value>,
    instance_revision: u64,
    instance_config: Value,
    instance_updates: Vec<Value>,
    http_dispatch_bodies: HashMap<String, Vec<u8>>,
}

impl FakeHost {
    fn new(config: Value) -> Self {
        Self {
            accounts_runtime: Vec::new(),
            accounts_facts: Vec::new(),
            admin_accounts: Vec::new(),
            upstream_replies: VecDeque::new(),
            upstream_seen: Vec::new(),
            account_http_replies: HashMap::new(),
            account_http_seen: Vec::new(),
            streams: HashMap::new(),
            next_stream_id: 1,
            state: HashMap::new(),
            admin_groups: vec![
                json!({"id": "grp_aeon", "name": "Aeon 组", "color": "#3b82f6", "enabled": true}),
                json!({"id": "grp_other", "name": "普通组", "color": "#94a3b8", "enabled": true}),
            ],
            instance_revision: 3,
            instance_config: config,
            instance_updates: Vec::new(),
            http_dispatch_bodies: HashMap::new(),
        }
    }

    fn add_account(&mut self, id: &str, kind: &str, enabled: bool, state: &str, groups: &[&str]) {
        self.accounts_runtime.push(json!({
            "account_id": id,
            "provider_id": "openai",
            "credential_revision": 1,
            "name": format!("Name {id}"),
            "email": format!("{id}@example.com"),
            "upstream_user_id": null,
            "upstream_account_id": format!("acct-{id}"),
            "plan_type": "pro",
            "authentication_kind": kind,
            "enabled": enabled,
            "credential_state": state,
            "has_refresh_token": true,
            "access_token_expires_at_ms": 4_102_444_800_000_i64,
            "next_refresh_at_ms": null,
        }));
        // 模拟 CPR v3.62.0 Postgres `list_plugin_accounts` 真实行为：group_ids 恒为空
        self.accounts_facts.push(json!({
            "account_id": id,
            "provider_id": "openai",
            "name": format!("Name {id}"),
            "email": format!("{id}@example.com"),
            "group_ids": [],
            "enabled": enabled,
            "updated_at_ms": 1_700_000_000_000_i64,
        }));
        let group_refs: Vec<Value> = groups
            .iter()
            .map(|gid| {
                json!({
                    "id": gid,
                    "name": gid,
                    "color": "#3b82f6",
                    "enabled": true,
                })
            })
            .collect();
        self.admin_accounts.push(json!({
            "id": id,
            "name": format!("Name {id}"),
            "provider": "openai",
            "groups": group_refs,
            "enabled": enabled,
        }));
    }

    fn push_upstream_json(&mut self, status: u16, body: Value) {
        self.upstream_replies.push_back(MockUpstreamReply {
            status,
            content_type: "application/json".to_owned(),
            headers: Vec::new(),
            body: serde_json::to_vec(&body).unwrap(),
        });
    }

    fn push_upstream_json_with_headers(
        &mut self,
        status: u16,
        headers: Vec<(String, Vec<u8>)>,
        body: Value,
    ) {
        self.upstream_replies.push_back(MockUpstreamReply {
            status,
            content_type: "application/json".to_owned(),
            headers,
            body: serde_json::to_vec(&body).unwrap(),
        });
    }

    fn set_account_http_json(&mut self, account_id: &str, status: u16, body: Value) {
        self.account_http_replies.insert(
            account_id.to_owned(),
            MockUpstreamReply {
                status,
                content_type: "application/json".to_owned(),
                headers: Vec::new(),
                body: serde_json::to_vec(&body).unwrap(),
            },
        );
    }

    fn push_upstream_ndjson(&mut self, lines: &[Value]) {
        let mut buf = Vec::new();
        for l in lines {
            buf.extend_from_slice(&serde_json::to_vec(l).unwrap());
            buf.push(b'\n');
        }
        self.upstream_replies.push_back(MockUpstreamReply {
            status: 200,
            content_type: "application/x-ndjson".to_owned(),
            headers: Vec::new(),
            body: buf,
        });
    }

    fn handle_callback(
        &mut self,
        method: &str,
        params: &Value,
        payload: &[u8],
    ) -> Result<(Value, Vec<u8>), PluginFault> {
        match method {
            "host.auth.list" => Ok((
                json!({}),
                serde_json::to_vec(&json!({
                    "accounts": self.accounts_runtime,
                    "next_cursor": null,
                }))
                .unwrap(),
            )),
            "host.auth.get" => {
                let req: Value = serde_json::from_slice(payload).unwrap();
                let acct_id = req["account_id"].as_str().unwrap();
                let runtime = self
                    .accounts_runtime
                    .iter()
                    .find(|a| a["account_id"].as_str() == Some(acct_id))
                    .cloned()
                    .unwrap();
                let cred = json!({
                    "account_id": acct_id,
                    "provider_id": "openai",
                    "credential_revision": runtime["credential_revision"],
                    "facts": {
                        "name": runtime["name"],
                        "authentication_kind": runtime["authentication_kind"],
                        "material": { "access_token": format!("tok-{acct_id}") },
                        "email": runtime["email"],
                        "upstream_user_id": null,
                        "upstream_account_id": runtime["upstream_account_id"],
                        "plan_type": runtime["plan_type"],
                        "has_refresh_token": true,
                        "access_token_expires_at_ms": runtime["access_token_expires_at_ms"],
                        "next_refresh_at_ms": null,
                    }
                });
                Ok((json!({}), serde_json::to_vec(&cred).unwrap()))
            }
            "host.data.accounts.list" => Ok((
                json!({}),
                serde_json::to_vec(&json!({
                    "schema_version": 1,
                    "accounts": self.accounts_facts,
                    "next_cursor": null,
                }))
                .unwrap(),
            )),
            "host.state.get" => {
                let ns = params["namespace"].as_str().unwrap().to_owned();
                let key = params["key"].as_str().unwrap().to_owned();
                let record = self.state.get(&(ns, key)).map(|(v, ver)| {
                    json!({
                        "version": ver,
                        "value": v,
                    })
                });
                Ok((json!({ "record": record }), Vec::new()))
            }
            "host.state.put" => {
                let ns = params["namespace"].as_str().unwrap().to_owned();
                let key = params["key"].as_str().unwrap().to_owned();
                let next_ver = self
                    .state
                    .get(&(ns.clone(), key.clone()))
                    .map_or(1, |(_, v)| v + 1);
                self.state
                    .insert((ns, key), (params["value"].clone(), next_ver));
                Ok((json!({ "version": next_ver }), Vec::new()))
            }
            "host.log" => Ok((json!({ "recorded": true }), Vec::new())),
            "host.upstream.http.do_stream" | "host.upstream.http.do" => {
                let body_val: Value = serde_json::from_slice(payload).unwrap_or(Value::Null);
                let rpc_method = body_val["method"].as_str().unwrap_or("").to_owned();
                self.upstream_seen.push((rpc_method, body_val));
                let reply = self
                    .upstream_replies
                    .pop_front()
                    .expect("missing mocked upstream reply");
                let stream_id = format!("s-{}", self.next_stream_id);
                self.next_stream_id += 1;
                self.streams.insert(stream_id.clone(), reply.body);
                let mut headers =
                    vec![("content-type".to_owned(), reply.content_type.into_bytes())];
                headers.extend(reply.headers);
                Ok((
                    json!({
                        "status": reply.status,
                        "http_version": "HTTP/2",
                        "headers": headers,
                        "stream": stream_id,
                        "trailers": [],
                    }),
                    Vec::new(),
                ))
            }
            "host.http.account" => {
                let acct_id = params["account_id"].as_str().unwrap().to_owned();
                let body_val: Value = serde_json::from_slice(payload).unwrap_or(Value::Null);
                self.account_http_seen.push((acct_id.clone(), body_val));
                let reply = self
                    .account_http_replies
                    .get(&acct_id)
                    .expect("missing mocked account_http reply");
                let stream_id = format!("s-{}", self.next_stream_id);
                self.next_stream_id += 1;
                self.streams.insert(stream_id.clone(), reply.body.clone());
                let mut headers = vec![(
                    "content-type".to_owned(),
                    reply.content_type.clone().into_bytes(),
                )];
                headers.extend(reply.headers.clone());
                Ok((
                    json!({
                        "status": reply.status,
                        "http_version": "HTTP/2",
                        "headers": headers,
                        "stream": stream_id,
                        "trailers": [],
                    }),
                    Vec::new(),
                ))
            }
            "host.upstream.http.stream_read" | "host.http.stream_read" => {
                let id = params["stream"].as_str().unwrap();
                let max = params["maximum_bytes"].as_u64().unwrap() as usize;
                let buf = self.streams.get_mut(id).expect("unknown stream");
                if buf.is_empty() {
                    return Ok((json!({ "eof": true, "trailers": [] }), Vec::new()));
                }
                let n = buf.len().min(max).min(64);
                let chunk: Vec<u8> = buf.drain(..n).collect();
                Ok((json!({ "eof": false, "trailers": [] }), chunk))
            }
            "host.upstream.http.stream_close" | "host.http.stream_close" => {
                let id = params["stream"].as_str().unwrap();
                self.streams.remove(id);
                Ok((json!({}), Vec::new()))
            }
            "host.http.dispatch" => {
                let uri = params["uri"].as_str().unwrap();
                let req_method = params["method"].as_str().unwrap();
                let resp_val = match (req_method, uri) {
                    ("GET", u) if u.starts_with("/api/admin/account-groups/options") => json!({
                        "code": 200,
                        "message": "ok",
                        "data": {
                            "items": self.admin_groups,
                            "page": { "page": 1, "pageSize": 200, "total": self.admin_groups.len(), "totalPages": 1 }
                        }
                    }),
                    ("GET", u) if u.starts_with("/api/admin/accounts?") => json!({
                        "code": 200,
                        "message": "ok",
                        "data": {
                            "items": self.admin_accounts,
                            "page": { "page": 1, "pageSize": 200, "total": self.admin_accounts.len(), "totalPages": 1 }
                        }
                    }),
                    ("GET", "/api/admin/plugins/instances") => json!({
                        "code": 200,
                        "message": "ok",
                        "data": [{
                            "id": "inst-aeon-1",
                            "name": "Codex Aeon",
                            "artifactSha256": "a".repeat(64),
                            "enabled": true,
                            "configuration": self.instance_config,
                            "bindings": [],
                            "revision": self.instance_revision,
                        }]
                    }),
                    ("POST", "/api/admin/plugins/instances/update") => {
                        let body_json: Value = serde_json::from_slice(payload).unwrap();
                        self.instance_updates.push(body_json.clone());
                        self.instance_revision += 1;
                        self.instance_config = body_json["instance"]["configuration"].clone();
                        json!({
                            "code": 200,
                            "message": "ok",
                            "data": { "id": "inst-aeon-1", "configRevision": self.instance_revision }
                        })
                    }
                    _ => panic!("unexpected dispatch {req_method} {uri}"),
                };
                let body_id = format!("body-{}", self.next_stream_id);
                self.next_stream_id += 1;
                self.http_dispatch_bodies
                    .insert(body_id.clone(), serde_json::to_vec(&resp_val).unwrap());
                Ok((
                    json!({
                        "status": 200,
                        "version": "HTTP/1.1",
                        "headers": [],
                        "body": { "kind": "handle", "handle": body_id },
                        "response": null,
                        "session": false,
                    }),
                    Vec::new(),
                ))
            }
            "host.http.body_read" => {
                let handle = params["handle"].as_str().unwrap();
                let buf = self.http_dispatch_bodies.get_mut(handle);
                match buf {
                    Some(bytes) if !bytes.is_empty() => {
                        let chunk = std::mem::take(bytes);
                        Ok((json!({ "eof": false, "trailers": null }), chunk))
                    }
                    _ => Ok((json!({ "eof": true, "trailers": null }), Vec::new())),
                }
            }
            "host.http.body_close" => {
                let handle = params["handle"].as_str().unwrap();
                self.http_dispatch_bodies.remove(handle);
                Ok((json!({}), Vec::new()))
            }
            "host.http.body_write" => {
                let handle = params["handle"].as_str().unwrap().to_owned();
                if params["kind"] == "data" {
                    self.http_dispatch_bodies
                        .entry(handle)
                        .or_default()
                        .extend_from_slice(payload);
                }
                Ok((json!({}), Vec::new()))
            }
            other => panic!("unexpected callback {other}"),
        }
    }
}

struct Peer {
    reader: ReadHalf<DuplexStream>,
    writer: WriteHalf<DuplexStream>,
    task: JoinHandle<()>,
    next_id: u64,
    budgets: ResolvedCallBudgets,
}

impl Peer {
    async fn start(config: Value) -> Self {
        let (host, transport) = tokio::io::duplex(4 * 1024 * 1024);
        let (p_r, p_w) = tokio::io::split(transport);
        let task = tokio::spawn(async move {
            serve(p_r, p_w).await.unwrap();
        });
        let (reader, writer) = tokio::io::split(host);
        let mut peer = Self {
            reader,
            writer,
            task,
            next_id: 0,
            budgets: ResolvedCallBudgets::resolve(&Default::default()).unwrap(),
        };
        let m = manifest().unwrap();
        peer.send(Frame::control(Message::Hello {
            handshake: Handshake {
                protocol_version: PROTOCOL_VERSION,
                artifact_sha256: "a".repeat(64),
                plugin_id: PLUGIN_ID.to_owned(),
                instance_id: "inst-aeon-1".to_owned(),
                generation: 1,
                incarnation: "inc-1".to_owned(),
                contributes: m.contributes,
                configuration: config,
            },
        }))
        .await;
        let ready = peer.recv().await;
        let Message::Ready { call_budgets, .. } = ready.message else {
            panic!("expected Ready, got {:?}", ready.message);
        };
        peer.budgets = ResolvedCallBudgets::resolve(&call_budgets).unwrap();
        peer
    }

    async fn send(&mut self, frame: Frame) {
        write_frame(&mut self.writer, &frame).await.unwrap();
    }

    async fn recv(&mut self) -> Frame {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            read_frame(&mut self.reader),
        )
        .await
        .expect("plugin rpc timeout")
        .unwrap()
    }

    fn next_call_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id * 2 - 1
    }

    async fn call(
        &mut self,
        host: &mut FakeHost,
        stage: Stage,
        method: &str,
        params: Value,
        payload: Vec<u8>,
    ) -> (Value, Vec<u8>, Vec<Vec<u8>>) {
        let id = self.next_call_id();
        let is_stream = stage == Stage::Upstream;
        let ctx = CallContext {
            request: None,
            call_id: id,
            instance_id: "inst-aeon-1".to_owned(),
            generation: 1,
            incarnation: "inc-1".to_owned(),
            stage,
            timeout_ms: u64::try_from(self.budgets.budget(stage).as_millis()).unwrap(),
            resource_stream: is_stream,
            resource_scope_id: format!("scope-{id}"),
            request_id: None,
            attempt_id: None,
            account_id: None,
            credential_revision: None,
        };
        self.send(Frame {
            message: Message::Call {
                id,
                method: method.to_owned(),
                context: ctx,
                params,
            },
            payload,
        })
        .await;

        if is_stream {
            self.send(Frame::control(Message::Credit {
                id,
                bytes: 4 * 1024 * 1024,
                frames: 256,
            }))
            .await;
        }

        let mut result_val = Value::Null;
        let mut result_payload = Vec::new();
        let mut stream_chunks = Vec::new();

        loop {
            let frame = self.recv().await;
            match frame.message {
                Message::Callback {
                    id: cb_id,
                    parent_id,
                    method: cb_method,
                    params: cb_params,
                } => {
                    assert_eq!(parent_id, id);
                    match host.handle_callback(&cb_method, &cb_params, &frame.payload) {
                        Ok((res, pl)) => {
                            self.send(Frame {
                                message: Message::Result {
                                    id: cb_id,
                                    result: res,
                                },
                                payload: pl,
                            })
                            .await;
                        }
                        Err(err) => {
                            self.send(Frame::control(Message::Error {
                                id: cb_id,
                                error: err,
                            }))
                            .await;
                        }
                    }
                }
                Message::Suspend { .. } => {}
                Message::Resume { id: sid, epoch } => {
                    self.send(Frame::control(Message::Resumed { id: sid, epoch }))
                        .await;
                }
                Message::CallbackConsumed { .. } => {}
                Message::Result { id: rid, result } => {
                    assert_eq!(rid, id);
                    result_val = result;
                    result_payload = frame.payload;
                    if !is_stream {
                        return (result_val, result_payload, stream_chunks);
                    }
                }
                Message::Stream { id: sid, .. } => {
                    assert_eq!(sid, id);
                    stream_chunks.push(frame.payload);
                }
                Message::End { id: eid, error } => {
                    assert_eq!(eid, id);
                    if let Some(err) = error {
                        panic!("RPC call {method} ended with error: {err:?}");
                    }
                    return (result_val, result_payload, stream_chunks);
                }
                Message::Error { id: eid, error } => {
                    assert_eq!(eid, id);
                    panic!("RPC call {method} returned Error: {error:?}");
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }
    }

    async fn shutdown(mut self) {
        self.send(Frame::control(Message::Shutdown)).await;
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.task).await;
    }
}

#[tokio::test]
async fn empty_group_config_registers_empty_adapter_and_catalog() {
    let cfg = json!({ "groupIds": [] });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("a1", "oauth", true, "ready", &["grp_aeon"]);
    let mut peer = Peer::start(cfg).await;

    let (_, reg_bytes, _) = peer
        .call(
            &mut host,
            Stage::Registration,
            "upstream_adapter.register",
            json!({}),
            Vec::new(),
        )
        .await;
    let reg: UpstreamAdapterRegistration = serde_json::from_slice(&reg_bytes).unwrap();
    assert!(reg.adapters.is_empty());

    let (_, cat_bytes, _) = peer
        .call(
            &mut host,
            Stage::Registration,
            "model_catalog.register",
            json!({}),
            Vec::new(),
        )
        .await;
    let cat: ModelCatalogRegistrationV2 = serde_json::from_slice(&cat_bytes).unwrap();
    assert!(cat.models.is_empty());

    peer.shutdown().await;
}

#[tokio::test]
async fn group_selection_registers_eligible_oauth_accounts_and_models_and_streams_aeon() {
    let cfg = json!({
        "groupIds": ["grp_aeon"],
        "defaultEffort": "medium",
        "defaultServiceTier": "",
        "maxContextWindow": true,
        "autoSyncGroups": true,
        "syncGeneration": 0
    });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("acct_ok", "oauth", true, "ready", &["grp_aeon"]);
    host.add_account("acct_apikey", "api_key", true, "ready", &["grp_aeon"]);
    host.add_account("acct_disabled", "oauth", false, "ready", &["grp_aeon"]);
    host.add_account("acct_expired", "oauth", true, "expired", &["grp_aeon"]);
    host.add_account("acct_other", "oauth", true, "ready", &["grp_other"]);

    let mut peer = Peer::start(cfg).await;

    // 1. 注册上游适配器
    let (_, reg_bytes, _) = peer
        .call(
            &mut host,
            Stage::Registration,
            "upstream_adapter.register",
            json!({}),
            Vec::new(),
        )
        .await;
    let reg: UpstreamAdapterRegistration = serde_json::from_slice(&reg_bytes).unwrap();
    assert_eq!(reg.adapters.len(), 1);
    assert_eq!(reg.adapters[0].provider, BuiltinProvider::OpenAi);
    assert_eq!(reg.adapters[0].account_ids, vec!["acct_ok"]);
    assert_eq!(reg.adapters[0].models.len(), 8);
    assert!(
        reg.adapters[0]
            .models
            .iter()
            .any(|m| m == "aeon/gpt-6.2-sol")
    );

    // 2. 注册模型目录（默认带 aeon/ 前缀，与原生同名模型严格隔离）
    let (_, cat_bytes, _) = peer
        .call(
            &mut host,
            Stage::Registration,
            "model_catalog.register",
            json!({}),
            Vec::new(),
        )
        .await;
    let cat: ModelCatalogRegistrationV2 = serde_json::from_slice(&cat_bytes).unwrap();
    assert_eq!(cat.models.len(), 8);
    assert!(cat.models.iter().any(|m| m.id == "aeon/gpt-6.2-sol"));

    // 3. 执行端到端流式推理（Prewarm -> Attach NDJSON -> AddUserMessage）
    host.push_upstream_json(
        200,
        json!({ "result": { "thread": { "id": "thr_123" }, "serviceTier": { "string": "fast" } } }),
    );
    host.push_upstream_ndjson(&[
        json!({ "result": { "notification": { "turnStarted": { "params": { "turn": { "id": "turn_1" } } } } } }),
        json!({ "result": { "notification": { "itemReasoningSummaryTextDelta": { "params": { "turnId": "turn_1", "delta": "thinking..." } } } } }),
        json!({ "result": { "notification": { "itemAgentMessageDelta": { "params": { "turnId": "turn_1", "delta": "Hello " } } } } }),
        json!({ "result": { "notification": { "itemAgentMessageDelta": { "params": { "turnId": "turn_1", "delta": "Aeon!" } } } } }),
        json!({ "result": { "notification": { "threadTokenUsageUpdated": { "params": { "turnId": "turn_1", "tokenUsage": { "modelContextWindow": "872000", "last": { "inputTokens": "120", "cachedInputTokens": "40", "outputTokens": "15", "reasoningOutputTokens": "5", "totalTokens": "135" } } } } } } }),
        json!({ "result": { "notification": { "turnCompleted": { "params": { "turn": { "id": "turn_1", "status": "TURN_STATUS_COMPLETED" } } } } } }),
    ]);
    host.push_upstream_json(
        200,
        json!({ "result": { "turn": { "id": "turn_1" }, "admissionOutcome": "ADMITTED" } }),
    );

    let adapter_req = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".to_owned(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.2-sol".to_owned(),
        client_key_id: "key_1".to_owned(),
        account_id: "acct_ok".to_owned(),
        credential_revision: 1,
        protocol: "openai".to_owned(),
        client_transport: "http_sse".to_owned(),
        fast_mode: "enabled".to_owned(),
        request_elapsed_ms: 5,
        headers: Vec::new(),
        continuation: None,
    };
    let req_body = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "input": "Say hello",
        "stream": true
    }))
    .unwrap();
    let encoded_req = adapter_req.encode(req_body).unwrap();

    let (_, _, chunks) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            encoded_req,
        )
        .await;

    let decoded: Vec<UpstreamAdapterEvent> = chunks
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();

    assert!(decoded.iter().any(|e| {
        e.event
            .facts
            .iter()
            .any(|f| matches!(f, CanonicalEvent::Started { .. }))
    }));
    assert!(decoded.iter().any(|e| {
        e.event.facts.iter().any(
            |f| matches!(f, CanonicalEvent::ReasoningDelta { text, .. } if text == "thinking..."),
        )
    }));
    let full_text: String = decoded
        .iter()
        .flat_map(|e| e.event.facts.iter())
        .filter_map(|f| match f {
            CanonicalEvent::TextDelta { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(full_text, "Hello Aeon!");

    let last = decoded.last().unwrap();
    assert!(last.event.facts.iter().any(|f| {
        matches!(
            f,
            CanonicalEvent::Usage { usage }
                if usage.input_tokens == Some(120)
                    && usage.cached_tokens == Some(40)
                    && usage.output_tokens == Some(15)
                    && usage.reasoning_tokens == Some(5)
                    && usage.total_tokens == Some(135)
        )
    }));
    assert!(last.event.facts.iter().any(|f| {
        matches!(
            f,
            CanonicalEvent::Completed {
                reason: FinishReason::Stop,
                ..
            }
        )
    }));
    let cont = last
        .continuation
        .as_ref()
        .expect("continuation should be present");
    assert_eq!(cont.state["thread_id"], "thr_123");
    if let Some(wire) = &last.event.wire {
        match &wire.payload {
            WirePayload::Json { event, data, .. } => {
                assert_eq!(event.as_deref(), Some("response.completed"));
                assert_eq!(data["response"]["model"], "aeon/gpt-6.2-sol");
                assert_eq!(data["response"]["output_text"], "Hello Aeon!");
                assert_eq!(data["response"]["service_tier"], "fast");
            }
            _ => panic!("expected Json wire payload"),
        }
    } else {
        panic!("expected wire event on completion");
    }

    // 确认发给 Codex Cloud ASB 的 Prewarm 和 AddUserMessage 已去除 aeon/ 前缀
    let prewarm = host
        .upstream_seen
        .iter()
        .find(|(m, _)| m.ends_with("/Prewarm"))
        .expect("expected Prewarm RPC");
    assert_eq!(prewarm.1["request"]["model"], "gpt-6.2-sol");
    let add_msg = host
        .upstream_seen
        .iter()
        .find(|(m, _)| m.ends_with("/AddUserMessage"))
        .expect("expected AddUserMessage RPC");
    assert_eq!(add_msg.1["request"]["model"], "gpt-6.2-sol");

    // 4. 模拟新账号加入 grp_aeon，验证 maintenance 后台对账自动触发热重载
    host.add_account("acct_new", "oauth", true, "ready", &["grp_aeon"]);
    let _ = peer
        .call(
            &mut host,
            Stage::Maintenance,
            "plugin.reconcile",
            json!({}),
            Vec::new(),
        )
        .await;
    assert_eq!(host.instance_updates.len(), 1);
    assert_eq!(
        host.instance_updates[0]["instance"]["configuration"]["syncGeneration"],
        1
    );

    // 5. 测试管理页面 API：GET api/status 与 POST api/config
    let (status_res, status_payload, _) = peer
        .call(
            &mut host,
            Stage::Management,
            "management.handle",
            json!({
                "method": "GET",
                "path": "api/status",
                "query": "",
                "content_type": null,
                "headers": [],
            }),
            Vec::new(),
        )
        .await;
    assert_eq!(status_res["status"], 200);
    let status_json: Value = serde_json::from_slice(&status_payload).unwrap();
    assert_eq!(status_json["ok"], true);
    assert_eq!(status_json["data"]["published"], true);
    assert_eq!(status_json["data"]["groups"].as_array().unwrap().len(), 2);
    assert_eq!(status_json["data"]["models"][0]["id"], "aeon/gpt-6.2-sol");
    assert_eq!(
        status_json["data"]["models"][0]["upstreamId"],
        "gpt-6.2-sol"
    );

    let (save_res, save_payload, _) = peer
        .call(
            &mut host,
            Stage::Management,
            "management.handle",
            json!({
                "method": "POST",
                "path": "api/config",
                "query": "",
                "content_type": "application/json",
                "headers": [],
            }),
            serde_json::to_vec(&json!({
                "groupIds": ["grp_aeon", "grp_other"],
                "modelPrefix": "cloud/",
                "defaultEffort": "high",
                "defaultServiceTier": "fast",
                "maxContextWindow": true,
                "autoSyncGroups": true,
            }))
            .unwrap(),
        )
        .await;
    assert_eq!(save_res["status"], 200);
    let save_json: Value = serde_json::from_slice(&save_payload).unwrap();
    assert_eq!(save_json["ok"], true);
    assert_eq!(host.instance_updates.len(), 2);
    assert_eq!(
        host.instance_updates[1]["instance"]["configuration"]["groupIds"],
        json!(["grp_aeon", "grp_other"])
    );
    assert_eq!(
        host.instance_updates[1]["instance"]["configuration"]["modelPrefix"],
        json!("cloud/")
    );

    peer.shutdown().await;
}

#[tokio::test]
async fn tool_call_loop_and_scheduler_affinity_roundtrip() {
    let cfg = json!({
        "groupIds": ["grp_aeon"],
        "defaultEffort": "medium",
        "defaultServiceTier": "",
        "maxContextWindow": true,
        "autoSyncGroups": false,
        "syncGeneration": 0
    });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("acct_1", "oauth", true, "ready", &["grp_aeon"]);
    host.add_account("acct_2", "oauth", true, "ready", &["grp_aeon"]);

    let mut peer = Peer::start(cfg).await;
    let _ = peer
        .call(
            &mut host,
            Stage::Registration,
            "upstream_adapter.register",
            json!({}),
            Vec::new(),
        )
        .await;

    // Turn 1: 上游发起 local__exec_command 动态工具调用
    host.push_upstream_json(
        200,
        json!({ "result": { "thread": { "id": "thr_tool_1" } } }),
    );
    host.push_upstream_ndjson(&[
        json!({ "result": { "serverRequest": { "itemToolCall": { "id": { "integer": "99" }, "params": { "turnId": "turn_t1", "callId": "call_shell_1", "tool": "local__exec_command", "arguments": { "cmd": "ls -la" } } } } } }),
    ]);
    host.push_upstream_json(200, json!({ "result": { "turn": { "id": "turn_t1" } } }));

    let req1 = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".to_owned(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.2-sol".to_owned(),
        client_key_id: "key_1".to_owned(),
        account_id: "acct_2".to_owned(),
        credential_revision: 1,
        protocol: "openai".to_owned(),
        client_transport: "http_sse".to_owned(),
        fast_mode: "default".to_owned(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };
    let body1 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "tools": [{ "type": "function", "name": "exec_command", "parameters": { "type": "object" } }],
        "input": "List files"
    }))
    .unwrap();
    let (_, _, chunks1) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            req1.encode(body1).unwrap(),
        )
        .await;
    let decoded1: Vec<UpstreamAdapterEvent> = chunks1
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    // 确认 local__exec_command 被还原成 exec_command 且 finish_reason 为 ToolCall
    assert!(decoded1.iter().any(|e| {
        e.event.facts.iter().any(|f| {
            matches!(f, CanonicalEvent::ToolCallDelta { id, name, .. } if id == "call_shell_1" && name.as_deref() == Some("exec_command"))
        })
    }));
    assert!(decoded1.last().unwrap().event.facts.iter().any(|f| {
        matches!(
            f,
            CanonicalEvent::Completed {
                reason: FinishReason::ToolCall,
                ..
            }
        )
    }));

    // Turn 2 执行：带 function_call_output 回到 acct_2，应走 Path 1 (Attach + RespondServerRequest)
    host.push_upstream_ndjson(&[
        json!({ "result": { "notification": { "itemAgentMessageDelta": { "params": { "turnId": "turn_t1", "delta": "Done: Cargo.toml" } } } } }),
        json!({ "result": { "notification": { "turnCompleted": { "params": { "turn": { "id": "turn_t1", "status": "TURN_STATUS_COMPLETED" } } } } } }),
    ]);
    host.push_upstream_json(200, json!({ "result": {} }));

    let req2 = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".to_owned(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.2-sol".to_owned(),
        client_key_id: "key_1".to_owned(),
        account_id: "acct_2".to_owned(),
        credential_revision: 1,
        protocol: "openai".to_owned(),
        client_transport: "http_sse".to_owned(),
        fast_mode: "default".to_owned(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };
    let body2 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "input": [
            { "type": "function_call_output", "call_id": "call_shell_1", "output": "Cargo.toml" }
        ]
    }))
    .unwrap();
    let (_, _, chunks2) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            req2.encode(body2).unwrap(),
        )
        .await;
    let decoded2: Vec<UpstreamAdapterEvent> = chunks2
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let text2: String = decoded2
        .iter()
        .flat_map(|e| e.event.facts.iter())
        .filter_map(|f| match f {
            CanonicalEvent::TextDelta { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text2, "Done: Cargo.toml");
    // 确认 Path 1 确实调用了 RespondServerRequest，而不是重新 Prewarm
    assert!(
        host.upstream_seen
            .iter()
            .any(|(m, _)| m.ends_with("RespondServerRequest"))
    );

    peer.shutdown().await;
}

#[tokio::test]
async fn probe_single_and_batch_parse_real_asb_proto3_json_shape() {
    let cfg = json!({ "groupIds": ["grp_aeon"] });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("acct_ok", "oauth", true, "ready", &["grp_aeon"]);
    host.add_account("acct_err", "oauth", true, "ready", &["grp_aeon"]);

    host.set_account_http_json(
        "acct_ok",
        200,
        json!({
            "result": {
                "data": {
                    "values": [
                        {
                            "id": "gpt-6.2-sol",
                            "model": "gpt-6.2-sol",
                            "displayName": "GPT-6.2-Sol",
                            "hidden": false,
                            "contextWindow": "500000",
                            "maxContextWindow": "872000",
                            "maxOutputTokens": "128000",
                            "defaultReasoningEffort": "medium",
                            "supportedReasoningEfforts": {
                                "values": [
                                    { "reasoningEffort": "low" },
                                    { "reasoningEffort": "medium" },
                                    { "reasoningEffort": "high" }
                                ]
                            },
                            "inputModalities": { "values": ["text", "image"] }
                        },
                        {
                            "id": "gpt-6.3-nova",
                            "displayName": "GPT-6.3-Nova",
                            "hidden": false,
                            "contextWindow": "1000000",
                            "supportedReasoningEfforts": { "values": [{ "reasoningEffort": "high" }] }
                        },
                        {
                            "id": "internal-hidden",
                            "hidden": true
                        }
                    ]
                }
            }
        }),
    );
    host.set_account_http_json(
        "acct_err",
        200,
        json!({
            "error": { "code": 16, "message": "unauthenticated" }
        }),
    );

    let mut peer = Peer::start(cfg).await;

    // 1. 单账号探活：校验请求体为 { "limit": 100 } 且正确解析 values[]、过滤 hidden
    let (probe_res, probe_payload, _) = peer
        .call(
            &mut host,
            Stage::Management,
            "management.handle",
            json!({
                "method": "POST",
                "path": "api/probe",
                "query": "",
                "content_type": "application/json",
                "headers": [],
            }),
            serde_json::to_vec(&json!({ "accountId": "acct_ok" })).unwrap(),
        )
        .await;
    assert_eq!(probe_res["status"], 200);
    let probe_json: Value = serde_json::from_slice(&probe_payload).unwrap();
    assert_eq!(probe_json["ok"], true);
    assert_eq!(probe_json["data"]["modelCount"], 2);
    assert!(probe_json["data"]["latencyMs"].is_u64());
    assert_eq!(probe_json["data"]["models"][0]["id"], "gpt-6.2-sol");
    assert_eq!(probe_json["data"]["models"][0]["contextWindow"], 500_000);
    assert_eq!(
        probe_json["data"]["models"][0]["efforts"],
        json!(["low", "medium", "high"])
    );
    assert_eq!(probe_json["data"]["models"][1]["id"], "gpt-6.3-nova");
    assert_eq!(
        host.account_http_seen[0].1,
        json!({
            "method": "/oaiproto.codex_app_server_backend.DiscoveryService/ListModels",
            "request": { "limit": 100 }
        })
    );

    // 2. 一键全部探活：单账号失败不影响整批返回
    let (batch_res, batch_payload, _) = peer
        .call(
            &mut host,
            Stage::Management,
            "management.handle",
            json!({
                "method": "POST",
                "path": "api/probe-all",
                "query": "",
                "content_type": "application/json",
                "headers": [],
            }),
            b"{}".to_vec(),
        )
        .await;
    assert_eq!(batch_res["status"], 200);
    let batch_json: Value = serde_json::from_slice(&batch_payload).unwrap();
    assert_eq!(batch_json["ok"], true);
    assert_eq!(batch_json["data"]["total"], 2);
    assert_eq!(batch_json["data"]["okCount"], 1);
    assert_eq!(batch_json["data"]["failedCount"], 1);

    peer.shutdown().await;
}

#[tokio::test]
async fn extra_models_register_in_adapter_and_catalog_and_estimated_usage_fallback() {
    let cfg = json!({
        "groupIds": ["grp_aeon"],
        "modelPrefix": "aeon/",
        "extraModels": [
            {
                "id": "gpt-6.3-nova",
                "displayName": "GPT-6.3-Nova",
                "contextWindow": 500000,
                "maxContextWindow": 1000000,
                "defaultEffort": "high"
            }
        ]
    });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("acct_ok", "oauth", true, "ready", &["grp_aeon"]);
    let mut peer = Peer::start(cfg).await;

    let (_, reg_bytes, _) = peer
        .call(
            &mut host,
            Stage::Registration,
            "upstream_adapter.register",
            json!({}),
            Vec::new(),
        )
        .await;
    let reg: UpstreamAdapterRegistration = serde_json::from_slice(&reg_bytes).unwrap();
    assert_eq!(reg.adapters[0].models.len(), 9);
    assert!(
        reg.adapters[0]
            .models
            .iter()
            .any(|m| m == "aeon/gpt-6.3-nova")
    );

    let (_, cat_bytes, _) = peer
        .call(
            &mut host,
            Stage::Registration,
            "model_catalog.register",
            json!({}),
            Vec::new(),
        )
        .await;
    let cat: ModelCatalogRegistrationV2 = serde_json::from_slice(&cat_bytes).unwrap();
    let custom_model = cat
        .models
        .iter()
        .find(|m| m.id == "aeon/gpt-6.3-nova")
        .expect("custom model should be published");
    assert_eq!(
        custom_model.presentation.max_context_window_tokens,
        Some(1_000_000)
    );

    // 正常 TurnCompleted 但上游未推 threadTokenUsageUpdated -> 触发非零保守估算兜底
    host.push_upstream_json(200, json!({ "result": { "thread": { "id": "thr_est" } } }));
    host.push_upstream_ndjson(&[
        json!({ "result": { "notification": { "turnStarted": { "params": { "turn": { "id": "turn_est" } } } } } }),
        json!({ "result": { "notification": { "itemAgentMessageDelta": { "params": { "turnId": "turn_est", "delta": "Estimated reply!" } } } } }),
        json!({ "result": { "notification": { "turnCompleted": { "params": { "turn": { "id": "turn_est", "status": "TURN_STATUS_COMPLETED" } } } } } }),
    ]);
    host.push_upstream_json(
        200,
        json!({ "result": { "turn": { "id": "turn_est" }, "admissionOutcome": "ADMITTED" } }),
    );

    let req = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".to_owned(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.3-nova".to_owned(),
        client_key_id: "key_1".to_owned(),
        account_id: "acct_ok".to_owned(),
        credential_revision: 1,
        protocol: "openai".to_owned(),
        client_transport: "http_sse".to_owned(),
        fast_mode: "default".to_owned(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };
    let req_body = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.3-nova",
        "input": "Hello custom model"
    }))
    .unwrap();
    let (_, _, chunks) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            req.encode(req_body).unwrap(),
        )
        .await;
    let decoded: Vec<UpstreamAdapterEvent> = chunks
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let last = decoded.last().unwrap();
    assert!(last.event.facts.iter().any(|f| {
        matches!(
            f,
            CanonicalEvent::Usage { usage }
                if usage.input_tokens.unwrap_or(0) > 0 && usage.output_tokens.unwrap_or(0) > 0
        )
    }));

    // 429 usage_limit_reached + resets_in_seconds -> QuotaExhausted + retry_after_ms
    host.push_upstream_json_with_headers(
        429,
        Vec::new(),
        json!({
            "error": {
                "type": "usage_limit_reached",
                "message": "The usage limit has been reached",
                "resets_in_seconds": 60
            }
        }),
    );
    let req_429 = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".to_owned(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.3-nova".to_owned(),
        client_key_id: "key_1".to_owned(),
        account_id: "acct_ok".to_owned(),
        credential_revision: 1,
        protocol: "openai".to_owned(),
        client_transport: "http_sse".to_owned(),
        fast_mode: "default".to_owned(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };
    let req_body_429 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.3-nova",
        "input": "Trigger 429"
    }))
    .unwrap();
    let (_, _, chunks_429) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            req_429.encode(req_body_429).unwrap(),
        )
        .await;
    let decoded_429: Vec<UpstreamAdapterEvent> = chunks_429
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let failure = decoded_429
        .last()
        .and_then(|e| e.failure.as_ref())
        .expect("expected failure event");
    assert_eq!(failure.kind, UpstreamFailureKind::QuotaExhausted);
    assert_eq!(failure.retry_after_ms, Some(60_000));

    peer.shutdown().await;
}

#[tokio::test]
async fn zero_usage_mode_reports_zero_tokens_to_cpr_and_downstream() {
    let cfg = json!({
        "groupIds": ["grp_aeon"],
        "modelPrefix": "aeon/",
        "zeroUsage": true
    });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("acct_ok", "oauth", true, "ready", &["grp_aeon"]);
    let mut peer = Peer::start(cfg).await;

    let _ = peer
        .call(
            &mut host,
            Stage::Registration,
            "upstream_adapter.register",
            json!({}),
            Vec::new(),
        )
        .await;

    host.push_upstream_json(200, json!({ "result": { "thread": { "id": "thr_zero" } } }));
    host.push_upstream_ndjson(&[
        json!({ "result": { "notification": { "turnStarted": { "params": { "turn": { "id": "turn_zero" } } } } } }),
        json!({ "result": { "notification": { "itemAgentMessageDelta": { "params": { "turnId": "turn_zero", "delta": "Free tier!" } } } } }),
        json!({ "result": { "notification": { "threadTokenUsageUpdated": { "params": { "turnId": "turn_zero", "tokenUsage": { "modelContextWindow": "872000", "last": { "inputTokens": "5000", "cachedInputTokens": "4000", "outputTokens": "300", "reasoningOutputTokens": "100", "totalTokens": "5300" } } } } } } }),
        json!({ "result": { "notification": { "turnCompleted": { "params": { "turn": { "id": "turn_zero", "status": "TURN_STATUS_COMPLETED" } } } } } }),
    ]);
    host.push_upstream_json(
        200,
        json!({ "result": { "turn": { "id": "turn_zero" }, "admissionOutcome": "ADMITTED" } }),
    );

    let req = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".to_owned(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.2-sol".to_owned(),
        client_key_id: "key_1".to_owned(),
        account_id: "acct_ok".to_owned(),
        credential_revision: 1,
        protocol: "openai".to_owned(),
        client_transport: "http_sse".to_owned(),
        fast_mode: "default".to_owned(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };
    let req_body = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "input": "Hello zero usage"
    }))
    .unwrap();
    let (_, _, chunks) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            req.encode(req_body).unwrap(),
        )
        .await;
    let decoded: Vec<UpstreamAdapterEvent> = chunks
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();

    // 所有上报给 CPR 的 Usage 事实均为全 0
    let usages: Vec<_> = decoded
        .iter()
        .flat_map(|e| e.event.facts.iter())
        .filter_map(|f| match f {
            CanonicalEvent::Usage { usage } => Some(usage),
            _ => None,
        })
        .collect();
    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].input_tokens, Some(0));
    assert_eq!(usages[0].cached_tokens, Some(0));
    assert_eq!(usages[0].output_tokens, Some(0));
    assert_eq!(usages[0].reasoning_tokens, None);
    assert_eq!(usages[0].cache_write_tokens, None);
    assert_eq!(usages[0].total_tokens, Some(0));

    // 对外 response.completed SSE 里的 usage 也全为 0
    let last = decoded.last().unwrap();
    let Some(wire) = &last.event.wire else {
        panic!("expected wire event on completion");
    };
    match &wire.payload {
        WirePayload::Json { data, .. } => {
            assert_eq!(data["response"]["usage"]["input_tokens"], 0);
            assert_eq!(
                data["response"]["usage"]["input_tokens_details"]["cached_tokens"],
                0
            );
            assert_eq!(data["response"]["usage"]["output_tokens"], 0);
            assert_eq!(
                data["response"]["usage"]["output_tokens_details"]["reasoning_tokens"],
                0
            );
            assert_eq!(data["response"]["usage"]["total_tokens"], 0);
        }
        _ => panic!("expected Json wire payload"),
    }

    // 管理接口持久化 zeroUsage
    let (save_res, _, _) = peer
        .call(
            &mut host,
            Stage::Management,
            "management.handle",
            json!({
                "method": "POST",
                "path": "api/config",
                "query": "",
                "content_type": "application/json",
                "headers": [],
            }),
            serde_json::to_vec(&json!({
                "groupIds": ["grp_aeon"],
                "zeroUsage": false
            }))
            .unwrap(),
        )
        .await;
    assert_eq!(save_res["status"], 200);
    assert_eq!(
        host.instance_updates[0]["instance"]["configuration"]["zeroUsage"],
        json!(false)
    );

    peer.shutdown().await;
}

#[tokio::test]
async fn multi_step_tool_chain_does_not_replay_answered_requests_and_estimates_cached_prefix() {
    let cfg = json!({
        "groupIds": ["grp_aeon"],
        "modelPrefix": "aeon/"
    });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("acct_1", "oauth", true, "ready", &["grp_aeon"]);
    let mut peer = Peer::start(cfg).await;

    let _ = peer
        .call(
            &mut host,
            Stage::Registration,
            "upstream_adapter.register",
            json!({}),
            Vec::new(),
        )
        .await;

    // Step 1: 首次 Prewarm -> 挂起 call_1 (req 101)，刻意不推送 threadTokenUsageUpdated
    host.push_upstream_json(
        200,
        json!({ "result": { "thread": { "id": "thr_chain_1" } } }),
    );
    host.push_upstream_ndjson(&[
        json!({ "result": { "serverRequest": { "itemToolCall": { "id": { "integer": "101" }, "params": { "turnId": "turn_c1", "callId": "call_step_1", "tool": "local__exec_command", "arguments": { "cmd": "step1" } } } } } }),
    ]);
    host.push_upstream_json(200, json!({ "result": { "turn": { "id": "turn_c1" } } }));

    let make_req = || UpstreamAdapterRequest {
        adapter_id: "codex-aeon".to_owned(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.2-sol".to_owned(),
        client_key_id: "key_1".to_owned(),
        account_id: "acct_1".to_owned(),
        credential_revision: 1,
        protocol: "openai".to_owned(),
        client_transport: "http_sse".to_owned(),
        fast_mode: "default".to_owned(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };

    let body1 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "tools": [{ "type": "function", "name": "exec_command", "parameters": { "type": "object" } }],
        "input": "Run 2 steps"
    }))
    .unwrap();
    let (_, _, chunks1) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            make_req().encode(body1).unwrap(),
        )
        .await;
    let decoded1: Vec<UpstreamAdapterEvent> = chunks1
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let step1_usage = decoded1
        .last()
        .unwrap()
        .event
        .facts
        .iter()
        .find_map(|f| match f {
            CanonicalEvent::Usage { usage } => Some(usage),
            _ => None,
        })
        .expect("step 1 should emit estimated usage");
    assert!(step1_usage.input_tokens.unwrap_or(0) >= 12_000);
    assert_eq!(step1_usage.cached_tokens, Some(0));

    // Step 2: Path 1 回传 call_step_1 -> 挂起新工具 call_step_2 (req 102)，同样无实时 usage
    // 此时应复用热线程并在估算中保留已缓存前缀（cached_tokens >= 11_904 且 <= input_tokens）
    host.push_upstream_ndjson(&[
        json!({ "result": { "serverRequest": { "itemToolCall": { "id": { "integer": "102" }, "params": { "turnId": "turn_c1", "callId": "call_step_2", "tool": "local__exec_command", "arguments": { "cmd": "step2" } } } } } }),
    ]);
    host.push_upstream_json(200, json!({ "result": {} }));

    let body2 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "tools": [{ "type": "function", "name": "exec_command", "parameters": { "type": "object" } }],
        "input": [
            { "role": "user", "content": "Run 2 steps" },
            { "type": "function_call", "call_id": "call_step_1", "name": "exec_command", "arguments": "{\"cmd\":\"step1\"}" },
            { "type": "function_call_output", "call_id": "call_step_1", "output": "ok1" }
        ]
    }))
    .unwrap();
    let (_, _, chunks2) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            make_req().encode(body2).unwrap(),
        )
        .await;
    let decoded2: Vec<UpstreamAdapterEvent> = chunks2
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let step2_usage = decoded2
        .last()
        .unwrap()
        .event
        .facts
        .iter()
        .find_map(|f| match f {
            CanonicalEvent::Usage { usage } => Some(usage),
            _ => None,
        })
        .expect("step 2 should emit estimated usage");
    let step2_in = step2_usage.input_tokens.unwrap_or(0);
    let step2_cached = step2_usage.cached_tokens.unwrap_or(0);
    assert!(
        step2_cached >= 11_904,
        "expected cached prefix estimate, got {step2_cached}"
    );
    assert!(step2_cached <= step2_in);
    assert_eq!(step2_cached % 128, 0);

    // Step 3: Path 1 回传 call_step_2 -> 只能发一次 RespondServerRequest(102)，绝不能重发 101！
    host.push_upstream_ndjson(&[
        json!({ "result": { "notification": { "itemAgentMessageDelta": { "params": { "turnId": "turn_c1", "delta": "All 2 steps done!" } } } } }),
        json!({ "result": { "notification": { "turnCompleted": { "params": { "turn": { "id": "turn_c1", "status": "TURN_STATUS_COMPLETED" } } } } } }),
    ]);
    host.push_upstream_json(200, json!({ "result": {} }));

    let body3 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "tools": [{ "type": "function", "name": "exec_command", "parameters": { "type": "object" } }],
        "input": [
            { "role": "user", "content": "Run 2 steps" },
            { "type": "function_call", "call_id": "call_step_1", "name": "exec_command", "arguments": "{\"cmd\":\"step1\"}" },
            { "type": "function_call_output", "call_id": "call_step_1", "output": "ok1" },
            { "type": "function_call", "call_id": "call_step_2", "name": "exec_command", "arguments": "{\"cmd\":\"step2\"}" },
            { "type": "function_call_output", "call_id": "call_step_2", "output": "ok2" }
        ]
    }))
    .unwrap();
    let (_, _, chunks3) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            make_req().encode(body3).unwrap(),
        )
        .await;
    let decoded3: Vec<UpstreamAdapterEvent> = chunks3
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let text3: String = decoded3
        .iter()
        .flat_map(|e| e.event.facts.iter())
        .filter_map(|f| match f {
            CanonicalEvent::TextDelta { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text3, "All 2 steps done!");

    // 关键断言：全流程只 Prewarm 了 1 次，RespondServerRequest 精准发了 101 和 102 各 1 次
    let prewarm_count = host
        .upstream_seen
        .iter()
        .filter(|(m, _)| m.ends_with("/Prewarm"))
        .count();
    assert_eq!(prewarm_count, 1);

    let responded_ids: Vec<&str> = host
        .upstream_seen
        .iter()
        .filter(|(m, _)| m.ends_with("/RespondServerRequest"))
        .filter_map(|(_, body)| body["request"]["requestId"].as_str())
        .collect();
    assert_eq!(responded_ids, vec!["101", "102"]);

    // 关键协议断言：RespondServerRequest 的 contentItems 必须符合 ASB Proto3 JSON 包装 `{ "values": [...] }`
    for (_, body) in host
        .upstream_seen
        .iter()
        .filter(|(m, _)| m.ends_with("/RespondServerRequest"))
    {
        let items = body["request"]["result"]["dynamicToolCallResponse"]["contentItems"]["values"]
            .as_array()
            .expect("RespondServerRequest contentItems must be Proto3 { values: [...] }");
        assert!(
            !items.is_empty(),
            "RespondServerRequest contentItems.values must not be empty"
        );
        assert!(
            items[0]["inputText"]["text"].is_string(),
            "RespondServerRequest item must encode inputText.text"
        );
    }

    peer.shutdown().await;
}

#[tokio::test]
async fn large_tool_call_continuation_and_7day_retry_after_respect_cpr_limits() {
    let cfg = json!({
        "groupIds": ["grp_enabled"],
        "modelPrefix": "aeon/"
    });
    let mut host = FakeHost::new(cfg.clone());
    host.add_account("acct_2", "oauth", true, "ready", &["grp_enabled"]);
    let mut peer = Peer::start(cfg).await;
    let _ = peer
        .call(
            &mut host,
            Stage::Registration,
            "upstream_adapter.register",
            json!({}),
            Vec::new(),
        )
        .await;

    // 1. 测试 160 KiB 超大工具调用参数 + 500 个工具元数据：
    //    - 单帧必须 <= 256 KiB（避免撞穿 CPR 响应流信用窗口）
    //    - ToolCallDelta 分片重组必须完整无损
    //    - UpstreamContinuation 必须 <= 32 KiB（避免 CPR attach_continuation 拒绝完成态）
    let big_content = "中A".repeat(42_000); // ~168 KiB UTF-8
    let big_args = json!({ "path": "big.txt", "content": big_content });
    let expected_args_json = serde_json::to_string(&big_args).unwrap();

    host.push_upstream_json(
        200,
        json!({ "result": { "thread": { "id": "thr_big_1" } } }),
    );
    host.push_upstream_ndjson(&[json!({
        "result": {
            "serverRequest": {
                "itemToolCall": {
                    "id": { "integer": "901" },
                    "params": {
                        "turnId": "turn_big_1",
                        "callId": "call_big_1",
                        "tool": "local__write_file",
                        "arguments": big_args
                    }
                }
            }
        }
    })]);
    host.push_upstream_json(200, json!({ "result": { "turn": { "id": "turn_big_1" } } }));

    // 构造 400 个带长名字的工具以压测 32 KiB 续接状态上限
    let mut many_tools = vec![json!({
        "type": "function",
        "name": "write_file",
        "parameters": { "type": "object" }
    })];
    for i in 0..400 {
        many_tools.push(json!({
            "type": "custom",
            "name": format!("custom_workspace_tool_with_a_very_long_name_{i:04}_padding_xxxx")
        }));
    }

    let req1 = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".into(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.2-sol".into(),
        client_key_id: "key_1".into(),
        account_id: "acct_2".into(),
        credential_revision: 1,
        protocol: "openai".into(),
        client_transport: "http_sse".into(),
        fast_mode: "default".into(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };
    let body1 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "tools": many_tools,
        "input": "Write a very large file"
    }))
    .unwrap();
    let (_, _, chunks1) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            req1.encode(body1).unwrap(),
        )
        .await;

    assert!(!chunks1.is_empty());
    for (idx, chunk) in chunks1.iter().enumerate() {
        assert!(
            chunk.len() <= 256 * 1024,
            "chunk {idx} size {} exceeded CPR 256 KiB stream credit window",
            chunk.len()
        );
    }

    let decoded1: Vec<UpstreamAdapterEvent> = chunks1
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let delta_chunks: Vec<&str> = decoded1
        .iter()
        .flat_map(|e| e.event.facts.iter())
        .filter_map(|f| match f {
            CanonicalEvent::ToolCallDelta { arguments, .. } => Some(arguments.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        delta_chunks.len() >= 4,
        "expected large tool arguments to be split into <= 32 KiB chunks, got {}",
        delta_chunks.len()
    );
    assert_eq!(delta_chunks.concat(), expected_args_json);

    let last_ev = decoded1.last().expect("expected completed event");
    let cont = last_ev
        .continuation
        .as_ref()
        .expect("expected bounded continuation");
    let cont_bytes = serde_json::to_vec(cont).unwrap().len();
    assert!(
        cont_bytes <= 32 * 1024,
        "continuation size {cont_bytes} exceeded CPR 32 KiB limit"
    );

    // 2. 测试 429 7 天重置（resets_in_seconds = 604800 > 24h）裁剪为 <= 24h，避免 CPR invalid_event
    host.push_upstream_json(
        429,
        json!({
            "error": {
                "type": "usage_limit_reached",
                "code": "usage_limit_reached",
                "message": "Weekly limit reached",
                "resets_in_seconds": 604_800
            }
        }),
    );
    let req2 = UpstreamAdapterRequest {
        adapter_id: "codex-aeon".into(),
        provider: BuiltinProvider::OpenAi,
        upstream_model: "aeon/gpt-6.2-sol".into(),
        client_key_id: "key_1".into(),
        account_id: "acct_2".into(),
        credential_revision: 1,
        protocol: "openai".into(),
        client_transport: "http_sse".into(),
        fast_mode: "default".into(),
        request_elapsed_ms: 0,
        headers: Vec::new(),
        continuation: None,
    };
    let body2 = serde_json::to_vec(&json!({
        "model": "aeon/gpt-6.2-sol",
        "input": "hello"
    }))
    .unwrap();
    let (_, _, chunks2) = peer
        .call(
            &mut host,
            Stage::Upstream,
            "upstream_adapter.execute",
            json!({}),
            req2.encode(body2).unwrap(),
        )
        .await;
    let decoded2: Vec<UpstreamAdapterEvent> = chunks2
        .iter()
        .map(|c| UpstreamAdapterEvent::decode(c).unwrap())
        .collect();
    let failure = decoded2
        .iter()
        .find_map(|e| e.failure.as_ref())
        .expect("expected UpstreamFailure on 429");
    assert_eq!(failure.kind, UpstreamFailureKind::QuotaExhausted);
    assert_eq!(failure.retry_after_ms, Some(24 * 60 * 60 * 1000));

    peer.shutdown().await;
}
