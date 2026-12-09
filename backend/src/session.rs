//! 进程内会话管理：工具调用挂起线程、多轮对话线程复用、403 降级标记与调度亲和提示

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

const PENDING_TTL: Duration = Duration::from_secs(10 * 60);
const CONV_TTL: Duration = Duration::from_secs(15 * 60);
const HINT_TTL: Duration = Duration::from_secs(60);
const MAX_CONV_THREADS: usize = 200;
const MAX_REQUEST_HINTS: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolMeta {
    pub original_name: String,
    pub original_namespace: String,
    /// `"function"` 或 `"custom"`
    pub kind: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AeonUsage {
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub cache_write_input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_output_tokens: u64,
    pub total_tokens: u64,
    #[serde(default)]
    pub estimated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingCallEntry {
    pub call_id: String,
    pub request_id: String,
    pub name: String,
    pub answered: bool,
}

#[derive(Debug, Clone)]
pub struct PendingTurn {
    pub account_id: String,
    pub thread_id: String,
    pub turn_id: String,
    pub model: String,
    pub applied_service_tier: Option<String>,
    pub calls: Vec<PendingCallEntry>,
    pub answered_request_ids: HashSet<String>,
    pub tool_meta_map: HashMap<String, ToolMeta>,
    pub last_usage: Option<AeonUsage>,
    pub in_flight: bool,
    pub updated_at: Instant,
}

#[derive(Debug, Clone)]
pub struct ConvThreadEntry {
    pub account_id: String,
    pub thread_id: String,
    pub model: String,
    pub applied_service_tier: Option<String>,
    pub last_usage: Option<AeonUsage>,
    pub in_flight: bool,
    pub updated_at: Instant,
}

#[derive(Debug, Clone)]
struct RequestAccountHint {
    account_id: String,
    created_at: Instant,
}

#[derive(Default)]
struct Inner {
    /// `thread_id -> PendingTurn`
    pending_turns: HashMap<String, PendingTurn>,
    /// `account_id\0call_id -> thread_id`
    pending_by_account_call: HashMap<String, String>,
    /// `call_id -> account_id`（用于 `request` 中间件与 `scheduler` 跨轮精准选回原账号）
    call_id_to_account: HashMap<String, (String, Instant)>,
    /// `account_id\0prefix_hash -> ConvThreadEntry`
    conv_threads: HashMap<String, ConvThreadEntry>,
    /// `prefix_hash -> account_id`（用于无状态多轮请求尽量亲和到同一账号）
    prefix_to_account: HashMap<String, (String, Instant)>,
    /// `request_id -> preferred account_id`（request middleware 写入，scheduler 消费）
    request_hints: HashMap<String, RequestAccountHint>,
    /// 遇到 Workspace 策略 403 需要省略 sandbox/approvalPolicy 的账号集合
    relaxed_accounts: HashSet<String>,
    /// 从 `threadTokenUsageUpdated` 观测到的模型上下文窗口
    observed_context_windows: HashMap<String, u64>,
}

pub struct SessionManager {
    inner: Mutex<Inner>,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn acct_key(account_id: &str, key: &str) -> String {
        format!("{account_id}\0{key}")
    }

    pub fn is_relaxed_account(&self, account_id: &str) -> bool {
        self.lock().relaxed_accounts.contains(account_id)
    }

    pub fn mark_relaxed_account(&self, account_id: &str) {
        self.lock().relaxed_accounts.insert(account_id.to_owned());
    }

    pub fn record_context_window(&self, model: &str, tokens: u64) {
        if tokens == 0 || model.trim().is_empty() {
            return;
        }
        self.lock()
            .observed_context_windows
            .insert(model.trim().to_ascii_lowercase(), tokens);
    }

    pub fn observed_context_window(&self, model: &str) -> Option<u64> {
        self.lock()
            .observed_context_windows
            .get(&model.trim().to_ascii_lowercase())
            .copied()
    }

    /// 由 `request` 中间件记录：某个 `request_id` 携带的工具 `call_id` 属于哪个账号
    pub fn record_request_hint_from_call_ids(&self, request_id: &str, call_ids: &[String]) {
        if request_id.is_empty() || call_ids.is_empty() {
            return;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        for cid in call_ids.iter().rev() {
            if let Some((acct, ts)) = inner.call_id_to_account.get(cid)
                && now.duration_since(*ts) <= PENDING_TTL
            {
                let acct = acct.clone();
                inner.request_hints.insert(
                    request_id.to_owned(),
                    RequestAccountHint {
                        account_id: acct,
                        created_at: now,
                    },
                );
                return;
            }
        }
    }

    /// 由 `scheduler` 读取某次请求是否需要亲和到原账号
    pub fn take_request_hint(&self, request_id: &str) -> Option<String> {
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        inner
            .request_hints
            .get(request_id)
            .filter(|h| now.duration_since(h.created_at) <= HINT_TTL)
            .map(|h| h.account_id.clone())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_pending_tool_calls(
        &self,
        account_id: &str,
        thread_id: &str,
        turn_id: &str,
        model: &str,
        applied_service_tier: Option<String>,
        calls: Vec<PendingCallEntry>,
        answered_request_ids: HashSet<String>,
        tool_meta_map: HashMap<String, ToolMeta>,
        last_usage: Option<AeonUsage>,
    ) {
        if thread_id.is_empty() || calls.is_empty() {
            return;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);

        let entry = inner
            .pending_turns
            .entry(thread_id.to_owned())
            .or_insert_with(|| PendingTurn {
                account_id: account_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                model: model.to_owned(),
                applied_service_tier: applied_service_tier.clone(),
                calls: Vec::new(),
                answered_request_ids: HashSet::new(),
                tool_meta_map: HashMap::new(),
                last_usage: None,
                in_flight: false,
                updated_at: now,
            });
        if !turn_id.is_empty() {
            entry.turn_id = turn_id.to_owned();
        }
        if !model.is_empty() {
            entry.model = model.to_owned();
        }
        if applied_service_tier.is_some() {
            entry.applied_service_tier = applied_service_tier;
        }
        if !tool_meta_map.is_empty() {
            entry.tool_meta_map = tool_meta_map;
        }
        if let Some(u) = last_usage
            && (u.input_tokens > 0 || u.output_tokens > 0)
        {
            entry.last_usage = Some(u);
        }
        entry.in_flight = false;
        entry.updated_at = now;
        entry.answered_request_ids.extend(answered_request_ids);

        let mut new_call_ids = Vec::with_capacity(calls.len());
        for c in calls {
            new_call_ids.push(c.call_id.clone());
            if let Some(existing) = entry.calls.iter_mut().find(|x| x.call_id == c.call_id) {
                *existing = c;
            } else {
                entry.calls.push(c);
            }
        }
        for cid in new_call_ids {
            inner
                .pending_by_account_call
                .insert(Self::acct_key(account_id, &cid), thread_id.to_owned());
            inner
                .call_id_to_account
                .insert(cid, (account_id.to_owned(), now));
        }
    }

    pub fn checkout_pending_turn(
        &self,
        account_id: &str,
        call_ids: &[String],
    ) -> Option<PendingTurn> {
        if call_ids.is_empty() {
            return None;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        for cid in call_ids.iter().rev() {
            let key = Self::acct_key(account_id, cid);
            let Some(tid) = inner.pending_by_account_call.get(&key).cloned() else {
                continue;
            };
            let Some(pending) = inner.pending_turns.get_mut(&tid) else {
                continue;
            };
            if pending.in_flight || pending.account_id != account_id {
                continue;
            }
            if pending
                .calls
                .iter()
                .any(|c| c.call_id == *cid && !c.answered)
            {
                pending.in_flight = true;
                pending.updated_at = now;
                return Some(pending.clone());
            }
        }
        None
    }

    pub fn clear_pending_turn(&self, thread_id: &str) {
        let mut inner = self.lock();
        if let Some(pending) = inner.pending_turns.remove(thread_id) {
            for c in &pending.calls {
                let key = Self::acct_key(&pending.account_id, &c.call_id);
                if inner.pending_by_account_call.get(&key).map(String::as_str) == Some(thread_id) {
                    inner.pending_by_account_call.remove(&key);
                }
            }
        }
    }

    pub fn checkout_conversation_thread(
        &self,
        account_id: &str,
        prefix_hash: &str,
    ) -> Option<ConvThreadEntry> {
        if prefix_hash.is_empty() {
            return None;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        let key = Self::acct_key(account_id, prefix_hash);
        let entry = inner.conv_threads.get_mut(&key)?;
        if entry.in_flight || entry.account_id != account_id {
            return None;
        }
        entry.in_flight = true;
        entry.updated_at = now;
        Some(entry.clone())
    }

    pub fn save_conversation_thread(
        &self,
        account_id: &str,
        prefix_hash: &str,
        thread_id: &str,
        model: &str,
        applied_service_tier: Option<String>,
        last_usage: Option<AeonUsage>,
    ) {
        if prefix_hash.is_empty() || thread_id.is_empty() {
            return;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        let key = Self::acct_key(account_id, prefix_hash);
        inner.conv_threads.insert(
            key,
            ConvThreadEntry {
                account_id: account_id.to_owned(),
                thread_id: thread_id.to_owned(),
                model: model.to_owned(),
                applied_service_tier,
                last_usage,
                in_flight: false,
                updated_at: now,
            },
        );
        inner
            .prefix_to_account
            .insert(prefix_hash.to_owned(), (account_id.to_owned(), now));
    }

    pub fn release_conversation_thread(
        &self,
        account_id: &str,
        prefix_hash: &str,
        thread_id: &str,
        drop_entry: bool,
    ) {
        if prefix_hash.is_empty() {
            return;
        }
        let mut inner = self.lock();
        let key = Self::acct_key(account_id, prefix_hash);
        if drop_entry {
            if inner
                .conv_threads
                .get(&key)
                .is_some_and(|e| e.thread_id == thread_id)
            {
                inner.conv_threads.remove(&key);
            }
        } else if let Some(entry) = inner.conv_threads.get_mut(&key)
            && entry.thread_id == thread_id
        {
            entry.in_flight = false;
            entry.updated_at = Instant::now();
        }
    }
}

fn prune_inner(inner: &mut Inner, now: Instant) {
    let expired_tids: Vec<String> = inner
        .pending_turns
        .iter()
        .filter(|(_, p)| !p.in_flight && now.duration_since(p.updated_at) > PENDING_TTL)
        .map(|(k, _)| k.clone())
        .collect();
    for tid in expired_tids {
        if let Some(p) = inner.pending_turns.remove(&tid) {
            for c in &p.calls {
                inner
                    .pending_by_account_call
                    .remove(&SessionManager::acct_key(&p.account_id, &c.call_id));
            }
        }
    }
    inner
        .call_id_to_account
        .retain(|_, (_, ts)| now.duration_since(*ts) <= PENDING_TTL);
    inner
        .conv_threads
        .retain(|_, v| v.in_flight || now.duration_since(v.updated_at) <= CONV_TTL);
    inner
        .prefix_to_account
        .retain(|_, (_, ts)| now.duration_since(*ts) <= CONV_TTL);
    if inner.conv_threads.len() > MAX_CONV_THREADS {
        let mut idle: Vec<(String, Instant)> = inner
            .conv_threads
            .iter()
            .filter(|(_, v)| !v.in_flight)
            .map(|(k, v)| (k.clone(), v.updated_at))
            .collect();
        idle.sort_by_key(|(_, ts)| *ts);
        let to_drop = inner.conv_threads.len().saturating_sub(MAX_CONV_THREADS);
        for (k, _) in idle.into_iter().take(to_drop) {
            inner.conv_threads.remove(&k);
        }
    }
    inner
        .request_hints
        .retain(|_, h| now.duration_since(h.created_at) <= HINT_TTL);
    if inner.request_hints.len() > MAX_REQUEST_HINTS {
        let mut keys: Vec<(String, Instant)> = inner
            .request_hints
            .iter()
            .map(|(k, v)| (k.clone(), v.created_at))
            .collect();
        keys.sort_by_key(|(_, ts)| *ts);
        let to_drop = inner.request_hints.len().saturating_sub(MAX_REQUEST_HINTS);
        for (k, _) in keys.into_iter().take(to_drop) {
            inner.request_hints.remove(&k);
        }
    }
}
