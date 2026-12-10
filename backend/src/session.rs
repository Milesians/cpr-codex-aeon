//! 进程内会话管理：工具调用挂起线程、多轮对话线程复用、Standby 预热池与 403 降级标记

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

const PENDING_TTL: Duration = Duration::from_secs(10 * 60);
const CONV_TTL: Duration = Duration::from_secs(15 * 60);
const STANDBY_TTL: Duration = Duration::from_secs(4 * 60);
const MAX_CONV_THREADS: usize = 200;
const MAX_STANDBY_THREADS: usize = 32;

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
pub struct StandbyThread {
    pub account_id: String,
    pub thread_id: String,
    pub applied_service_tier: Option<String>,
    pub created_at: Instant,
}

#[derive(Default)]
struct Inner {
    /// `thread_id -> PendingTurn`
    pending_turns: HashMap<String, PendingTurn>,
    /// `account_id\0call_id -> thread_id`
    pending_by_account_call: HashMap<String, String>,
    /// `account_id\0prefix_hash -> ConvThreadEntry`
    conv_threads: HashMap<String, ConvThreadEntry>,
    /// `account_id\0config_fingerprint -> StandbyThread`（可选 Standby 预热池）
    standby_threads: HashMap<String, StandbyThread>,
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
        let mut inner = self.lock();
        inner.relaxed_accounts.insert(account_id.to_owned());
        // 该账号切入 relaxed sandbox 后，淘汰此前按非 relaxed 预热的备用线程
        inner
            .standby_threads
            .retain(|_, v| v.account_id != account_id);
    }

    pub fn has_standby_thread(&self, account_id: &str, config_fingerprint: &str) -> bool {
        if config_fingerprint.is_empty() {
            return false;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        let key = Self::acct_key(account_id, config_fingerprint);
        inner.standby_threads.contains_key(&key)
    }

    pub fn take_standby_thread(
        &self,
        account_id: &str,
        config_fingerprint: &str,
    ) -> Option<StandbyThread> {
        if config_fingerprint.is_empty() {
            return None;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        let key = Self::acct_key(account_id, config_fingerprint);
        inner.standby_threads.remove(&key)
    }

    pub fn put_standby_thread(
        &self,
        account_id: &str,
        config_fingerprint: &str,
        thread_id: String,
        applied_service_tier: Option<String>,
    ) {
        if config_fingerprint.is_empty() || thread_id.is_empty() {
            return;
        }
        let mut inner = self.lock();
        let now = Instant::now();
        prune_inner(&mut inner, now);
        let key = Self::acct_key(account_id, config_fingerprint);
        inner.standby_threads.insert(
            key,
            StandbyThread {
                account_id: account_id.to_owned(),
                thread_id,
                applied_service_tier,
                created_at: now,
            },
        );
        prune_standby_cap(&mut inner);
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
        // 同步将此前在本地克隆中已回传的旧工具调用标记为 answered，防止下一轮 Path 1 重复回传同一 request_id
        for existing in &mut entry.calls {
            if !existing.answered && entry.answered_request_ids.contains(&existing.request_id) {
                existing.answered = true;
            }
        }
        let answered_cids: Vec<String> = entry
            .calls
            .iter()
            .filter(|c| c.answered)
            .map(|c| c.call_id.clone())
            .collect();

        let mut new_call_ids = Vec::with_capacity(calls.len());
        for c in calls {
            new_call_ids.push(c.call_id.clone());
            if let Some(existing) = entry.calls.iter_mut().find(|x| x.call_id == c.call_id) {
                *existing = c;
            } else {
                entry.calls.push(c);
            }
        }
        for old_cid in answered_cids {
            if !new_call_ids.iter().any(|nc| nc == &old_cid) {
                let key = Self::acct_key(account_id, &old_cid);
                if inner.pending_by_account_call.get(&key).map(String::as_str) == Some(thread_id) {
                    inner.pending_by_account_call.remove(&key);
                }
            }
        }
        for cid in new_call_ids {
            inner
                .pending_by_account_call
                .insert(Self::acct_key(account_id, &cid), thread_id.to_owned());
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
        .conv_threads
        .retain(|_, v| v.in_flight || now.duration_since(v.updated_at) <= CONV_TTL);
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
        .standby_threads
        .retain(|_, v| now.duration_since(v.created_at) <= STANDBY_TTL);
    prune_standby_cap(inner);
}

fn prune_standby_cap(inner: &mut Inner) {
    if inner.standby_threads.len() > MAX_STANDBY_THREADS {
        let mut keys: Vec<(String, Instant)> = inner
            .standby_threads
            .iter()
            .map(|(k, v)| (k.clone(), v.created_at))
            .collect();
        keys.sort_by_key(|(_, ts)| *ts);
        let to_drop = inner
            .standby_threads
            .len()
            .saturating_sub(MAX_STANDBY_THREADS);
        for (k, _) in keys.into_iter().take(to_drop) {
            inner.standby_threads.remove(&k);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standby_pool_put_take_and_relaxed_purge() {
        let sm = SessionManager::new();
        assert!(!sm.has_standby_thread("acct_1", "fp_a"));
        sm.put_standby_thread(
            "acct_1",
            "fp_a",
            "thr_warm_1".to_owned(),
            Some("fast".to_owned()),
        );
        sm.put_standby_thread("acct_2", "fp_a", "thr_warm_2".to_owned(), None);
        assert!(sm.has_standby_thread("acct_1", "fp_a"));

        let taken = sm.take_standby_thread("acct_1", "fp_a").unwrap();
        assert_eq!(taken.thread_id, "thr_warm_1");
        assert_eq!(taken.applied_service_tier.as_deref(), Some("fast"));
        assert!(!sm.has_standby_thread("acct_1", "fp_a"));

        sm.put_standby_thread("acct_1", "fp_b", "thr_warm_3".to_owned(), None);
        sm.mark_relaxed_account("acct_1");
        assert!(sm.is_relaxed_account("acct_1"));
        assert!(!sm.has_standby_thread("acct_1", "fp_b"));
        assert!(sm.has_standby_thread("acct_2", "fp_a"));
    }
}
