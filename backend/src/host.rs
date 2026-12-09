//! 宿主回调封装：账号投影、账号凭据、基础事实、私有状态和日志

use std::collections::BTreeMap;

use gateway_plugin_sdk::{
    ErrorCode, PluginFault,
    call::{
        data::{AccountFacts, AccountFactsQuery},
        host::{
            AuthCredential, AuthGetRequest, AuthListRequest, AuthListResult, AuthRuntimeAccount,
            LogLevel, LogRequest, StateGetRequest, StateGetResult, StatePutRequest, StateRecord,
        },
    },
    client::{HostClient, SessionError},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

fn invalid_reply() -> PluginFault {
    PluginFault::new(ErrorCode::Fault, "宿主回调返回了无效响应")
}

async fn call(
    host: &HostClient,
    method: &str,
    params: Value,
    payload: Vec<u8>,
) -> Result<(Value, Vec<u8>), PluginFault> {
    let reply = host
        .call(method, params, payload)
        .await
        .map_err(SessionError::into_plugin_fault)?;
    Ok((reply.result, reply.payload))
}

async fn payload_call<I: Serialize, O: DeserializeOwned>(
    host: &HostClient,
    method: &str,
    input: &I,
) -> Result<O, PluginFault> {
    let body = serde_json::to_vec(input).map_err(|_| invalid_reply())?;
    let (_, payload) = call(host, method, json!({}), body).await?;
    serde_json::from_slice(&payload).map_err(|_| invalid_reply())
}

async fn metadata_call<I: Serialize, O: DeserializeOwned>(
    host: &HostClient,
    method: &str,
    input: &I,
) -> Result<O, PluginFault> {
    let params = serde_json::to_value(input).map_err(|_| invalid_reply())?;
    let (result, _) = call(host, method, params, Vec::new()).await?;
    serde_json::from_value(result).map_err(|_| invalid_reply())
}

/// 分页读取全部 OpenAI 账号的运行投影（含 `authentication_kind` / `credential_state` / `enabled`）
pub async fn openai_runtime_accounts(
    host: &HostClient,
) -> Result<Vec<AuthRuntimeAccount>, PluginFault> {
    let mut out = Vec::new();
    let mut cursor = None;
    loop {
        let page: AuthListResult = payload_call(
            host,
            "host.auth.list",
            &AuthListRequest {
                provider_id: Some("openai".to_owned()),
                cursor,
                limit: 200,
            },
        )
        .await?;
        out.extend(page.accounts);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(out),
        }
    }
}

/// 分页读取全部 OpenAI 账号的基础事实（含 `group_ids` / `name` / `email` / `enabled`）
pub async fn openai_account_facts(host: &HostClient) -> Result<Vec<AccountFacts>, PluginFault> {
    let mut out = Vec::new();
    let mut cursor = None;
    loop {
        let page = host
            .account_facts(AccountFactsQuery {
                provider_id: Some("openai".to_owned()),
                cursor,
                limit: 200,
            })
            .await?;
        out.extend(page.accounts);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(out),
        }
    }
}

/// 读取单个账号当前凭据（仅用于管理页实时探活，绝不写入日志或状态）
pub async fn account_credential(
    host: &HostClient,
    account_id: &str,
) -> Result<AuthCredential, PluginFault> {
    payload_call(
        host,
        "host.auth.get",
        &AuthGetRequest {
            account_id: account_id.to_owned(),
        },
    )
    .await
}

/// 读取插件私有状态记录
pub async fn state_get(
    host: &HostClient,
    namespace: &str,
    key: &str,
) -> Result<Option<StateRecord>, PluginFault> {
    let result: StateGetResult = metadata_call(
        host,
        "host.state.get",
        &StateGetRequest {
            namespace: namespace.to_owned(),
            key: key.to_owned(),
        },
    )
    .await?;
    Ok(result.record)
}

/// 写入（或覆盖）插件私有状态记录
pub async fn state_upsert(
    host: &HostClient,
    namespace: &str,
    key: &str,
    value: Value,
) -> Result<(), PluginFault> {
    let expected_version = state_get(host, namespace, key).await?.map(|r| r.version);
    let _: Value = metadata_call(
        host,
        "host.state.put",
        &StatePutRequest {
            namespace: namespace.to_owned(),
            key: key.to_owned(),
            expected_version,
            value,
        },
    )
    .await?;
    Ok(())
}

/// 写入脱敏宿主日志
pub async fn log(host: &HostClient, level: LogLevel, event: &str, fields: BTreeMap<String, Value>) {
    let req = LogRequest {
        event: event.to_owned(),
        level,
        fields,
    };
    if let Ok(params) = serde_json::to_value(req) {
        let _ = host.call("host.log", params, Vec::new()).await;
    }
}
