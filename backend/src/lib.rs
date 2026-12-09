//! CPR 插件“Codex Aeon 上游适配器”（`milesians.cpr-codex-aeon`）
//!
//! 按 CPR 账号分组为 OpenAI OAuth 账号开启 Codex Cloud `aeon_child` 上游链路，
//! 原生发布 8 个 Aeon 模型目录，复利用宿主选号、OAuth 自动刷新、代理出口、限额与计费。

pub mod admin;
pub mod aeon;
pub mod config;
pub mod groups;
pub mod host;
pub mod maintenance;
pub mod management;
pub mod models;
pub mod session;
pub mod translator;
pub mod upstream;

use std::sync::Arc;

use gateway_plugin_sdk::{
    CallBudgets, Manifest, ManifestError, Stage,
    client::{
        AuthorError, ComposedPlugin, Empty, PluginBuilder, PluginSession, SessionConfig,
        SessionError, TypedReply, methods,
    },
};

use crate::config::PluginConfig;
use crate::models::PLUGIN_ID;
use crate::upstream::AeonRuntime;

const MANIFEST: &[u8] = include_bytes!("../../plugin.json");

/// 打包器和运行注册共用的作者清单
///
/// # Errors
/// 清单无效时返回错误
pub fn manifest() -> Result<Manifest, ManifestError> {
    Manifest::from_author_slice(MANIFEST)
}

/// 组装插件处理器
///
/// # Errors
/// 清单与处理器不一致时返回错误
pub fn build_plugin(
    instance_id: String,
    config: PluginConfig,
) -> Result<ComposedPlugin, AuthorError> {
    let runtime = Arc::new(AeonRuntime::new(instance_id, config));

    let rt_register = Arc::clone(&runtime);
    let rt_execute = Arc::clone(&runtime);
    let rt_catalog = Arc::clone(&runtime);
    let rt_schedule = Arc::clone(&runtime);
    let rt_middleware = Arc::clone(&runtime);
    let rt_mgmt = Arc::clone(&runtime);
    let rt_reconcile = Arc::clone(&runtime);

    PluginBuilder::from_json(MANIFEST)?
        .on(methods::UPSTREAM_ADAPTER_REGISTER, move |call| {
            let rt = Arc::clone(&rt_register);
            async move { upstream::register_upstream_adapter(rt, call).await }
        })?
        .on(methods::UPSTREAM_ADAPTER_EXECUTE, move |call| {
            let rt = Arc::clone(&rt_execute);
            async move { upstream::execute_upstream_adapter(rt, call).await }
        })?
        .on(methods::MODEL_CATALOG_REGISTER_V2, move |call| {
            let rt = Arc::clone(&rt_catalog);
            async move { upstream::register_model_catalog(rt, call).await }
        })?
        .on(methods::SCHEDULE_ACCOUNT, move |call| {
            let rt = Arc::clone(&rt_schedule);
            async move { upstream::schedule_account(rt, call).await }
        })?
        .middleware(move |call| {
            let rt = Arc::clone(&rt_middleware);
            async move { upstream::handle_request_middleware(rt, call).await }
        })?
        .management(management::registration(), move |call| {
            let rt = Arc::clone(&rt_mgmt);
            async move { management::handle(&rt, call).await }
        })?
        .on(methods::RECONCILE, move |call| {
            let rt = Arc::clone(&rt_reconcile);
            async move {
                let _ = maintenance::reconcile(&rt, &call.host).await?;
                Ok(TypedReply::new(Empty {}))
            }
        })?
        .build()
}

/// 生产进程和 RPC 测试共用入口
///
/// # Errors
/// 握手、清单、协议或传输失败时返回错误
pub async fn serve<R, W>(reader: R, writer: W) -> Result<(), Box<dyn std::error::Error>>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut session = PluginSession::accept(reader, writer, SessionConfig::default()).await?;
    let manifest = manifest()?;
    if session.handshake().plugin_id != PLUGIN_ID
        || session.handshake().contributes != manifest.contributes
    {
        return Err(SessionError::Handshake.into());
    }
    let instance_id = session.handshake().instance_id.clone();
    let config = PluginConfig::from_handshake(&session.handshake().configuration);
    session.set_call_budgets(CallBudgets::from([
        (Stage::Registration, 15_000),
        (Stage::Upstream, 120_000),
        (Stage::Management, 60_000),
        (Stage::Maintenance, 60_000),
    ]))?;
    session.run(build_plugin(instance_id, config)?).await?;
    Ok(())
}
