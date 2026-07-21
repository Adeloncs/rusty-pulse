//! rusty-pulse — Monitor de Saúde de APIs / Uptime Engine.
//!
//! Fluxo: carrega/seed de monitores no SQLite → dispara uma task de ping por
//! monitor (produtores) → um worker único consome os resultados via `mpsc`,
//! persiste no banco e despacha alertas nas transições de estado.

mod checker;
mod db;
mod error;
mod models;
mod notifier;
mod scheduler;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use reqwest::Client;
use tracing::{info, warn};
use tracing_subscriber::{fmt, EnvFilter};

use crate::models::Monitor;
use crate::notifier::{DiscordWebhookNotifier, NoopNotifier, Notifier};

/// URL do banco SQLite (arquivo local, criado se não existir).
const DATABASE_URL: &str = "sqlite:rusty_pulse.db";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    info!("iniciando rusty-pulse");

    // 1. Banco: pool + schema.
    let pool = db::init_pool(DATABASE_URL).await?;
    db::init_schema(&pool).await?;

    // 2. Seed de monitores de exemplo (idempotente por execução limpa).
    seed_example_monitors(&pool).await?;
    let monitors = db::load_active_monitors(&pool).await?;
    info!(total = monitors.len(), "monitores ativos carregados");

    // 3. Cliente HTTP compartilhado (rustls, timeout global de segurança).
    let client = Client::builder()
        .timeout(Duration::from_secs(15))
        .connect_timeout(Duration::from_secs(10))
        .user_agent("rusty-pulse/0.1")
        .build()
        .context("falha ao construir o cliente HTTP")?;

    // 4. Notificador: Discord se houver webhook no ambiente, senão Noop.
    let notifier = build_notifier(client.clone());

    // 5. Canal MPSC: produtores (tasks de ping) → consumidor (worker).
    let (tx, rx) = tokio::sync::mpsc::channel(scheduler::CHANNEL_CAPACITY);

    // Mapa id → Monitor para o worker resolver nomes ao alertar.
    let monitors_by_id: HashMap<i64, Monitor> =
        monitors.iter().map(|m| (m.id, m.clone())).collect();

    // 6. Sobe o worker consumidor.
    let worker = tokio::spawn(scheduler::run_persistence_worker(
        rx,
        pool.clone(),
        notifier,
        monitors_by_id,
    ));

    // 7. Sobe uma task de agendamento por monitor.
    let ping_tasks = scheduler::spawn_monitor_tasks(monitors, client, tx);
    info!(tasks = ping_tasks.len(), "engine de monitoramento em execução");

    // 8. Aguarda Ctrl-C para shutdown gracioso.
    tokio::signal::ctrl_c()
        .await
        .context("falha ao registrar handler de Ctrl-C")?;
    warn!("Ctrl-C recebido; encerrando...");

    // Cancela os produtores; ao dropar os senders, o worker termina o loop.
    for task in ping_tasks {
        task.abort();
    }
    // `tx` já foi movido para as tasks; ao abortá-las os senders são dropados.
    // Damos um tempo curto para o worker drenar o que restou.
    let _ = tokio::time::timeout(Duration::from_secs(2), worker).await;

    pool.close().await;
    info!("rusty-pulse encerrado");
    Ok(())
}

/// Configura o `tracing` com filtro por env (`RUST_LOG`), default `info`.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,rusty_pulse=debug"));
    fmt().with_env_filter(filter).with_target(false).compact().init();
}

/// Seleciona a implementação de [`Notifier`] conforme o ambiente.
fn build_notifier(client: Client) -> Arc<dyn Notifier> {
    match std::env::var("DISCORD_WEBHOOK_URL") {
        Ok(url) if !url.trim().is_empty() => {
            info!("notificações via Discord webhook habilitadas");
            Arc::new(DiscordWebhookNotifier::new(client, url))
        }
        _ => {
            warn!("DISCORD_WEBHOOK_URL ausente; usando NoopNotifier (apenas logs)");
            Arc::new(NoopNotifier)
        }
    }
}

/// Insere monitores de exemplo apenas se a tabela estiver vazia.
///
/// - Um endpoint saudável (`200`).
/// - Um endpoint com status inesperado (`500`, esperado `200`).
/// - Um IP não-roteável que provoca timeout de conexão.
async fn seed_example_monitors(pool: &sqlx::SqlitePool) -> anyhow::Result<()> {
    let existing = db::load_active_monitors(pool).await?;
    if !existing.is_empty() {
        info!("monitores já existem; pulando seed");
        return Ok(());
    }

    db::insert_monitor(pool, "HTTPBin OK", "https://httpbin.org/status/200", 15, 200).await?;
    db::insert_monitor(
        pool,
        "HTTPBin Erro 500",
        "https://httpbin.org/status/500",
        20,
        200,
    )
    .await?;
    db::insert_monitor(
        pool,
        "Host Inalcançável",
        "http://10.255.255.1",
        25,
        200,
    )
    .await?;

    info!("3 monitores de exemplo criados");
    Ok(())
}
