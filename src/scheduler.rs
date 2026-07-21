//! Engine de agendamento assíncrono.
//!
//! Cada monitor ativo roda em sua própria task (`tokio::spawn`) com um
//! `tokio::time::interval` próprio (múltiplos produtores). Todos os resultados
//! são canalizados por um `mpsc` para um único worker de persistência/notificação
//! (único consumidor) — o padrão MPSC pedido.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use sqlx::SqlitePool;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::checker::check_monitor;
use crate::db;
use crate::models::{Monitor, MonitorState, PingResult};
use crate::notifier::Notifier;

/// Capacidade do canal MPSC de resultados.
pub const CHANNEL_CAPACITY: usize = 256;

/// Dispara uma task de agendamento por monitor. Cada task envia seus resultados
/// pelo `tx` clonado. Retorna os `JoinHandle`s para controle de shutdown.
pub fn spawn_monitor_tasks(
    monitors: Vec<Monitor>,
    client: Client,
    tx: Sender<PingResult>,
) -> Vec<JoinHandle<()>> {
    monitors
        .into_iter()
        .map(|monitor| {
            // `Client` clona barato (Arc interno); cada task tem seu próprio sender.
            let client = client.clone();
            let tx = tx.clone();
            tokio::spawn(run_monitor_loop(monitor, client, tx))
        })
        .collect()
}

/// Loop de checagem de um único monitor.
async fn run_monitor_loop(monitor: Monitor, client: Client, tx: Sender<PingResult>) {
    let mut ticker = tokio::time::interval(Duration::from_secs(monitor.interval_secs_u64()));
    // `MissedTickBehavior::Delay`: se uma checagem demorar, não acumula ticks.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    info!(
        monitor = %monitor.name,
        interval_s = monitor.interval_seconds,
        "agendando monitor"
    );

    loop {
        ticker.tick().await;
        let result = check_monitor(&client, &monitor).await;

        // Se o consumidor foi encerrado, encerramos o produtor também.
        if tx.send(result).await.is_err() {
            warn!(monitor = %monitor.name, "canal fechado; encerrando task do monitor");
            break;
        }
    }
}

/// Worker consumidor único: persiste cada resultado e dispara alertas apenas
/// nas transições de estado (Up→Down e Down→Up), evitando spam.
pub async fn run_persistence_worker(
    mut rx: Receiver<PingResult>,
    pool: SqlitePool,
    notifier: Arc<dyn Notifier>,
    monitors_by_id: HashMap<i64, Monitor>,
) {
    let mut states: HashMap<i64, MonitorState> = HashMap::new();

    while let Some(result) = rx.recv().await {
        // 1. Persistência.
        if let Err(err) = db::insert_ping_result(&pool, &result).await {
            error!(monitor_id = result.monitor_id, %err, "falha ao persistir ping");
        }

        // 2. Detecção de transição de estado.
        let previous = states
            .get(&result.monitor_id)
            .copied()
            .unwrap_or(MonitorState::Unknown);
        let current = MonitorState::from_result(&result);
        states.insert(result.monitor_id, current);

        let status_txt = if result.is_up { "UP" } else { "DOWN" };
        info!(
            monitor_id = result.monitor_id,
            status = status_txt,
            latency_ms = result.response_time_ms,
            code = ?result.status_code,
            "resultado registrado"
        );

        // 3. Alerta apenas quando o estado efetivamente muda.
        let changed = previous != MonitorState::Unknown && previous != current;
        let first_down = previous == MonitorState::Unknown && current == MonitorState::Down;

        if changed || first_down {
            if let Some(monitor) = monitors_by_id.get(&result.monitor_id) {
                if let Err(err) = notifier.send_alert(monitor, &result).await {
                    error!(monitor = %monitor.name, %err, "falha ao enviar alerta");
                }
            }
        }
    }

    info!("worker de persistência encerrado (canal fechado)");
}
