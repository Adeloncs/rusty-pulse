//! Verificador de saúde: executa uma requisição HTTP e mede a latência (RTT).

use std::time::{Duration, Instant};

use chrono::Utc;
use reqwest::Client;
use tokio::time::timeout;
use tracing::debug;

use crate::error::CheckError;
use crate::models::{Monitor, PingResult};

/// Timeout padrão aplicado a cada requisição quando o monitor não define um.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Executa uma única checagem de saúde para `monitor`.
///
/// Sempre retorna um [`PingResult`] — erros de DNS, conexão, TLS, timeout ou
/// status inesperado são capturados e refletidos em `is_up`/`error_message`,
/// nunca em panics. A latência é medida com [`Instant`] cobrindo todo o
/// round-trip (conexão + envio + recebimento dos headers).
pub async fn check_monitor(client: &Client, monitor: &Monitor) -> PingResult {
    let started = Instant::now();

    // Envolvemos a chamada em `tokio::time::timeout` para garantir um limite
    // superior de tempo independente da configuração interna do cliente.
    let outcome = timeout(DEFAULT_TIMEOUT, client.get(&monitor.url).send()).await;

    let elapsed_ms = started.elapsed().as_millis() as i64;
    let checked_at = Utc::now();

    let result = match outcome {
        // Timeout do `tokio::time::timeout`.
        Err(_) => Err(CheckError::Timeout(DEFAULT_TIMEOUT.as_millis() as u64)),
        // A requisição completou (com sucesso ou erro de transporte).
        Ok(Ok(response)) => {
            let status = response.status().as_u16();
            let expected = monitor.expected_status as u16;
            if status == expected {
                Ok(status)
            } else {
                Err(CheckError::UnexpectedStatus {
                    got: status,
                    expected,
                })
            }
        }
        Ok(Err(err)) => Err(CheckError::Request(err)),
    };

    match result {
        Ok(status) => {
            debug!(
                monitor = %monitor.name,
                status,
                latency_ms = elapsed_ms,
                "checagem OK"
            );
            PingResult {
                monitor_id: monitor.id,
                status_code: Some(status),
                response_time_ms: elapsed_ms,
                is_up: true,
                error_message: None,
                checked_at,
            }
        }
        Err(err) => {
            // Extrai o status quando o erro carrega um (caso UnexpectedStatus).
            let status_code = match &err {
                CheckError::UnexpectedStatus { got, .. } => Some(*got),
                _ => None,
            };
            debug!(
                monitor = %monitor.name,
                error = %err,
                latency_ms = elapsed_ms,
                "checagem FALHOU"
            );
            PingResult {
                monitor_id: monitor.id,
                status_code,
                response_time_ms: elapsed_ms,
                is_up: false,
                error_message: Some(err.to_string()),
                checked_at,
            }
        }
    }
}
