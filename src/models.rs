//! Modelos de dados do domínio: monitores, resultados de ping e estado de saúde.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;

/// Representa um endpoint que deve ser monitorado periodicamente.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Monitor {
    /// Identificador único (chave primária no banco).
    pub id: i64,
    /// Nome amigável, usado em logs e alertas.
    pub name: String,
    /// URL HTTP/HTTPS a ser verificada.
    pub url: String,
    /// Intervalo entre checagens, em segundos.
    pub interval_seconds: i64,
    /// Código HTTP esperado para considerar o serviço saudável (ex.: 200).
    pub expected_status: i64,
    /// Se `false`, o monitor é ignorado pelo scheduler.
    pub is_active: bool,
}

impl Monitor {
    /// Intervalo como `u64` para uso com `Duration::from_secs`.
    pub fn interval_secs_u64(&self) -> u64 {
        self.interval_seconds.max(1) as u64
    }
}

/// Resultado de uma única checagem de saúde de um [`Monitor`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PingResult {
    /// FK para o monitor verificado.
    pub monitor_id: i64,
    /// Código HTTP retornado, quando houve resposta.
    pub status_code: Option<u16>,
    /// Latência (round-trip) medida em milissegundos.
    pub response_time_ms: i64,
    /// `true` se o serviço respondeu com o status esperado dentro do timeout.
    pub is_up: bool,
    /// Mensagem de erro (timeout, DNS, conexão, status inesperado) quando `is_up == false`.
    pub error_message: Option<String>,
    /// Instante em que a checagem foi concluída (UTC).
    pub checked_at: DateTime<Utc>,
}

/// Estado de saúde consolidado de um monitor, usado para detectar transições
/// e evitar o disparo repetido de alertas enquanto o serviço permanece caído.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MonitorState {
    /// Ainda não checado nesta execução.
    Unknown,
    /// Última checagem indicou serviço saudável.
    Up,
    /// Última checagem indicou serviço indisponível.
    Down,
}

impl MonitorState {
    /// Deriva o estado a partir do resultado de um ping.
    pub fn from_result(result: &PingResult) -> Self {
        if result.is_up {
            MonitorState::Up
        } else {
            MonitorState::Down
        }
    }
}
