//! Gerenciador de notificações: trait extensível e implementações concretas.

use async_trait::async_trait;
use reqwest::Client;
use serde_json::json;
use tracing::{error, info, warn};

use crate::models::{Monitor, PingResult};

/// Abstração para o envio de alertas.
///
/// É `Send + Sync` para poder ser compartilhada entre tasks via `Arc<dyn Notifier>`.
/// Novos canais (Slack, e-mail, PagerDuty...) implementam esta trait.
#[async_trait]
pub trait Notifier: Send + Sync {
    /// Envia um alerta sobre a mudança de estado de `monitor`.
    ///
    /// Implementações não devem entrar em panic: falhas de rede devem ser
    /// tratadas/logadas e retornadas como `Err`.
    async fn send_alert(&self, monitor: &Monitor, result: &PingResult) -> anyhow::Result<()>;
}

/// Cor vermelha (Discord embed) para incidentes.
const COLOR_DOWN: u32 = 0xE0_1E_37;
/// Cor verde (Discord embed) para recuperação.
const COLOR_UP: u32 = 0x2E_CC_71;

/// Envia alertas para um webhook do Discord usando o formato de embed.
pub struct DiscordWebhookNotifier {
    client: Client,
    webhook_url: String,
}

impl DiscordWebhookNotifier {
    /// Cria um notificador reutilizando um `Client` já configurado.
    pub fn new(client: Client, webhook_url: String) -> Self {
        Self {
            client,
            webhook_url,
        }
    }
}

#[async_trait]
impl Notifier for DiscordWebhookNotifier {
    async fn send_alert(&self, monitor: &Monitor, result: &PingResult) -> anyhow::Result<()> {
        let (title, color) = if result.is_up {
            (format!("✅ RECUPERADO: {}", monitor.name), COLOR_UP)
        } else {
            (format!("🔴 FORA DO AR: {}", monitor.name), COLOR_DOWN)
        };

        let description = format!(
            "**URL:** {}\n**Status:** {}\n**Latência:** {} ms\n**Detalhe:** {}",
            monitor.url,
            result
                .status_code
                .map(|s| s.to_string())
                .unwrap_or_else(|| "—".into()),
            result.response_time_ms,
            result.error_message.as_deref().unwrap_or("OK"),
        );

        let payload = json!({
            "embeds": [{
                "title": title,
                "description": description,
                "color": color,
                "timestamp": result.checked_at.to_rfc3339(),
            }]
        });

        let response = self
            .client
            .post(&self.webhook_url)
            .json(&payload)
            .send()
            .await?;

        if response.status().is_success() {
            info!(monitor = %monitor.name, "alerta enviado ao Discord");
        } else {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            warn!(monitor = %monitor.name, %status, %body, "Discord recusou o alerta");
        }

        Ok(())
    }
}

/// Notificador que apenas registra o alerta em log, sem enviar nada externo.
///
/// Usado como fallback quando nenhum webhook está configurado, permitindo que o
/// exemplo rode de ponta a ponta sem dependências externas.
pub struct NoopNotifier;

#[async_trait]
impl Notifier for NoopNotifier {
    async fn send_alert(&self, monitor: &Monitor, result: &PingResult) -> anyhow::Result<()> {
        if result.is_up {
            info!(
                monitor = %monitor.name,
                latency_ms = result.response_time_ms,
                "[NOOP] serviço recuperado (nenhum webhook configurado)"
            );
        } else {
            error!(
                monitor = %monitor.name,
                detail = result.error_message.as_deref().unwrap_or("desconhecido"),
                "[NOOP] serviço fora do ar (nenhum webhook configurado)"
            );
        }
        Ok(())
    }
}
