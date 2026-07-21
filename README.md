# rusty-pulse

**Monitor de Saúde de APIs / Uptime Engine** assíncrono e de alta performance, escrito em Rust.

Serviço leve de background que monitora múltiplos endpoints HTTP/HTTPS de forma concorrente e
não-bloqueante, registra o histórico de saúde/latência em SQLite e despacha alertas (via webhook do
Discord) quando um serviço fica indisponível ou volta ao ar.

---

## ✨ Funcionalidades

- **Agendamento assíncrono nativo** — uma task por monitor com `tokio::time::interval`, sem depender
  de cron do sistema operacional.
- **Pipeline MPSC** — múltiplos produtores (tasks de ping) canalizam resultados para um único worker
  de persistência/notificação via `tokio::sync::mpsc`.
- **Medição precisa de latência (RTT)** com `std::time::Instant`, cobrindo todo o round-trip.
- **Tolerante a falhas** — timeouts, erros de DNS, conexão recusada e TLS são capturados e
  registrados sem causar `panic!`.
- **Alertas inteligentes** — dispara notificação apenas nas *transições* de estado (Up→Down e
  Down→Up), evitando spam enquanto o serviço permanece caído.
- **Notificações extensíveis** — trait async `Notifier`; implementação concreta para Discord e um
  `NoopNotifier` de fallback (apenas logs).
- **Observabilidade** — logs estruturados via `tracing`, com nível controlado por `RUST_LOG`.

---

## 🛠️ Stack

| Categoria | Biblioteca |
|---|---|
| Runtime assíncrono | [`tokio`](https://tokio.rs) (`full`) |
| Cliente HTTP | [`reqwest`](https://docs.rs/reqwest) (`json`, `rustls-tls`) |
| Banco de dados | [`sqlx`](https://docs.rs/sqlx) (`sqlite`, `runtime-tokio`) |
| Observabilidade | `tracing`, `tracing-subscriber` |
| Erros | `thiserror`, `anyhow` |
| Serialização | `serde`, `serde_json` |
| Trait async | `async-trait` |
| Datas | `chrono` |

---

## 🏗️ Arquitetura

```
                         ┌──────────────────────────┐
                         │        main.rs           │
                         │  bootstrap + shutdown     │
                         └────────────┬─────────────┘
                                      │ seed / load
                              ┌───────▼────────┐
                              │     db.rs      │  SQLite (sqlx)
                              │  monitors /    │
                              │  ping_results  │
                              └───────▲────────┘
                                      │ persist
   Produtores (N tasks)              │              Consumidor (1 worker)
 ┌───────────────────────┐    mpsc   │   ┌────────────────────────────────┐
 │  scheduler::           │  channel │   │ scheduler::                    │
 │  run_monitor_loop  ────┼──────────┼──►│ run_persistence_worker         │
 │  (tokio::interval)     │          │   │  • grava no banco              │
 │        │               │          │   │  • detecta transição de estado │
 │        ▼               │          │   │  • dispara Notifier            │
 │  checker::check_monitor│          │   └───────────────┬────────────────┘
 │  (Instant + timeout)   │          │                   │ send_alert
 └───────────────────────┘          │           ┌───────▼────────┐
                                     │           │  notifier.rs   │
                                     │           │  Discord/Noop  │
                                     │           └────────────────┘
```

### Módulos

| Arquivo | Responsabilidade |
|---|---|
| [`src/models.rs`](src/models.rs) | `Monitor`, `PingResult`, `MonitorState` (Up/Down/Unknown) |
| [`src/error.rs`](src/error.rs) | `CheckError` (`thiserror`): Timeout / Request / UnexpectedStatus |
| [`src/checker.rs`](src/checker.rs) | Executa a requisição, mede RTT e converte falhas em `PingResult` |
| [`src/notifier.rs`](src/notifier.rs) | Trait `Notifier` + `DiscordWebhookNotifier` + `NoopNotifier` |
| [`src/db.rs`](src/db.rs) | Pool SQLite, schema e operações CRUD |
| [`src/scheduler.rs`](src/scheduler.rs) | Tasks de ping (produtores) e worker de persistência (consumidor) |
| [`src/main.rs`](src/main.rs) | Inicialização, seed de monitores e shutdown gracioso |

---

## 🚀 Como rodar

### Pré-requisitos

- [Rust](https://rustup.rs) (edição 2021, toolchain estável).

### Executar

```bash
# Nível de log padrão (info)
RUST_LOG=info cargo run

# Mais detalhes (cada checagem individual)
RUST_LOG=rusty_pulse=debug cargo run
```

Na primeira execução o banco `rusty_pulse.db` é criado e populado com 3 monitores de exemplo:

| Nome | URL | Status esperado | Resultado esperado |
|---|---|---|---|
| HTTPBin OK | `https://httpbin.org/status/200` | 200 | ✅ UP |
| HTTPBin Erro 500 | `https://httpbin.org/status/500` | 200 | 🔴 DOWN (status inesperado) |
| Host Inalcançável | `http://10.255.255.1` | 200 | 🔴 DOWN (timeout) |

Encerre com **Ctrl-C** para um shutdown gracioso (drena resultados pendentes e fecha o pool).

### Exemplo de saída

```
INFO iniciando rusty-pulse
INFO 3 monitores de exemplo criados
INFO engine de monitoramento em execução tasks=3
INFO resultado registrado monitor_id=1 status="UP"   latency_ms=154 code=Some(200)
INFO resultado registrado monitor_id=2 status="DOWN" latency_ms=140 code=Some(500)
ERROR [NOOP] serviço fora do ar monitor="HTTPBin Erro 500" detail="status inesperado: recebido 500, esperado 200"
```

---

## 🔔 Configuração de alertas

Por padrão o sistema usa o `NoopNotifier` (apenas registra em log). Para receber alertas reais em um
canal do Discord, defina a variável de ambiente com a URL do webhook:

```bash
export DISCORD_WEBHOOK_URL="https://discord.com/api/webhooks/XXXX/YYYY"
RUST_LOG=info cargo run
```

Os alertas são enviados como *embeds* — vermelho para incidentes (🔴 FORA DO AR) e verde para
recuperação (✅ RECUPERADO), incluindo URL, status, latência e detalhe do erro.

---

## 🗄️ Banco de dados

SQLite gerenciado pelo `sqlx`, criado automaticamente (`create_if_missing`). Duas tabelas:

- **`monitors`** — endpoints monitorados (`id`, `name`, `url`, `interval_seconds`, `expected_status`, `is_active`).
- **`ping_results`** — histórico de checagens (`monitor_id`, `status_code`, `response_time_ms`, `is_up`, `error_message`, `checked_at`), com índice em `(monitor_id, checked_at)`.

Inspecionar o histórico (requer o CLI `sqlite3`):

```bash
sqlite3 rusty_pulse.db "SELECT monitor_id, status_code, response_time_ms, is_up, checked_at \
                        FROM ping_results ORDER BY id DESC LIMIT 10;"
```

---

## ✅ Verificação

```bash
cargo check   # compila sem warnings
cargo build   # gera o binário de debug
cargo run     # executa o loop de monitoramento
```

---

## 🧭 Roadmap (fora do escopo atual)

- Configuração dos monitores via arquivo externo (TOML/YAML) em vez de seed no código.
- `GenericWebhookNotifier` e outros canais (Slack, e-mail, PagerDuty) sobre a trait `Notifier`.
- API HTTP / dashboard para consultar o histórico de uptime e latência.
- Migrations versionadas com `sqlx::migrate!`.
- Testes de integração (`#[tokio::test]`) para checker e scheduler.

---

## 📄 Licença

MIT.
