//! Camada de persistência baseada em SQLite (via `sqlx`).

use std::str::FromStr;

use anyhow::Context;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use tracing::info;

use crate::models::{Monitor, PingResult};

/// Cria o pool de conexões, criando o arquivo do banco se necessário.
///
/// `database_url` aceita tanto um caminho de arquivo (`sqlite:rusty_pulse.db`)
/// quanto um banco em memória (`sqlite::memory:`).
pub async fn init_pool(database_url: &str) -> anyhow::Result<SqlitePool> {
    let options = SqliteConnectOptions::from_str(database_url)
        .with_context(|| format!("URL de banco inválida: {database_url}"))?
        .create_if_missing(true);

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await
        .context("falha ao conectar ao SQLite")?;

    info!(database_url, "pool SQLite inicializado");
    Ok(pool)
}

/// Cria as tabelas e índices caso ainda não existam.
pub async fn init_schema(pool: &SqlitePool) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS monitors (
            id               INTEGER PRIMARY KEY AUTOINCREMENT,
            name             TEXT    NOT NULL,
            url              TEXT    NOT NULL,
            interval_seconds INTEGER NOT NULL,
            expected_status  INTEGER NOT NULL,
            is_active        INTEGER NOT NULL DEFAULT 1
        );
        "#,
    )
    .execute(pool)
    .await
    .context("falha ao criar tabela monitors")?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS ping_results (
            id               INTEGER PRIMARY KEY AUTOINCREMENT,
            monitor_id       INTEGER NOT NULL,
            status_code      INTEGER,
            response_time_ms INTEGER NOT NULL,
            is_up            INTEGER NOT NULL,
            error_message    TEXT,
            checked_at       TEXT    NOT NULL,
            FOREIGN KEY (monitor_id) REFERENCES monitors(id)
        );
        "#,
    )
    .execute(pool)
    .await
    .context("falha ao criar tabela ping_results")?;

    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_ping_results_monitor_time \
         ON ping_results (monitor_id, checked_at);",
    )
    .execute(pool)
    .await
    .context("falha ao criar índice de ping_results")?;

    info!("schema verificado/criado");
    Ok(())
}

/// Insere um monitor e retorna a linha resultante (com o `id` gerado).
pub async fn insert_monitor(
    pool: &SqlitePool,
    name: &str,
    url: &str,
    interval_seconds: i64,
    expected_status: i64,
) -> anyhow::Result<Monitor> {
    let monitor = sqlx::query_as::<_, Monitor>(
        r#"
        INSERT INTO monitors (name, url, interval_seconds, expected_status, is_active)
        VALUES (?1, ?2, ?3, ?4, 1)
        RETURNING id, name, url, interval_seconds, expected_status, is_active;
        "#,
    )
    .bind(name)
    .bind(url)
    .bind(interval_seconds)
    .bind(expected_status)
    .fetch_one(pool)
    .await
    .with_context(|| format!("falha ao inserir monitor {name}"))?;

    Ok(monitor)
}

/// Carrega todos os monitores ativos.
pub async fn load_active_monitors(pool: &SqlitePool) -> anyhow::Result<Vec<Monitor>> {
    let monitors = sqlx::query_as::<_, Monitor>(
        "SELECT id, name, url, interval_seconds, expected_status, is_active \
         FROM monitors WHERE is_active = 1 ORDER BY id;",
    )
    .fetch_all(pool)
    .await
    .context("falha ao carregar monitores ativos")?;

    Ok(monitors)
}

/// Persiste o resultado de uma checagem.
pub async fn insert_ping_result(pool: &SqlitePool, result: &PingResult) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        INSERT INTO ping_results
            (monitor_id, status_code, response_time_ms, is_up, error_message, checked_at)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6);
        "#,
    )
    .bind(result.monitor_id)
    .bind(result.status_code.map(|s| s as i64))
    .bind(result.response_time_ms)
    .bind(result.is_up as i64)
    .bind(result.error_message.as_deref())
    .bind(result.checked_at.to_rfc3339())
    .execute(pool)
    .await
    .context("falha ao inserir ping_result")?;

    Ok(())
}
