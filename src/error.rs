//! Tipos de erro específicos do domínio.
//!
//! As fronteiras da aplicação (`main`, `db`) usam [`anyhow::Result`] para
//! ergonomia, enquanto o checker usa [`CheckError`] para diferenciar as causas
//! de falha de uma checagem sem recorrer a `panic!`.

use thiserror::Error;

/// Falhas possíveis ao executar uma checagem de saúde.
///
/// Nenhuma dessas variantes causa panic: todas são convertidas em um
/// [`crate::models::PingResult`] com `is_up = false`.
#[derive(Debug, Error)]
pub enum CheckError {
    /// A requisição não completou dentro do timeout configurado.
    #[error("timeout após {0} ms")]
    Timeout(u64),

    /// Erro de transporte do reqwest (DNS, conexão recusada, TLS, etc.).
    #[error("erro de requisição: {0}")]
    Request(#[from] reqwest::Error),

    /// A resposta veio, mas com status diferente do esperado.
    #[error("status inesperado: recebido {got}, esperado {expected}")]
    UnexpectedStatus { got: u16, expected: u16 },
}
