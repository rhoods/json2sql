//! Shared error helpers for the database layer.
//!
//! Fonctions :
//! - fn `pg_detail` — le message d'une `tokio_postgres::Error`, avec le code PG si disponible.
//! - fn `pg_err` — convertit une `tokio_postgres::Error` en `J2sError::DbContext`, précédée de son contexte.

use crate::error::J2sError;

#[must_use]
pub fn pg_detail(e: &tokio_postgres::Error) -> String {
    e.as_db_error().map_or_else(
        || e.to_string(),
        |db| format!("{} (code: {})", db.message(), db.code().code()),
    )
}

pub fn pg_err(context: &str, e: &tokio_postgres::Error) -> J2sError {
    J2sError::DbContext(format!("{context}: {}", pg_detail(e)))
}
