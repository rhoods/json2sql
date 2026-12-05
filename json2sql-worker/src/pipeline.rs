//! Pipeline d'import exécuté dans le process worker : connexion PG → DDL → Pass 2 → résultat.
//!
//! Fonctions :
//! - fn `build_pg_url` — construit l'URL `postgres://` (composants percent-encodés, host IPv6 entre crochets).
//! - fn `run_pipeline` — orchestre les vérifications d'avant DDL (`check_before_ddl` : table racine, entrée, `parallel`, dossier d'anomalies) → connexion (timeout 10s) → `create_tables_no_constraints` → Pass 2, vérifie `cancel` entre chaque étape, relaie les `ProgressEvent` vers `ImportSummary` via un channel, retourne un `WorkerResult` (jamais de panic), `Cancelled` si l'arrêt vient de `cancel` (#119).

use std::sync::Arc;

use tokio::sync::Mutex;

use json2sql::io::progress_event::ProgressEvent;
use json2sql::ipc::{WorkerConfig, WorkerResult, WorkerStatus};

use crate::summary::ImportSummary;
use tokio_util::sync::CancellationToken;

/// Build a `postgres://` URL from `WorkerConfig` fields and a clear-text password.
/// All components are percent-encoded so special characters do not corrupt the URL.
/// IPv6 host addresses are bracketed.
pub fn build_pg_url(cfg: &WorkerConfig, password: &str) -> String {
    use urlencoding::encode;
    let host = if cfg.pg_host.contains(':') && !cfg.pg_host.starts_with('[') {
        format!("[{}]", encode(&cfg.pg_host))
    } else {
        encode(&cfg.pg_host).into_owned()
    };
    format!(
        "postgres://{}:{}@{}:{}/{}?{}",
        encode(&cfg.pg_user),
        encode(password),
        host,
        cfg.pg_port,
        encode(&cfg.pg_database),
        json2sql::ipc::tls_query(
            &cfg.pg_ssl_mode,
            &cfg.pg_ssl_root_cert,
            cfg.pg_channel_binding
        )
    )
}

/// Run the full import pipeline inside the worker process:
/// connect to PG → DDL → pass2 → aggregate result.
///
/// Events pushed during the run are forwarded to `summary` via an internal channel.
/// Returns a `WorkerResult` describing success or error; never panics.
pub async fn run_pipeline(
    cfg: &WorkerConfig,
    summary: Arc<Mutex<ImportSummary>>,
    cancel: CancellationToken,
) -> WorkerResult {
    let password = std::env::var("J2S_PG_PASSWORD").unwrap_or_default();
    let pg_url = build_pg_url(cfg, &password);

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<ProgressEvent>();

    // Bridge channel → ImportSummary so connection handlers can stream events.
    let sum2 = Arc::clone(&summary);
    let forwarder = tokio::spawn(async move {
        let mut rx = rx;
        while let Some(event) = rx.recv().await {
            sum2.lock().await.push(event);
        }
    });

    let outcome: Result<json2sql::pass2::runner::Pass2Result, String> = async {
        if cancel.is_cancelled() {
            return Err("cancelled".to_string());
        }
        let mut pass2_cfg = cfg.clone().into_pass2_config();
        // Before any DDL: a wrong root table must not drop the existing tables (drop_existing).
        let format =
            json2sql::pass2::runner::check_before_ddl(&cfg.source_file, &cfg.schemas, &pass2_cfg)
                .map_err(|e| e.to_string())?;
        pass2_cfg.hint_format = Some(format);

        let client = json2sql::db::connection::connect(&pg_url)
            .await
            .map_err(|e| e.to_string())?;

        if cancel.is_cancelled() {
            return Err("cancelled".to_string());
        }

        json2sql::db::ddl::create_tables_no_constraints(
            &client,
            &cfg.schemas,
            &cfg.pg_schema,
            cfg.drop_existing,
            Some(&tx),
        )
        .await
        .map_err(|e| e.to_string())?;

        if cancel.is_cancelled() {
            return Err("cancelled".to_string());
        }

        // Cancel (socket command or SIGTERM) stops Pass 2 through its cleanup path, which puts
        // back max_wal_size and autovacuum before the worker exits.
        json2sql::pass2::runner::run_interruptible(
            &cfg.source_file,
            &cfg.schemas,
            &client,
            &pg_url,
            &pass2_cfg,
            Some(tx),
            cancel.cancelled(),
        )
        .await
        .map_err(|e| e.to_string())
    }
    .await;

    // Wait for the forwarder to drain all remaining events (including Pass2Done).
    forwarder.await.ok();

    match outcome {
        Ok(r) => WorkerResult {
            status: WorkerStatus::Success,
            total_rows: r.rows_per_table.values().sum(),
            anomaly_count: r.anomaly_collector.total_anomalies(),
            constraint_warning_count: r.constraint_warnings.len() as u64,
            message: None,
        },
        // The token is cancelled only by the `cancel` command or a signal: `main` cancels it after this returns.
        Err(msg) => WorkerResult {
            status: if cancel.is_cancelled() {
                WorkerStatus::Cancelled
            } else {
                WorkerStatus::Error
            },
            total_rows: 0,
            anomaly_count: 0,
            constraint_warning_count: 0,
            message: Some(msg),
        },
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use json2sql::io::reader::JsonFormat;
    use json2sql::schema::table_schema::TableSchema;
    use std::path::PathBuf;

    fn base_cfg() -> WorkerConfig {
        WorkerConfig {
            pg_user: "alice".to_string(),
            ..json2sql::ipc::test_worker_config(
                PathBuf::from("/tmp/test.sock"),
                PathBuf::from("/tmp/result.json"),
            )
        }
    }

    #[test]
    fn build_pg_url_basic() {
        let cfg = base_cfg();
        let url = build_pg_url(&cfg, "secret");
        assert_eq!(
            url,
            "postgres://alice:secret@localhost:5432/mydb?sslmode=prefer"
        );
    }

    #[test]
    fn build_pg_url_carries_the_ssl_mode() {
        let cfg = WorkerConfig {
            pg_ssl_mode: "require".to_string(),
            ..base_cfg()
        };
        assert!(build_pg_url(&cfg, "pw").ends_with("/mydb?sslmode=require"));
        let cfg = WorkerConfig {
            pg_ssl_mode: "verify-ca".to_string(),
            pg_ssl_root_cert: "system".to_string(),
            pg_channel_binding: true,
            ..base_cfg()
        };
        assert!(build_pg_url(&cfg, "pw")
            .ends_with("?sslmode=verify%2Dca&sslrootcert=system&channel_binding=require"));
    }

    #[test]
    fn build_pg_url_special_chars_in_password() {
        let cfg = base_cfg();
        let url = build_pg_url(&cfg, "p@ss:word");
        assert!(
            url.contains("p%40ss%3Aword"),
            "@ and : must be percent-encoded"
        );
        assert!(!url.contains("p@ss"), "raw @ must not appear in URL");
    }

    #[test]
    fn build_pg_url_ipv6_host() {
        let cfg = WorkerConfig {
            pg_host: "::1".to_string(),
            ..base_cfg()
        };
        let url = build_pg_url(&cfg, "pw");
        assert!(
            url.contains("[%3A%3A1]"),
            "IPv6 host must be bracketed and encoded"
        );
    }

    /// An import cancelled before it starts stops before connecting, with a cancelled result (#121, #119).
    #[tokio::test]
    async fn run_pipeline_cancelled_before_start_returns_a_cancelled_result() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let summary = Arc::new(Mutex::new(ImportSummary::new()));
        let r = run_pipeline(&base_cfg(), Arc::clone(&summary), cancel).await;
        assert_eq!(r.status, WorkerStatus::Cancelled);
        assert_eq!(r.message.as_deref(), Some("cancelled"));
        assert_eq!(r.total_rows, 0);
        assert!(!summary.lock().await.is_done());
    }

    /// A file that exists, for the check before the DDL: its format is given, so it is only opened.
    fn readable_input() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")
    }

    /// A server that refuses the connection gives an error result, never a panic.
    #[tokio::test]
    async fn run_pipeline_with_no_server_returns_an_error_result() {
        // Port 1 on loopback: nothing listens there, the connection is refused at once.
        // A root table that resolves, so the check before the DDL lets it reach the connection.
        let cfg = WorkerConfig {
            pg_host: "127.0.0.1".to_string(),
            pg_port: 1,
            schemas: vec![TableSchema::new(
                "root".to_string(),
                vec!["root".to_string()],
                0,
            )],
            hint_format: Some(JsonFormat::Lines),
            source_file: readable_input(),
            ..base_cfg()
        };
        let summary = Arc::new(Mutex::new(ImportSummary::new()));
        let r = run_pipeline(&cfg, summary, CancellationToken::new()).await;
        assert_eq!(r.status, WorkerStatus::Error);
        assert!(r
            .message
            .is_some_and(|m| m != "cancelled" && !m.contains("Root table") && !m.contains("I/O")));
    }

    /// A root table missing from the schemas fails before connecting, so before any DDL
    /// (`drop_existing` would have emptied the existing tables): port 1 is never tried.
    #[tokio::test]
    async fn run_pipeline_with_unknown_root_table_fails_before_connecting() {
        let cfg = WorkerConfig {
            pg_host: "127.0.0.1".to_string(),
            pg_port: 1,
            drop_existing: true,
            schemas: vec![TableSchema::new(
                "other".to_string(),
                vec!["other".to_string()],
                0,
            )],
            hint_format: Some(JsonFormat::Lines),
            source_file: readable_input(),
            ..base_cfg()
        };
        let summary = Arc::new(Mutex::new(ImportSummary::new()));
        let r = run_pipeline(&cfg, summary, CancellationToken::new()).await;
        assert_eq!(r.status, WorkerStatus::Error);
        assert_eq!(
            r.message.as_deref(),
            Some("Schema error: Root table 'root' not found")
        );
    }
}
