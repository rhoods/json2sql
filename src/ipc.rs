//! IPC entre l'IHM (`json2sql-ui`) et le processus worker (`json2sql-worker`) :
//! config envoyée en JSON sur stdin, commandes sur socket Unix, résultat final sur disque.
//!
//! Fonctions :
//! - struct `WorkerConfig` — config envoyée par l'IHM au worker via stdin (JSON, sans mot de passe PG).
//! - fn `WorkerConfig::into_pass2_config` — projette la config IPC vers `Pass2Config` (le mot de passe PG est résolu séparément, via `J2S_PG_PASSWORD`).
//! - enum `Command` — les commandes du socket (`cancel`), typées pour que l'IHM et le worker ne divergent pas (#119).
//! - struct `WorkerCommand` — commande envoyée par l'IHM au worker sur le socket (une ligne JSON).
//! - fn `WorkerCommand::to_line` — la ligne JSON à écrire sur le socket (#119).
//! - enum `WorkerStatus` — succès, erreur ou annulation (#119).
//! - struct `WorkerResult` — résultat final écrit atomiquement dans `result_file` avant fermeture du socket.
//! - fn `new_socket_path` — génère un chemin de socket Unix temporaire unique (UUID v7).
//! - fn `result_path` — le fichier résultat d'un socket : seule règle qui relie les deux noms (#122).
//! - const `SSL_MODES` — les valeurs de `sslmode` que l'IHM propose (#247, #259).
//! - fn `tls_query` — les options TLS d'une URL de connexion (`sslmode`, `sslrootcert`, `channel_binding`), encodées ;
//!   l'IHM et le worker construisent leur URL avec (#259).
//! - fn `default_ssl_mode` — le `sslmode` d'une connexion qui ne le précise pas : `prefer`, comme libpq (#247).
//! - fn `test_worker_config` — la `WorkerConfig` des tests, unique (feature `test-support`, #123).
//! - fn `lockfile_path` — chemin du lockfile empêchant plusieurs workers concurrents.

use std::path::{Path, PathBuf};

use crate::io::reader::JsonFormat;
use crate::pass2::Pass2Config;
use crate::schema::table_schema::TableSchema;

/// Configuration sent by the UI to the worker via stdin (JSON).
/// `PostgreSQL` password is NOT included — passed via `J2S_PG_PASSWORD` env var.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WorkerConfig {
    pub source_file: PathBuf,
    pub root_table: String,
    pub pg_host: String,
    pub pg_port: u16,
    pub pg_database: String,
    pub pg_user: String,
    /// `sslmode` of the connection, one of `SSL_MODES` (#247). Absent from an older config: `prefer`.
    #[serde(default = "default_ssl_mode")]
    pub pg_ssl_mode: String,
    /// `sslrootcert` of `verify-ca` / `verify-full`: a CA file or `system`; empty for libpq's default (#259).
    #[serde(default)]
    pub pg_ssl_root_cert: String,
    /// `channel_binding=require`: SCRAM authentication bound to the TLS channel (#259).
    #[serde(default)]
    pub pg_channel_binding: bool,
    pub pg_schema: String,
    pub schemas: Vec<TableSchema>,
    pub drop_existing: bool,
    pub anomaly_dir: Option<PathBuf>,
    pub pass2_parallel: usize,
    pub import_limit: Option<u64>,
    pub verbose_logs: bool,
    pub hint_format: Option<JsonFormat>,
    pub skip_constraints: bool,
    /// Raise `max_wal_size` to 16 GB for the duration of Pass 2, then restore it (see `Pass2Config::tune_wal`).
    #[serde(default)]
    pub tune_wal: bool,
    /// Full path to the Unix socket the worker will bind.
    pub socket_path: PathBuf,
    /// Full path where the worker writes the JSON result file.
    pub result_file: PathBuf,
}

impl WorkerConfig {
    /// Build a `Pass2Config` from this config (password resolved separately).
    #[must_use]
    pub fn into_pass2_config(self) -> Pass2Config {
        Pass2Config {
            root_table: self.root_table,
            pg_schema: self.pg_schema,
            parallel: self.pass2_parallel,
            anomaly_dir: self.anomaly_dir,
            limit: self.import_limit,
            mem_flush_threshold_bytes: None,
            ram_high_watermark: None,
            ram_low_watermark: None,
            verbose: self.verbose_logs,
            hint_format: self.hint_format,
            skip_constraints: self.skip_constraints,
            tune_wal: self.tune_wal,
        }
    }
}

/// A command of the socket, `{"cmd":"cancel"}` on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    /// Stop the import; Pass 2 puts back the `PostgreSQL` settings it changed.
    Cancel,
}

/// Command sent by the UI to the worker on the socket (one JSON line).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WorkerCommand {
    pub cmd: Command,
}

impl WorkerCommand {
    /// The JSON line to write on the socket, `\n` included.
    #[must_use]
    pub fn to_line(&self) -> Vec<u8> {
        let mut line = serde_json::to_vec(self).unwrap_or_default();
        line.push(b'\n');
        line
    }
}

/// How the import ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerStatus {
    Success,
    Error,
    /// Stopped by the `cancel` command or by SIGTERM, not by a failure (#119).
    Cancelled,
}

/// Final result written atomically to `result_file` before the socket is closed.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WorkerResult {
    pub status: WorkerStatus,
    pub total_rows: u64,
    pub anomaly_count: u64,
    pub constraint_warning_count: u64,
    pub message: Option<String>,
}

/// Generate a fresh socket path under `temp_dir()` using a UUID v7 session ID.
#[must_use]
pub fn new_socket_path() -> PathBuf {
    let id = uuid::Uuid::now_v7();
    std::env::temp_dir().join(format!("json2sql-{id}.sock"))
}

/// The result file of the worker bound to `socket_path`: the UI finds the one from the other, so they are only
/// ever derived here (#122).
#[must_use]
pub fn result_path(socket_path: &Path) -> PathBuf {
    socket_path.with_extension("json")
}

/// The `sslmode` values the UI offers (#247, #259); `connect` also takes `allow`.
pub const SSL_MODES: [&str; 5] = ["disable", "prefer", "require", "verify-ca", "verify-full"];

/// The TLS options of a connection URL, percent-encoded: `sslmode`, the `sslrootcert` of a verify mode when given, and
/// `channel_binding=require` when asked and TLS is possible (left out with `disable`, where it could only fail). The UI and the worker build their URLs with it (#259).
#[must_use]
pub fn tls_query(ssl_mode: &str, root_cert: &str, channel_binding: bool) -> String {
    let encode = |s: &str| {
        percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
    };
    let mut query = format!("sslmode={}", encode(ssl_mode));
    if ssl_mode.starts_with("verify-") && !root_cert.is_empty() {
        query.push_str("&sslrootcert=");
        query.push_str(&encode(root_cert));
    }
    if channel_binding && ssl_mode != "disable" {
        query.push_str("&channel_binding=require");
    }
    query
}

/// The `sslmode` of a connection that does not say: `prefer`, the default of libpq and `tokio-postgres` (#247).
#[must_use]
pub fn default_ssl_mode() -> String {
    "prefer".to_string()
}

/// The one `WorkerConfig` of the tests, every field set (#123): a test changes what it needs with `..`.
#[cfg(any(test, feature = "test-support"))]
#[must_use]
pub fn test_worker_config(socket_path: PathBuf, result_file: PathBuf) -> WorkerConfig {
    WorkerConfig {
        source_file: PathBuf::from("/tmp/data.json"),
        root_table: "root".to_string(),
        pg_host: "localhost".to_string(),
        pg_port: 5432,
        pg_database: "mydb".to_string(),
        pg_user: "user".to_string(),
        pg_ssl_mode: default_ssl_mode(),
        pg_ssl_root_cert: String::new(),
        pg_channel_binding: false,
        pg_schema: "public".to_string(),
        schemas: vec![],
        drop_existing: false,
        anomaly_dir: None,
        pass2_parallel: 4,
        import_limit: None,
        verbose_logs: false,
        hint_format: None,
        skip_constraints: false,
        tune_wal: false,
        socket_path,
        result_file,
    }
}

/// Path to the exclusive lockfile preventing concurrent workers.
#[must_use]
pub fn lockfile_path() -> PathBuf {
    std::env::temp_dir().join("json2sql-worker.lock")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;

    #[test]
    fn worker_config_serde_round_trip() {
        let socket = new_socket_path();
        let result = std::env::temp_dir().join("result.json");
        let cfg = test_worker_config(socket.clone(), result.clone());
        let json = serde_json::to_string(&cfg).expect("serialize");
        let back: WorkerConfig = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back.root_table, "root");
        assert_eq!(back.socket_path, socket);
        assert_eq!(back.result_file, result);
    }

    #[test]
    fn worker_result_serde_round_trip() {
        let r = WorkerResult {
            status: WorkerStatus::Success,
            total_rows: 42,
            anomaly_count: 1,
            constraint_warning_count: 0,
            message: None,
        };
        let json = serde_json::to_string(&r).expect("serialize");
        let back: WorkerResult = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back.status, WorkerStatus::Success);
        assert_eq!(back.total_rows, 42);
    }

    #[test]
    fn worker_command_serde_round_trip() {
        let cmd = WorkerCommand {
            cmd: Command::Cancel,
        };
        let json = serde_json::to_string(&cmd).expect("serialize");
        let back: WorkerCommand = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back.cmd, Command::Cancel);
    }

    #[test]
    fn new_socket_path_uses_temp_dir() {
        let p = new_socket_path();
        assert!(p.starts_with(std::env::temp_dir()));
        let name = p.file_name().unwrap().to_string_lossy();
        assert!(name.starts_with("json2sql-"));
        assert!(name.ends_with(".sock"));
    }

    #[test]
    fn into_pass2_config_maps_fields() {
        let socket = new_socket_path();
        let result = std::env::temp_dir().join("result.json");
        let cfg = WorkerConfig {
            pass2_parallel: 8,
            import_limit: Some(500),
            skip_constraints: true,
            tune_wal: false,
            verbose_logs: true,
            pg_schema: "myschema".to_string(),
            root_table: "myroot".to_string(),
            ..test_worker_config(socket, result)
        };
        let p2 = cfg.into_pass2_config();
        assert_eq!(p2.parallel, 8);
        assert_eq!(p2.limit, Some(500));
        assert!(p2.skip_constraints);
        assert!(p2.verbose);
        assert_eq!(p2.pg_schema, "myschema");
        assert_eq!(p2.root_table, "myroot");
    }

    /// The wire format stays the one older IHM and worker builds write (#119).
    #[test]
    fn command_and_status_keep_their_wire_names() {
        let line = WorkerCommand {
            cmd: Command::Cancel,
        }
        .to_line();
        assert_eq!(line, b"{\"cmd\":\"cancel\"}\n");
        for (status, name) in [
            (WorkerStatus::Success, "\"success\""),
            (WorkerStatus::Error, "\"error\""),
            (WorkerStatus::Cancelled, "\"cancelled\""),
        ] {
            assert_eq!(serde_json::to_string(&status).unwrap(), name);
        }
    }

    /// The root file goes with a verify mode only, encoded; channel binding when asked (#259).
    #[test]
    fn tls_query_carries_the_root_cert_of_a_verify_mode() {
        assert_eq!(tls_query("prefer", "/ca.pem", false), "sslmode=prefer");
        assert_eq!(
            tls_query("verify-full", "/my ca/ca.pem", true),
            "sslmode=verify%2Dfull&sslrootcert=%2Fmy%20ca%2Fca%2Epem&channel_binding=require"
        );
        assert_eq!(tls_query("verify-ca", "", false), "sslmode=verify%2Dca");
        assert_eq!(
            tls_query("disable", "", true),
            "sslmode=disable",
            "no channel binding without TLS"
        );
    }

    #[test]
    fn result_path_sits_next_to_the_socket() {
        let socket = std::path::Path::new("/tmp/json2sql-abc.sock");
        assert_eq!(
            result_path(socket),
            std::path::Path::new("/tmp/json2sql-abc.json")
        );
    }
}
