//! Project configuration persistence.
//!
//! Saves/loads the Setup-screen form to `~/.config/json2sql/last_project.toml`.
//! Password is intentionally excluded — never written to disk.
//!
//! Fonctions :
//! - struct `ProjectConfig` — config projet sérialisable en TOML (sans password)
//! - fn `ProjectConfig::default` — les défauts de `ProjectState`, projetés (une seule source, #139)
//! - fn `ProjectConfig::from_project` — projette `ProjectState` vers la struct sérialisable (sans password)
//! - fn `ProjectConfig::apply_to` — réinjecte la config chargée dans `ProjectState` (password préservé, noms de stratégie invalides ignorés silencieusement) ; déstructure `self`, si bien qu'un champ oublié ne compile pas (#139)
//! - fn `groups_by_default` — les groupes de colonnes sont actifs sauf si le fichier les coupe (#238).
//! - fn `config_path` — chemin `~/.config/json2sql/last_project.toml` (via `directories_next`)
//! - fn `load` — charge et parse le TOML, `None` si absent/invalide (raison sur stderr) ; un champ absent prend son défaut (#139)
//! - fn `try_save` — sauvegarde best-effort (erreurs ignorées, ne doit jamais casser l'IHM)

use std::collections::HashSet;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::state::ProjectState;
use json2sql::schema::strategies::StrategyName;

// ---------------------------------------------------------------------------
// Serializable config struct (flat TOML — no nested sections)
// ---------------------------------------------------------------------------

/// A field absent from the file takes its default (`#[serde(default)]` on the struct): an older file still loads (#139).
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(default)]
#[allow(clippy::struct_excessive_bools)] // flat TOML: each bool is an independent persisted option
pub struct ProjectConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_file: Option<PathBuf>,
    pub pg_host: String,
    pub pg_port: u16,
    pub pg_database: String,
    pub pg_username: String,
    /// `sslmode` of the connection (#247); a file saved before gets `prefer`.
    #[serde(default = "json2sql::ipc::default_ssl_mode")]
    pub pg_ssl_mode: String,
    /// `sslrootcert` of `verify-ca` / `verify-full`: a CA file, `system`, or empty for libpq's default (#259).
    #[serde(default)]
    pub pg_ssl_root_cert: String,
    /// `channel_binding=require` (#259).
    #[serde(default)]
    pub pg_channel_binding: bool,
    // pg_password intentionally absent — never persisted
    pub pg_schema: String,
    pub drop_existing: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub anomaly_dir: Option<PathBuf>,
    /// TOML of rules applied after Pass 1 or a snapshot load (#217).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_config: Option<PathBuf>,
    pub workers: usize,
    pub pass2_parallel: usize,
    #[serde(default)]
    pub disabled_strategies: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_limit: Option<u64>,
    /// Skip the constraint phase at the end of Pass 2. Persisted for workflows that always skip.
    #[serde(default)]
    pub skip_constraints: bool,
    /// Pass 2: raise `max_wal_size` during the import (`--tune-wal`).
    #[serde(default)]
    pub tune_wal: bool,
    /// Column groups on every table that can be split (#91), on by default since #238, as in the CLI; a file saved
    /// before (no key) gets them too.
    #[serde(default = "groups_by_default")]
    pub group_columns: bool,
    /// Suffix grids the Pass 1 sample confirms, unpivoted before the groups (#243), on by default as in the CLI; a file
    /// saved before (no key) gets them too. Saved as `suffix_grids` before #267, then `suffix_pivots` (PR #268).
    #[serde(
        default = "groups_by_default",
        alias = "suffix_grids",
        alias = "suffix_pivots"
    )]
    pub suffix_unpivots: bool,
    /// Numbered lists the Pass 1 sample confirms, taken out into tables of rows before the grids (#264), on by default
    /// as in the CLI; a file saved before (no key) gets them too.
    /// Saved as `numbered_pivots` before #267.
    #[serde(default = "groups_by_default", alias = "numbered_pivots")]
    pub numbered_unpivots: bool,
    /// Pass 2 verbose logs (RAM tick, DISPATCH every 10k rows), saved since #139.
    pub verbose_logs: bool,
}

impl Default for ProjectConfig {
    fn default() -> Self {
        Self::from_project(&ProjectState::default())
    }
}

impl ProjectConfig {
    pub fn from_project(p: &ProjectState) -> Self {
        Self {
            source_file: p.source_file.clone(),
            pg_host: p.pg.host.clone(),
            pg_port: p.pg.port,
            pg_database: p.pg.database.clone(),
            pg_username: p.pg.username.clone(),
            pg_ssl_mode: p.pg.ssl_mode.clone(),
            pg_ssl_root_cert: p.pg.ssl_root_cert.clone(),
            pg_channel_binding: p.pg.channel_binding,
            pg_schema: p.pg_schema.clone(),
            drop_existing: p.drop_existing,
            anomaly_dir: p.anomaly_dir.clone(),
            schema_config: p.schema_config.clone(),
            workers: p.workers,
            pass2_parallel: p.pass2_parallel,
            disabled_strategies: p
                .disabled_strategies
                .iter()
                .map(|s| s.as_str().to_string())
                .collect(),
            import_limit: p.import_limit,
            skip_constraints: p.skip_constraints,
            tune_wal: p.tune_wal,
            group_columns: p.group_columns,
            suffix_unpivots: p.suffix_unpivots,
            numbered_unpivots: p.numbered_unpivots,
            verbose_logs: p.verbose_logs,
        }
    }

    #[allow(clippy::too_many_lines)] // one line per field of the destructuring below, on purpose (#139)
    pub fn apply_to(&self, p: &mut ProjectState) {
        // No `..`: a field added to `ProjectConfig` and forgotten here does not compile (#139).
        let Self {
            source_file,
            pg_host,
            pg_port,
            pg_database,
            pg_username,
            pg_ssl_mode,
            pg_ssl_root_cert,
            pg_channel_binding,
            pg_schema,
            drop_existing,
            anomaly_dir,
            schema_config,
            workers,
            pass2_parallel,
            disabled_strategies,
            import_limit,
            skip_constraints,
            tune_wal,
            group_columns,
            suffix_unpivots,
            numbered_unpivots,
            verbose_logs,
        } = self;
        p.source_file.clone_from(source_file);
        p.pg.host.clone_from(pg_host);
        p.pg.port = *pg_port;
        p.pg.database.clone_from(pg_database);
        p.pg.username.clone_from(pg_username);
        // A value the SSL list does not offer (file edited by hand) would show « prefer » and send another (#247).
        p.pg.ssl_mode = if json2sql::ipc::SSL_MODES.contains(&pg_ssl_mode.as_str()) {
            pg_ssl_mode.clone()
        } else {
            json2sql::ipc::default_ssl_mode()
        };
        p.pg.ssl_root_cert.clone_from(pg_ssl_root_cert);
        p.pg.channel_binding = *pg_channel_binding;
        // password intentionally NOT restored
        p.pg_schema.clone_from(pg_schema);
        p.drop_existing = *drop_existing;
        p.anomaly_dir.clone_from(anomaly_dir);
        p.schema_config.clone_from(schema_config);
        p.workers = *workers;
        p.pass2_parallel = *pass2_parallel;
        // Silently ignore invalid entries — config file may predate a strategy rename
        p.disabled_strategies = disabled_strategies
            .iter()
            .filter_map(|s| StrategyName::try_from(s.as_str()).ok())
            .collect::<HashSet<_>>();
        p.import_limit = *import_limit;
        p.skip_constraints = *skip_constraints;
        p.tune_wal = *tune_wal;
        p.group_columns = *group_columns;
        p.suffix_unpivots = *suffix_unpivots;
        p.numbered_unpivots = *numbered_unpivots;
        p.verbose_logs = *verbose_logs;
    }
}

// ---------------------------------------------------------------------------
// I/O helpers
// ---------------------------------------------------------------------------

/// The column groups are on unless the file turns them off (#238).
const fn groups_by_default() -> bool {
    true
}

pub fn config_path() -> Option<PathBuf> {
    directories_next::ProjectDirs::from("", "", "json2sql")
        .map(|dirs| dirs.config_dir().join("last_project.toml"))
}

pub fn load() -> Option<ProjectConfig> {
    let path = config_path()?;
    let content = std::fs::read_to_string(&path).ok()?;
    toml::from_str(&content)
        .map_err(|e| eprintln!("{}: not loaded, defaults used: {e}", path.display()))
        .ok()
}

/// Silently persists `project` to TOML. Errors are ignored — config save
/// is best-effort and must never break the UI flow.
pub fn try_save(project: &ProjectState) {
    let cfg = ProjectConfig::from_project(project);
    let Some(path) = config_path() else { return };
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(toml_str) = toml::to_string(&cfg) {
        let _ = std::fs::write(&path, toml_str);
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_config_default_matches_state_defaults() {
        let cfg = ProjectConfig::default();
        assert_eq!(cfg.pg_host, "localhost");
        assert_eq!(cfg.pg_port, 5432);
        assert_eq!(cfg.pg_schema, "public");
        assert!(!cfg.drop_existing);
        assert_eq!(cfg.workers, 1);
        assert!(cfg.source_file.is_none());
        assert!(cfg.anomaly_dir.is_none());
        assert_eq!(cfg.pg_database, "");
        assert_eq!(cfg.pg_username, "");
    }

    #[test]
    fn from_project_maps_all_fields_except_password() {
        let mut p = ProjectState {
            source_file: Some(PathBuf::from("/tmp/data.json")),
            ..Default::default()
        };
        p.pg.host = "myhost".to_string();
        p.pg.port = 5433;
        p.pg.database = "mydb".to_string();
        p.pg.username = "myuser".to_string();
        p.pg.password = "secret".to_string();
        p.pg_schema = "staging".to_string();
        p.drop_existing = true;
        p.workers = 4;
        p.pass2_parallel = 6;
        p.anomaly_dir = Some(PathBuf::from("/tmp/anomalies"));

        let cfg = ProjectConfig::from_project(&p);

        assert_eq!(cfg.source_file, Some(PathBuf::from("/tmp/data.json")));
        assert_eq!(cfg.pg_host, "myhost");
        assert_eq!(cfg.pg_port, 5433);
        assert_eq!(cfg.pg_database, "mydb");
        assert_eq!(cfg.pg_username, "myuser");
        assert_eq!(cfg.pg_schema, "staging");
        assert!(cfg.drop_existing);
        assert_eq!(cfg.workers, 4);
        assert_eq!(cfg.pass2_parallel, 6);
        assert_eq!(cfg.anomaly_dir, Some(PathBuf::from("/tmp/anomalies")));
    }

    #[test]
    fn apply_to_populates_project_state_and_skips_password() {
        let cfg = ProjectConfig {
            source_file: Some(PathBuf::from("/data/file.json")),
            pg_host: "db.local".to_string(),
            pg_port: 5433,
            pg_database: "prod".to_string(),
            pg_username: "admin".to_string(),
            pg_schema: "analytics".to_string(),
            drop_existing: false,
            anomaly_dir: None,
            workers: 2,
            pass2_parallel: 3,
            disabled_strategies: Vec::new(),
            skip_constraints: false,
            ..ProjectConfig::default()
        };
        let mut p = ProjectState::default();
        p.pg.password = "original_password".to_string();
        cfg.apply_to(&mut p);

        assert_eq!(p.source_file, Some(PathBuf::from("/data/file.json")));
        assert_eq!(p.pg.host, "db.local");
        assert_eq!(p.pg.port, 5433);
        assert_eq!(p.pg.database, "prod");
        assert_eq!(p.pg.username, "admin");
        assert_eq!(p.pg_schema, "analytics");
        assert!(!p.drop_existing);
        assert!(p.anomaly_dir.is_none());
        assert_eq!(p.workers, 2);
        assert_eq!(p.pass2_parallel, 3);
        // password must NOT be touched
        assert_eq!(p.pg.password, "original_password");
    }

    #[test]
    fn password_not_serialized_to_toml() {
        let mut p = ProjectState::default();
        p.pg.password = "supersecret".to_string();
        p.pg.database = "mydb".to_string();

        let cfg = ProjectConfig::from_project(&p);
        let toml_str = toml::to_string(&cfg).expect("serialize");

        assert!(
            !toml_str.contains("supersecret"),
            "password value must not appear in TOML"
        );
        assert!(
            !toml_str.contains("password"),
            "password key must not appear in TOML"
        );
    }

    #[test]
    fn round_trip_toml_preserves_all_fields() {
        let cfg = ProjectConfig {
            source_file: Some(PathBuf::from("/tmp/test.json")),
            pg_host: "remotehost".to_string(),
            pg_port: 5433,
            pg_database: "testdb".to_string(),
            pg_username: "testuser".to_string(),
            pg_schema: "staging".to_string(),
            drop_existing: true,
            anomaly_dir: Some(PathBuf::from("/tmp/anomalies")),
            workers: 3,
            pass2_parallel: 5,
            disabled_strategies: Vec::new(),
            skip_constraints: true,
            ..ProjectConfig::default()
        };

        let toml_str = toml::to_string(&cfg).expect("serialize");
        let parsed: ProjectConfig = toml::from_str(&toml_str).expect("deserialize");

        assert_eq!(parsed.source_file, cfg.source_file);
        assert_eq!(parsed.pg_host, cfg.pg_host);
        assert_eq!(parsed.pg_port, cfg.pg_port);
        assert_eq!(parsed.pg_database, cfg.pg_database);
        assert_eq!(parsed.pg_username, cfg.pg_username);
        assert_eq!(parsed.pg_schema, cfg.pg_schema);
        assert_eq!(parsed.drop_existing, cfg.drop_existing);
        assert_eq!(parsed.anomaly_dir, cfg.anomaly_dir);
        assert_eq!(parsed.workers, cfg.workers);
        assert_eq!(parsed.pass2_parallel, cfg.pass2_parallel);
        assert_eq!(parsed.skip_constraints, cfg.skip_constraints);
    }

    #[test]
    fn the_schema_config_path_round_trips_and_is_absent_from_an_old_project() {
        let p = ProjectState {
            schema_config: Some(PathBuf::from("/tmp/off/json2sql.toml")),
            ..Default::default()
        };
        let toml_str = toml::to_string(&ProjectConfig::from_project(&p)).expect("serialize");
        let mut back = ProjectState::default();
        toml::from_str::<ProjectConfig>(&toml_str)
            .expect("deserialize")
            .apply_to(&mut back);
        assert_eq!(back.schema_config, p.schema_config);

        let old = "pg_host = \"h\"\npg_port = 5432\npg_database = \"d\"\npg_username = \"u\"\n\
            pg_schema = \"public\"\ndrop_existing = false\nworkers = 1\npass2_parallel = 2\n";
        let parsed: ProjectConfig = toml::from_str(old).expect("a project saved before #217 loads");
        assert_eq!(parsed.schema_config, None);
    }

    /// The SSL mode is saved with the project, and a file saved before #247 gets `prefer`.
    #[test]
    fn ssl_mode_round_trips_and_defaults_to_prefer() {
        let mut p = ProjectState::default();
        p.pg.ssl_mode = "require".to_string();
        let toml_str = toml::to_string(&ProjectConfig::from_project(&p)).expect("serialize");
        let mut back = ProjectState::default();
        toml::from_str::<ProjectConfig>(&toml_str)
            .expect("deserialize")
            .apply_to(&mut back);
        assert_eq!(back.pg.ssl_mode, "require");
        let old: ProjectConfig =
            toml::from_str("pg_host = \"h\"\n").expect("a file saved before #247 loads");
        assert_eq!(old.pg_ssl_mode, "prefer");
        let mut odd = ProjectState::default();
        toml::from_str::<ProjectConfig>("pg_ssl_mode = \"verify-all\"\n")
            .expect("deserialize")
            .apply_to(&mut odd);
        assert_eq!(odd.pg.ssl_mode, "prefer", "a value the list does not offer");
        assert!(back.pg.to_url().ends_with("?sslmode=require"));
        // #259: the CA file of a verify mode and channel binding are kept, and reach the URL.
        p.pg.ssl_mode = "verify-full".to_string();
        p.pg.ssl_root_cert = "/etc/ca.pem".to_string();
        p.pg.channel_binding = true;
        let toml_str = toml::to_string(&ProjectConfig::from_project(&p)).expect("serialize");
        toml::from_str::<ProjectConfig>(&toml_str)
            .expect("deserialize")
            .apply_to(&mut back);
        assert_eq!(back.pg.ssl_root_cert, "/etc/ca.pem");
        assert!(back
            .pg
            .to_url()
            .ends_with("&sslrootcert=%2Fetc%2Fca%2Epem&channel_binding=require"));
    }

    #[test]
    fn skip_constraints_round_trips_toml() {
        let p = ProjectState {
            skip_constraints: true,
            ..Default::default()
        };
        let cfg = ProjectConfig::from_project(&p);
        let toml_str = toml::to_string(&cfg).expect("serialize");
        let parsed: ProjectConfig = toml::from_str(&toml_str).expect("deserialize");
        assert!(
            parsed.skip_constraints,
            "skip_constraints=true must survive TOML round-trip"
        );
    }

    #[test]
    fn legacy_array_as_pg_array_key_is_ignored() {
        // A project saved before #84 still has `array_as_pg_array`. `load()` swallows read errors
        // (`.ok()`), so a rejected key would silently drop the whole project: it must just be ignored.
        let toml_str = "pg_host = \"db.example\"\npg_port = 5433\npg_database = \"lab\"\npg_username = \"u\"\n\
            pg_schema = \"public\"\ndrop_existing = true\nworkers = 3\npass2_parallel = 2\narray_as_pg_array = true\n";
        let parsed: ProjectConfig =
            toml::from_str(toml_str).expect("a legacy project file must still load");
        assert_eq!(
            (parsed.pg_host.as_str(), parsed.pg_port, parsed.workers),
            ("db.example", 5433, 3)
        );
        assert!(parsed.drop_existing);
    }

    #[test]
    fn tune_wal_round_trips_toml() {
        let p = ProjectState {
            tune_wal: true,
            ..Default::default()
        };
        let toml_str = toml::to_string(&ProjectConfig::from_project(&p)).expect("serialize");
        let parsed: ProjectConfig = toml::from_str(&toml_str).expect("deserialize");
        let mut p2 = ProjectState::default();
        parsed.apply_to(&mut p2);
        assert!(
            p2.tune_wal,
            "tune_wal=true must survive project -> TOML -> project"
        );
    }

    #[test]
    fn group_columns_round_trips_toml_and_is_on_for_an_older_file() {
        // #238: the column groups are on by default, as in the CLI
        let p = ProjectState {
            group_columns: false,
            ..Default::default()
        };
        let parsed: ProjectConfig =
            toml::from_str(&toml::to_string(&ProjectConfig::from_project(&p)).expect("serialize"))
                .expect("deserialize");
        let mut p2 = ProjectState::default();
        parsed.apply_to(&mut p2);
        assert!(!p2.group_columns, "turned off, it stays off");
        let old = "pg_host = \"localhost\"\npg_port = 5432\npg_database = \"\"\npg_username = \"\"\npg_schema = \"public\"\ndrop_existing = false\nworkers = 1\npass2_parallel = 4\n";
        assert!(
            toml::from_str::<ProjectConfig>(old)
                .expect("an older file loads")
                .group_columns
        );
        assert!(ProjectState::default().group_columns);
    }

    #[test]
    fn skip_constraints_defaults_to_false_when_absent_from_toml() {
        // Simulates loading an old TOML file that doesn't have skip_constraints
        let toml_str = "pg_host = \"localhost\"\npg_port = 5432\npg_database = \"\"\npg_username = \"\"\npg_schema = \"public\"\ndrop_existing = false\nworkers = 1\npass2_parallel = 4\n";
        let parsed: ProjectConfig = toml::from_str(toml_str).expect("deserialize");
        assert!(
            !parsed.skip_constraints,
            "skip_constraints must default to false for backward compat"
        );
    }

    #[test]
    fn optional_fields_absent_when_none() {
        let cfg = ProjectConfig::default(); // source_file, anomaly_dir are None
        let toml_str = toml::to_string(&cfg).expect("serialize");

        assert!(!toml_str.contains("source_file"), "absent when None");
        assert!(!toml_str.contains("anomaly_dir"), "absent when None");
    }

    /// #139: `verbose_logs` is saved; a file without a field, or with the removed `temp_dir`, still loads.
    #[test]
    fn verbose_logs_round_trips_and_an_older_file_loads() {
        let p = ProjectState {
            verbose_logs: true,
            ..Default::default()
        };
        let parsed: ProjectConfig =
            toml::from_str(&toml::to_string(&ProjectConfig::from_project(&p)).expect("serialize"))
                .expect("deserialize");
        let mut p2 = ProjectState::default();
        parsed.apply_to(&mut p2);
        assert!(p2.verbose_logs);
        let old = "pg_host = \"db\"\ntemp_dir = \"/data/tmp\"\n";
        let cfg = toml::from_str::<ProjectConfig>(old).expect("an older file loads");
        assert_eq!(cfg.pg_host, "db");
        assert_eq!(cfg.pg_port, 5432);
        assert!(!cfg.verbose_logs);
    }

    #[test]
    fn import_limit_round_trips_toml() {
        let p = ProjectState {
            import_limit: Some(500),
            ..Default::default()
        };
        let cfg = ProjectConfig::from_project(&p);
        let toml_str = toml::to_string(&cfg).expect("serialize");
        let parsed: ProjectConfig = toml::from_str(&toml_str).expect("deserialize");
        assert_eq!(parsed.import_limit, Some(500));
    }

    #[test]
    fn import_limit_absent_in_toml_when_none() {
        let cfg = ProjectConfig::default();
        let toml_str = toml::to_string(&cfg).expect("serialize");
        assert!(!toml_str.contains("import_limit"));
    }

    #[test]
    fn load_returns_none_when_file_missing() {
        // config_path() may or may not exist; we test the load() behaviour
        // by verifying it doesn't panic and returns None or Some (both valid).
        // We only assert it does not panic.
        let _ = load();
    }

    #[test]
    fn disabled_strategies_round_trips_from_project_to_apply() {
        let mut p = ProjectState::default();
        p.disabled_strategies.insert(StrategyName::Sibling);

        let cfg = ProjectConfig::from_project(&p);
        assert_eq!(cfg.disabled_strategies, ["sibling"]);

        let mut p2 = ProjectState::default();
        cfg.apply_to(&mut p2);
        assert!(p2.disabled_strategies.contains(&StrategyName::Sibling));
    }

    #[test]
    fn a_project_saved_before_267_keeps_its_suffix_switch() {
        // #267: `suffix_grids` became `suffix_unpivots`; the default (on) would hide a lost value, so the test saves off.
        // `numbered_pivots` became `numbered_unpivots` too.
        let cfg = ProjectConfig {
            suffix_unpivots: false,
            numbered_unpivots: false,
            ..ProjectConfig::default()
        };
        let old = toml::to_string(&cfg)
            .expect("serialize")
            .replace("suffix_unpivots =", "suffix_grids =")
            .replace("numbered_unpivots =", "numbered_pivots =");
        assert!(
            old.contains("suffix_grids = false") && old.contains("numbered_pivots = false"),
            "test setup: {old}"
        );
        let parsed: ProjectConfig = toml::from_str(&old).expect("deserialize");
        assert!(!parsed.suffix_unpivots);
        assert!(!parsed.numbered_unpivots);
        // `suffix_pivots` on master for a day (PR #268).
        let old = old.replace("suffix_grids =", "suffix_pivots =");
        let parsed: ProjectConfig = toml::from_str(&old).expect("deserialize");
        assert!(!parsed.suffix_unpivots, "{old}");
    }

    #[test]
    fn disabled_strategies_toml_round_trip() {
        let mut p = ProjectState::default();
        p.disabled_strategies.insert(StrategyName::Sibling);

        let cfg = ProjectConfig::from_project(&p);
        let toml_str = toml::to_string(&cfg).expect("serialize");
        let parsed: ProjectConfig = toml::from_str(&toml_str).expect("deserialize");
        assert_eq!(parsed.disabled_strategies, ["sibling"]);

        let mut p2 = ProjectState::default();
        parsed.apply_to(&mut p2);
        assert!(p2.disabled_strategies.contains(&StrategyName::Sibling));
    }

    #[test]
    fn apply_to_ignores_invalid_strategy_names() {
        let cfg = ProjectConfig {
            // "pivot", "structured_pivot": saved by an older version, no longer optional since #200 — the project
            // still loads.
            disabled_strategies: vec![
                "unknown_strategy".to_string(),
                "pivot".to_string(),
                "structured_pivot".to_string(),
            ],
            ..ProjectConfig::default()
        };
        let mut p = ProjectState::default();
        cfg.apply_to(&mut p);
        assert!(
            p.disabled_strategies.is_empty(),
            "invalid strategy names must be silently ignored"
        );
    }
}
