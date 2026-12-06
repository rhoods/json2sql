//! Application state — persisted UI state, per-pass progress, and `PostgreSQL` connection config.
//!
//! `AppState` is the root state tree threaded through every screen via `Signal<AppState>`.
//! Sub-states: `ProjectState` (Setup + PG config), `SchemaState` (Analysis/Strategy/Preview),
//! `ImportState` (Pass 2 progress), `UiState` (reserved). Table-selection logic
//! (`apply_click`/`apply_shift_click`/`select_children_visible`) lives in [`selection`];
//! Jaccard display info for the Strategy screen lives in `crate::screens::strategy`.
//!
//! Fonctions :
//! - enum `AppScreen` — écran courant de l'IHM (routing)
//! - struct `PgConfig` — paramètres de connexion `PostgreSQL` (password zeroïsé au drop)
//! - fn `PgConfig::drop` — zeroïse le password en mémoire à la destruction
//! - fn `PgConfig::default` — valeurs par défaut (host localhost, port 5432)
//! - fn `PgConfig::to_url` — construit l'URL de connexion Postgres (retour `Zeroizing<String>`)
//! - fn `PgConfig::is_complete` — vérifie que les champs de connexion sont renseignés
//! - fn `format_bytes` — formate un nombre d'octets en unités SI lisibles
//! - fn `pass1_registry_config` — seuils de la Pass 1 de l'IHM, pour la Pass 1 et le split d'un snapshot chargé (#200)
//! - struct `Derived` — le schéma montré et importé, dérivé de la Pass 1 et du TOML du projet (#217 U2)
//! - struct `Pass1Layer` — la couche Pass 1 que lit `derive` : tables, statistiques, échantillon
//! - fn `auto_steps` — les étapes automatiques d'avant le split que règlent les cases de Setup : grilles de suffixes, listes numérotées (#264)
//! - fn `derive` — Pass 1 → TOML → listes numérotées, grilles, groupes automatiques → split, sur des copies (la Pass 1 ne change jamais) ; le split a lieu même si le TOML échoue
//! - fn `choice_name` — la `strategy` du TOML d'un choix de l'écran Strategy (#217 U3)
//! - fn `already_split` — l'avertissement d'un ancien snapshot de l'IHM, déjà coupé (une table `AutoSplit`, #217 U5)
//! - fn `read_toml_doc` — lit le TOML du projet en document (refusé s'il n'est pas du TOML ou pas une config de schéma)
//! - struct `Pass1Progress` — état de progression de la Pass 1 (compteurs + logs)
//! - fn `Pass1Progress::push_log` — ajoute une ligne au ring-buffer de logs
//! - struct `Pass2Progress` — état de progression de la Pass 2 (compteurs, phases DDL/streaming/contraintes)
//! - fn `Pass2Progress::push_log` — ajoute une ligne au ring-buffer de logs
//! - struct `ProjectState` — état de l'écran Setup (source, config PG, options avancées)
//! - fn `ProjectState::default` — valeurs par défaut (host localhost, `pass2_parallel` selon CPU)
//! - fn `ProjectState::is_complete` — vérifie que la source + la config PG sont prêtes pour un import
//! - struct `SchemaState` — état des écrans Analysis/Strategy/Preview (schémas, overrides, sélection)
//! - fn `SchemaState::set_pass1` — pose la couche Pass 1 (avant TOML et split, #217 U2)
//! - fn `SchemaState::next_generation` — numéro d'un nouveau recalcul (#217 U3)
//! - fn `SchemaState::recomputing` — un recalcul demandé n'est pas encore affiché (#217)
//! - fn `SchemaState::recompute_failed` — le recalcul a échoué : il ne tourne plus (#217)
//! - fn `SchemaState::set_derived_for` — pose un recalcul sauf si un plus récent a été demandé depuis (#217 U3)
//! - fn `SchemaState::set_derived` — remplace le schéma montré par celui dérivé (#217 U2)
//! - fn `SchemaState::clear` — réinitialise l'état schéma (nouveau fichier / annulation)
//! - struct `ImportState` — état de l'écran Import (progression Pass 2)
//! - struct `UiState` — état de layout réservé (largeurs de panneaux, à venir)
//! - struct `AppState` — état racine partagé entre tous les écrans via `Signal<AppState>`
//! - fn `AppState::project_saved` — le projet enregistré : son TOML, et le fichier de sa Pass 1 quand il a été écrit (#217)
//! - fn `AppState::discard_toml_edits` — le TOML du projet remis tel que sur le disque quand il a des choix non enregistrés (#217)
//! - fn `AppState::load_snapshot` — recharge un `SchemaSnapshot` sauvegardé (dédoublonne les tables)
//! - fn `AppState::take_choices` — les choix d'un ancien snapshot de l'IHM vont dans le TOML du projet (#217)
//! - fn `AppState::check_source` — compare la source du projet à celle du snapshot : source reprise s'il n'y en a pas, avertissement sinon (#217 U4)
//! - fn `AppState::source_changed` — autre fichier source choisi : le TOML reste, avertissement si un schéma est en mémoire (#217 U4)
//! - fn `AppState::pass1_snapshot` — la Pass 1 du projet en snapshot, sans aucun choix : ce qu'écrit « Save project as » (#217 U4)
//! - fn `AppState::clear_snapshot` — retire un snapshot chargé, revient au flux Pass 1 par défaut
//! - fn `AppState::ready_to_start` — vrai si le projet est prêt à lancer un import
//! - fn `AppState::cancel` — annule la tâche en cours, tue le worker, réinitialise l'état transitoire
//! - fn `AppState::cancel_import` — annule l'import en cours : le worker s'arrête, le schéma et les choix restent, retour à Preview (#70)
//! - fn `AppState::stop_import` — arrête le worker de l'import et remet sa progression à zéro
//! - fn `AppState::start_analysis` — nouvelle analyse depuis Setup : la Pass 1 repart de zéro (#140)
//! - fn `AppState::worker_exited` — oublie le worker terminé et son socket : le prochain import en lance un neuf (#140)
//! - fn `AppState::apply_worker_result` — applique le résultat lu depuis le fichier JSON du worker
//! - fn `AppState::apply_progress_event` — dispatch un `ProgressEvent` vers l'état correspondant

use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

use json2sql::io::progress_event::ProgressEvent;
use json2sql::schema::config::ConfigWarning;
use json2sql::schema::finalizer::OverflowWarning;
use json2sql::schema::naming::{ColumnCollision, TruncatedName};
use json2sql::schema::stats::ColumnStats;
use json2sql::schema::strategies::StrategyName;
use json2sql::schema::table_schema::{TableSchema, UserOverride};
use urlencoding::encode;
use zeroize::{Zeroize, Zeroizing};

use crate::worker_client::WorkerKillHandle;

mod project_toml;
mod selection;
pub use project_toml::{
    new_project_toml, project_pass1_path, project_snapshot, save_project, set_table_grid,
    set_table_groups, set_table_strategy, toml_grid, toml_strategies,
};
pub use selection::select_children_visible;

// ---------------------------------------------------------------------------
// Screen navigation
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub enum AppScreen {
    #[default]
    Setup,
    Analysis,
    Strategy,
    Preview,
    Import,
    /// Active worker subprocess detected at startup — show "reprendre ?" screen.
    Resume,
}

// ---------------------------------------------------------------------------
// PostgreSQL connection config
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct PgConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    /// `sslmode` added to the URL, one of `SSL_MODES` (#247, #259).
    pub ssl_mode: String,
    /// `sslrootcert` of `verify-ca` / `verify-full`: a CA file, `system`, or empty for `~/.postgresql/root.crt` (#259).
    pub ssl_root_cert: String,
    /// `channel_binding=require` (#259).
    pub channel_binding: bool,
}

impl Drop for PgConfig {
    fn drop(&mut self) {
        self.password.zeroize();
    }
}

impl Default for PgConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_string(),
            port: 5432,
            database: String::new(),
            username: String::new(),
            password: String::new(),
            ssl_mode: json2sql::ipc::default_ssl_mode(),
            ssl_root_cert: String::new(),
            channel_binding: false,
        }
    }
}

impl PgConfig {
    /// Build a postgres connection URL from the config fields.
    /// All user-provided components are percent-encoded to handle special characters.
    ///
    /// Returns `Zeroizing<String>` so the heap allocation containing the password
    /// is overwritten when the value is dropped, not only when `PgConfig` itself
    /// is dropped (which would be too late for URL copies passed to `connect()`).
    pub fn to_url(&self) -> Zeroizing<String> {
        // IPv6 addresses must be bracketed; encode host for all other special chars.
        let host = if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]", encode(&self.host))
        } else {
            encode(&self.host).into_owned()
        };

        Zeroizing::new(format!(
            "postgres://{}:{}@{}:{}/{}?{}",
            encode(&self.username),
            encode(&self.password),
            host,
            self.port,
            encode(&self.database),
            json2sql::ipc::tls_query(&self.ssl_mode, &self.ssl_root_cert, self.channel_binding)
        ))
    }

    pub const fn is_complete(&self) -> bool {
        !self.host.is_empty()
            && !self.database.is_empty()
            && !self.username.is_empty()
            && self.port != 0
    }
}

/// Maximum log lines kept in memory per pass (ring-buffer via `VecDeque`).
const LOG_MAX: usize = 500;

/// Format a byte count as a human-readable string using SI units (powers of 1 000).
/// Shows KB for < 1 MB so sub-megabyte values are never displayed as "0 MB".
#[allow(clippy::cast_precision_loss)]
pub fn format_bytes(b: u64) -> String {
    if b >= 1_000_000_000 {
        format!("{:.1} GB", b as f64 / 1_000_000_000.0)
    } else if b >= 1_000_000 {
        format!("{} MB", b / 1_000_000)
    } else {
        format!("{} KB", b / 1_000)
    }
}

/// The Pass 1 layer that `derive` reads: its tables, their statistics and its sample of rows (#217).
pub struct Pass1Layer<'a> {
    pub schemas: &'a [TableSchema],
    pub stats: &'a [ColumnStats],
    pub samples: &'a [json2sql::schema::grouping::sample::StoredSample],
}

/// The schema the UI shows and imports, derived from the Pass 1 and the TOML of the project (#217 U2).
pub struct Derived {
    pub schemas: Vec<TableSchema>,
    pub stats: Vec<ColumnStats>,
    /// Tables the split converted to JSONB (over the 1600-column limit).
    pub overflow: Vec<OverflowWarning>,
    /// The warnings of the TOML, or why it did not apply (the split ran anyway).
    pub warnings: Result<Vec<ConfigWarning>, String>,
    /// The suffix grid decided for each table, applied or not (#199): what the Strategy screen shows.
    pub grids: json2sql::schema::grouping::auto::GridDecisions,
}

/// The automatic steps of the project before the split (#243, #264), as the Setup switches set them.
#[must_use]
pub const fn auto_steps(project: &ProjectState) -> json2sql::schema::grouping::auto::AutoSteps {
    json2sql::schema::grouping::auto::AutoSteps {
        suffix_unpivots: project.suffix_unpivots,
        numbered_unpivots: project.numbered_unpivots,
    }
}

/// The Pass 1 schema (before the TOML and the split), then the TOML of the project, then the automatic column groups
/// (`all_groups`: the Setup switch, like `--group-columns`; before them the suffix grids the sample confirms, when
/// `steps.suffix_unpivots`, like `--no-suffix-unpivots` off, #243, and before those the numbered lists, when
/// `steps.numbered_unpivots`, #264), then the split: the order of the CLI (#200, #217, #238). Works on
/// clones, so that the Pass 1 stays as it is and deriving again gives the same result. The
/// split runs even when the TOML does not apply, so that the Pass 1 is never lost.
pub fn derive(
    pass1: &Pass1Layer<'_>,
    toml: &toml_edit::Document,
    registry: &json2sql::schema::registry::RegistryConfig,
    all_groups: bool,
    steps: json2sql::schema::grouping::auto::AutoSteps,
) -> Derived {
    let mut schemas = pass1.schemas.to_vec();
    let mut stats = pass1.stats.to_vec();
    let config = toml::from_str::<json2sql::schema::config::SchemaConfig>(&toml.to_string())
        .map_err(|e| e.to_string());
    let mut warnings = config.as_ref().map_err(Clone::clone).and_then(|config| {
        json2sql::schema::config::apply_config(&mut schemas, &mut stats, config)
            .map_err(|e| e.to_string())
    });
    // The automatic groups, then the split, as in the CLI (#91, #217 U3, #238).
    let (overflow, more, grids) = json2sql::schema::grouping::auto::split_with_groups(
        &mut schemas,
        &mut stats,
        pass1.samples,
        config.as_ref().ok(),
        registry,
        (all_groups, &[]),
        steps,
    );
    if let Ok(w) = warnings.as_mut() {
        w.extend(more);
    }
    Derived {
        schemas,
        stats,
        overflow,
        warnings,
        grids,
    }
}

/// The `strategy` of the TOML for a choice of the Strategy screen; `None` for `Flatten`, which no button makes and
/// which needs its `prefix` and `max_depth` keys.
pub const fn choice_name(choice: &UserOverride) -> Option<&'static str> {
    match choice {
        UserOverride::Columns => Some("columns"),
        UserOverride::Unpivot => Some("unpivot"),
        UserOverride::Jsonb => Some("jsonb"),
        UserOverride::Skip => Some("skip"),
        UserOverride::Flatten { .. } => None,
    }
}

/// The warning for a snapshot saved after the split, as the UI did before #217 (an `AutoSplit` table: only the split
/// makes one): its choices go to the TOML, but a grid of the TOML cannot apply to its split tables (#217 U5).
fn already_split(schemas: &[TableSchema]) -> Option<String> {
    schemas
        .iter()
        .any(|t| matches!(t.inferred_strategy, json2sql::schema::table_schema::InferredStrategy::AutoSplit { .. }))
        .then(|| {
            "this snapshot was saved by an older json2sql-ui, already split: its choices are now in the TOML (save \
             the project), but a grid of the TOML (suffix_columns, prefix_columns) cannot apply to its split tables: \
             run Pass 1 again for that"
                .to_string()
        })
}

/// The TOML at `path` as the project document: refused when it is not TOML, or not a schema config (#217).
pub fn read_toml_doc(path: &std::path::Path) -> Result<toml_edit::Document, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    toml::from_str::<json2sql::schema::config::SchemaConfig>(&text).map_err(|e| e.to_string())?;
    text.parse::<toml_edit::Document>()
        .map_err(|e| e.to_string())
}

// ---------------------------------------------------------------------------
// Pass 1 runner defaults
// ---------------------------------------------------------------------------

/// Column count above which a table is flagged as "wide": the threshold of the split, the same as the CLI (#112).
pub const PASS1_WIDE_COLUMN_THRESHOLD: usize =
    json2sql::schema::registry::RegistryConfig::DEFAULT_WIDE_COLUMN_THRESHOLD;

/// The Pass 1 thresholds of the UI, those of the CLI (#112), with the strategies the project disables: for the
/// Pass 1 itself and for the split of the wide tables of a loaded snapshot (#200).
pub const fn pass1_registry_config(
    disabled_strategies: std::collections::HashSet<json2sql::schema::strategies::StrategyName>,
) -> json2sql::schema::registry::RegistryConfig {
    json2sql::schema::registry::RegistryConfig::standard(disabled_strategies)
}

// ---------------------------------------------------------------------------
// Pass 1 progress (fed by ProgressEvent stream)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct Pass1Progress {
    pub rows_scanned: u64,
    pub bytes_read: u64,
    pub total_bytes: u64,
    pub tables_count: usize,
    pub columns_count: usize,
    pub log_lines: VecDeque<String>,
    pub done: bool,
}

impl Pass1Progress {
    pub fn push_log(&mut self, line: String) {
        if self.log_lines.len() >= LOG_MAX {
            self.log_lines.pop_front();
        }
        self.log_lines.push_back(line);
    }
}

// ---------------------------------------------------------------------------
// Pass 2 progress
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
#[allow(clippy::struct_excessive_bools)]
pub struct Pass2Progress {
    pub rows_processed: u64,
    pub bytes_read: u64,
    pub total_bytes: u64,
    /// Per-table row counts for the right panel.
    pub rows_per_table: std::collections::HashMap<String, u64>,
    pub log_lines: VecDeque<String>,
    pub done: bool,
    pub total_anomalies: u64,
    /// Per-table anomaly counts populated from `Pass2AnomalyUpdate` events.
    pub anomaly_counts_per_table: std::collections::HashMap<String, u64>,
    /// FK constraints that failed after import (non-fatal; PK failures are errors).
    pub constraint_warning_count: u64,
    /// Folder of this run's anomaly files, from `Pass2Done` (#71).
    pub anomaly_dir: Option<std::path::PathBuf>,
    // DDL phase (CREATE TABLE before data load)
    pub ddl_table_count: usize,
    pub ddl_done: usize,
    pub ddl_complete: bool,
    /// True once all workers have finished COPY — set on `ConstraintsStart`.
    /// Used to show Phase A and Phase B as complete independently of constraints.
    pub copy_complete: bool,
    // Constraints phase (PK + FK after data load)
    pub constraints_total: usize,
    pub constraints_done: usize,
    pub constraints_complete: bool,
    /// True when the import was run with `skip_constraints = true` — Phase D shows "Skipped".
    pub constraints_skipped: bool,
}

impl Pass2Progress {
    pub fn push_log(&mut self, line: String) {
        if self.log_lines.len() >= LOG_MAX {
            self.log_lines.pop_front();
        }
        self.log_lines.push_back(line);
    }
}

// ---------------------------------------------------------------------------
// ProjectState — Screen 1 (Setup) + global project config
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)] // always constructed via named-field literal or Default, never positionally — no argument-order risk
pub struct ProjectState {
    pub source_file: Option<PathBuf>,
    pub pg: PgConfig,
    /// Target `PostgreSQL` schema (default: "public").
    pub pg_schema: String,
    /// Drop and recreate tables before import (destructive — clean slate).
    pub drop_existing: bool,
    /// Optional directory where anomaly NDJSON files are streamed during Pass 2.
    pub anomaly_dir: Option<PathBuf>,
    /// TOML of rules (`--schema-config`) applied after Pass 1 or a snapshot load, before the split (#217).
    pub schema_config: Option<PathBuf>,
    /// The document of `schema_config`, kept in memory (empty without one): what the derived schema applies (#217 U2).
    pub toml_doc: toml_edit::Document,
    /// The TOML was changed since it was loaded or saved (Strategy, an older snapshot converted): the project must be
    /// saved before the import (#217 U4).
    pub toml_dirty: bool,
    /// True while the "Test connection" check is in flight.
    pub pg_testing: bool,
    /// Some(true/false) after the test completes.
    pub pg_ok: Option<bool>,
    /// Connection error details when the PG health check fails.
    pub pg_error: Option<String>,
    /// Number of worker threads for Pass 1 schema inference (1 = sequential).
    pub workers: usize,
    /// Number of parallel `PostgreSQL` connections for Pass 2 COPY.
    pub pass2_parallel: usize,
    /// Optional strategies disabled before analysis. Empty set = all strategies active (default).
    pub disabled_strategies: HashSet<StrategyName>,
    /// Stop pass 2 after this many root objects. None = full import (default).
    pub import_limit: Option<u64>,
    /// Emit verbose pass 2 logs (RAM tick every second, DISPATCH every 10k rows). Default false.
    pub verbose_logs: bool,
    /// Skip the constraint phase (PK + FK) at the end of Pass 2. Default false.
    pub skip_constraints: bool,
    /// Pass 2: raise `max_wal_size` during the import (CLI `--tune-wal`). Default false.
    pub tune_wal: bool,
    /// Tick every table the column names can split, after Pass 1 or a snapshot load (#91, like `--group-columns`).
    pub group_columns: bool,
    /// Apply the suffix grids the Pass 1 sample confirms before the groups (#243, CLI `--no-suffix-unpivots` off).
    pub suffix_unpivots: bool,
    /// Take the numbered lists the Pass 1 sample confirms out into tables of rows (#264, CLI `--no-numbered-unpivots` off).
    pub numbered_unpivots: bool,
}

impl Default for ProjectState {
    fn default() -> Self {
        Self {
            source_file: None,
            pg: PgConfig::default(),
            pg_schema: "public".to_string(),
            drop_existing: false,
            anomaly_dir: None,
            schema_config: None,
            toml_doc: toml_edit::Document::new(),
            toml_dirty: false,
            pg_testing: false,
            pg_ok: None,
            pg_error: None,
            workers: 1,
            pass2_parallel: std::thread::available_parallelism()
                .map_or(4, std::num::NonZero::get)
                .min(8),
            disabled_strategies: HashSet::new(),
            import_limit: None,
            verbose_logs: false,
            skip_constraints: false,
            tune_wal: false,
            group_columns: true,
            suffix_unpivots: true,
            numbered_unpivots: true,
        }
    }
}

impl ProjectState {
    pub fn is_complete(&self) -> bool {
        self.source_file.is_some()
            && self.pg.is_complete()
            && !self.pg_schema.is_empty()
            && self
                .pg_schema
                .chars()
                .all(|c| c.is_alphanumeric() || c == '_')
    }
}

// ---------------------------------------------------------------------------
// SchemaState — Screens 2, 3, 4 (Analysis, Strategy, Preview)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct SchemaState {
    pub pass1_progress: Pass1Progress,
    /// Schemas of the Pass 1 or of the snapshot, before the TOML and the split: never changed once set (#217 U2).
    pub pass1_schemas: Arc<[TableSchema]>,
    /// The schema shown and imported: `pass1_schemas`, then the TOML, then the split (`derive`).
    pub schemas: Vec<TableSchema>,
    /// Statistics of `schemas`: those of the Pass 1, moved to the group tables of the TOML.
    pub stats: Vec<ColumnStats>,
    /// Tables auto-converted to JSONB (exceeded `PostgreSQL` 1600-column limit).
    pub overflow_warnings: Vec<OverflowWarning>,
    /// The suffix grid decided for each table by the last `derive` (#199).
    pub grids: json2sql::schema::grouping::auto::GridDecisions,
    /// Number of the last recompute asked (`rederive`): a result for an older one is dropped (#217 U3).
    pub generation: u64,
    /// Number of the last recompute whose result is shown: below `generation`, a recompute is running (#217).
    pub shown_generation: u64,
    /// The Pass 1 in memory may not match the source file: a snapshot made from another file, or a source chosen
    /// since (#217 U4). Cleared by a new Pass 1.
    pub source_warning: Option<String>,
    /// The snapshot loaded is an older one of the UI, already split: a grid of the TOML cannot apply to its split
    /// tables (#217 U5).
    pub snapshot_warning: Option<String>,
    /// Presence and values of the wide tables in the Pass 1 sample (#91, phase 2): kept for the snapshot and the
    /// data signals of the column groups.
    pub pass1_samples: Arc<[json2sql::schema::grouping::sample::StoredSample]>,
    /// Names of the tables selected in the Strategy panel: by name, so that a schema derived again keeps them (#217).
    pub selected_tables: HashSet<String>,
    /// Name of the last table clicked — drives center/right panels; empty: the first table.
    pub last_selected: String,
    pub truncated_names: Vec<TruncatedName>,
    pub column_collisions: Vec<ColumnCollision>,
    /// Statistics of the Pass 1 or of the snapshot, before the TOML: never changed once set (#217 U2).
    pub pass1_stats: Arc<[ColumnStats]>,
    /// The file on disk that holds this Pass 1 (the snapshot loaded or saved): saving the project writes `pass1.json`
    /// only when it is another file (#217). `None` after a Pass 1 run.
    pub pass1_file: Option<PathBuf>,
    /// True when schemas were loaded from a saved snapshot rather than a live Pass 1 run.
    pub schema_snapshot_loaded: bool,
    /// Warnings from TOML config overrides (unknown table, column, type, strategy).
    pub config_warnings: Vec<ConfigWarning>,
    /// JSON format detected during Pass 1, or loaded from snapshot. Used to skip
    /// re-detection in Pass 2 and to persist the format when saving the snapshot.
    pub detected_format: Option<json2sql::io::reader::JsonFormat>,
}

impl SchemaState {
    /// The Pass 1 layer, before the TOML and the split; the schema shown is the same until `set_derived` (#217 U2).
    pub fn set_pass1(&mut self, schemas: Vec<TableSchema>, stats: Vec<ColumnStats>) {
        self.schemas.clone_from(&schemas);
        self.stats.clone_from(&stats);
        self.pass1_schemas = schemas.into();
        self.pass1_stats = stats.into();
        self.pass1_file = None;
        self.source_warning = None;
        self.snapshot_warning = None;
        // Another Pass 1 may be of another file: a table selected before must not stay selected (#140).
        self.selected_tables = HashSet::new();
        self.last_selected = String::new();
    }

    /// A new recompute is asked: its number, to give back to `set_derived_for` (#217 U3).
    pub const fn next_generation(&mut self) -> u64 {
        self.generation += 1;
        self.generation
    }

    /// A recompute was asked and its result is not shown yet: the screens say so, since it takes about 1 s on
    /// `OpenFoodFacts` (#217, #220).
    pub const fn recomputing(&self) -> bool {
        self.shown_generation < self.generation
    }

    /// The recompute numbered `generation` panicked: it no longer runs, unless a newer one was asked since. Returns
    /// the error to show.
    pub fn recompute_failed(&mut self, generation: u64) -> String {
        if generation == self.generation {
            self.shown_generation = generation;
        }
        "Task panicked".to_string()
    }

    /// `set_derived` for the recompute numbered `generation`, unless a newer one was asked since: a slow result never
    /// replaces a newer choice (#217 U3).
    pub fn set_derived_for(&mut self, generation: u64, derived: Derived) -> Option<String> {
        if generation == self.generation {
            self.set_derived(derived)
        } else {
            None
        }
    }

    /// The schema derived from the Pass 1 and the TOML replaces the one shown, with its warnings. Returns why the TOML
    /// did not apply, to show (#217 U2).
    pub fn set_derived(&mut self, derived: Derived) -> Option<String> {
        self.shown_generation = self.generation;
        self.schemas = derived.schemas;
        self.stats = derived.stats;
        self.overflow_warnings = derived.overflow;
        self.grids = derived.grids;
        match derived.warnings {
            Ok(warnings) => {
                self.config_warnings = warnings;
                None
            }
            Err(e) => {
                self.config_warnings = Vec::new();
                Some(e)
            }
        }
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}

// ---------------------------------------------------------------------------
// ImportState — Screen 5 (Import / Pass 2)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct ImportState {
    pub pass2_progress: Pass2Progress,
}

// ---------------------------------------------------------------------------
// UiState — persisted pane widths + collapse states (populated in F3)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct UiState {
    // Future: pane_widths: HashMap<ScreenId, SplitPaneConfig>
}

// ---------------------------------------------------------------------------
// Root application state
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct AppState {
    pub screen: AppScreen,
    pub project: ProjectState,
    pub schema: SchemaState,
    pub import: ImportState,
    #[allow(dead_code)]
    pub ui: UiState,
    /// Handle to the currently running Pass 1 (analysis) task.
    pub abort_handle: Option<tokio::task::AbortHandle>,
    /// Handle to the running worker subprocess (Pass 2 import).
    /// Replaces the old in-process abort path for the import coroutine.
    pub worker_kill: WorkerKillHandle,
    /// Socket path of an existing worker found at startup (Resume screen).
    pub resume_socket: Option<PathBuf>,
}

impl AppState {
    /// Populate `AppState` from a loaded `SchemaSnapshot`.
    #[allow(clippy::too_many_lines)] // one line per snapshot field, named on purpose (#133)
    pub fn load_snapshot(&mut self, snapshot: json2sql::schema::persistence::SchemaSnapshot) {
        // The snapshot holds the Pass 1 alone: loading it again drops the choices not saved (#217)
        self.discard_toml_edits();
        // No `..`: a field added to the snapshot does not compile until it is read here or set aside (#133).
        let json2sql::schema::persistence::SchemaSnapshot {
            version: _, // checked by `persistence::load`
            total_rows,
            schemas,
            truncated_names,
            column_collisions,
            stats,
            strategy_overrides,
            overflow_warnings: _, // computed again by the split of `derive`, at every recompute
            detected_format,
            group_columns,
            samples,
            source,
        } = snapshot;
        // Dedup defensively: snapshots saved before the finalizer fix may contain
        // duplicate table names → add_constraints() would fail with 42P16.
        let mut seen = std::collections::HashSet::new();
        let schemas = schemas
            .into_iter()
            .filter(|s| seen.insert(s.name.clone()))
            .collect();
        self.schema.set_pass1(schemas, stats);
        self.take_choices(&strategy_overrides, &group_columns);
        self.schema.snapshot_warning = already_split(&self.schema.pass1_schemas);
        self.schema.truncated_names = truncated_names;
        self.schema.column_collisions = column_collisions;
        self.check_source(source.as_ref());
        self.schema.pass1_samples = samples.into();
        self.schema.pass1_progress.rows_scanned = total_rows;
        self.schema.pass1_progress.done = true;
        self.schema.schema_snapshot_loaded = true;
        self.schema.detected_format = detected_format;
    }

    /// The project is saved at `toml` as `doc`; `pass1`: the file the Pass 1 was written to, when it was (#217).
    pub fn project_saved(
        &mut self,
        toml: PathBuf,
        doc: toml_edit::Document,
        pass1: Option<PathBuf>,
    ) {
        self.project.toml_doc = doc;
        self.project.schema_config = Some(toml);
        self.project.toml_dirty = false;
        if pass1.is_some() {
            self.schema.pass1_file = pass1;
        }
    }

    /// The TOML of the project back as on disk (empty without a file), when it has choices not saved. A file that can
    /// no longer be read leaves the choices as they are.
    fn discard_toml_edits(&mut self) {
        if !self.project.toml_dirty {
            return;
        }
        let saved = match &self.project.schema_config {
            Some(path) => match read_toml_doc(path) {
                Ok(doc) => doc,
                Err(e) => {
                    eprintln!(
                        "json2sql-ui: {}: {e}; the choices not saved are kept",
                        path.display()
                    );
                    return;
                }
            },
            None => toml_edit::Document::new(),
        };
        self.project.toml_doc = saved;
        self.project.toml_dirty = false;
    }

    /// The choices an older snapshot of the UI holds (strategies, tables ticked for column groups) go to the TOML of the
    /// project, where they now live; the project is then to save (#217).
    fn take_choices(
        &mut self,
        strategies: &std::collections::HashMap<String, UserOverride>,
        ticked: &[String],
    ) {
        for (table, choice) in strategies {
            match choice_name(choice) {
                Some(name) => set_table_strategy(&mut self.project.toml_doc, table, Some(name)),
                None => eprintln!(
                    "json2sql-ui: the flatten choice of '{table}' in the snapshot is not kept"
                ),
            }
        }
        for table in ticked {
            set_table_groups(&mut self.project.toml_doc, table, true, false);
        }
        if !strategies.is_empty() || !ticked.is_empty() {
            self.project.toml_dirty = true;
        }
    }

    /// Compare the source file of the project with the one the snapshot was made from (`fingerprint`, #217 U4): a
    /// project opened without a source takes that of its snapshot when it still exists; another file (size or date)
    /// gives the warning to show.
    pub fn check_source(
        &mut self,
        fingerprint: Option<&json2sql::schema::persistence::SourceFingerprint>,
    ) {
        let Some(fingerprint) = fingerprint else {
            return;
        };
        if self.project.source_file.is_none() && fingerprint.path.exists() {
            self.project.source_file = Some(fingerprint.path.clone());
        }
        self.schema.source_warning = self
            .project
            .source_file
            .as_deref()
            .and_then(|path| fingerprint.differs_from(path));
    }

    /// Another source file was chosen: the TOML of the project stays, and a schema in memory comes from the old file
    /// until « Start Analysis » reads the new one (#217 U4).
    pub fn source_changed(&mut self) {
        if !self.schema.pass1_schemas.is_empty() {
            self.schema.source_warning = Some(
                "the schema comes from the previous source file: Start Analysis to read the new one (the TOML of the \
                 project stays)"
                    .to_string(),
            );
        }
    }

    /// The Pass 1 of the project as a snapshot, without any choice (they live in the TOML): what « Save project as »
    /// writes next to the TOML (#217 U4).
    pub fn pass1_snapshot(&self) -> json2sql::schema::persistence::SchemaSnapshot {
        let schema = &self.schema;
        json2sql::schema::persistence::SchemaSnapshot {
            version: json2sql::schema::persistence::format_version(&schema.pass1_schemas),
            total_rows: schema.pass1_progress.rows_scanned,
            schemas: schema.pass1_schemas.to_vec(),
            truncated_names: schema.truncated_names.clone(),
            column_collisions: schema.column_collisions.clone(),
            stats: schema.pass1_stats.to_vec(),
            strategy_overrides: std::collections::HashMap::new(),
            overflow_warnings: Vec::new(),
            detected_format: schema.detected_format.clone(),
            group_columns: Vec::new(),
            samples: schema.pass1_samples.to_vec(),
            source: self
                .project
                .source_file
                .as_deref()
                .and_then(json2sql::schema::persistence::SourceFingerprint::of),
        }
    }

    /// Remove a loaded snapshot and restore the default Pass 1 flow.
    /// Preserves `source_file`, pg config, and `pg_schema` — only clears schema data.
    pub fn clear_snapshot(&mut self) {
        self.schema.clear();
    }

    /// Convenience: true when both source file and PG config are ready.
    pub fn ready_to_start(&self) -> bool {
        self.project.is_complete()
    }

    /// Abort the running task (if any), reset all transient state, and return to Setup.
    /// Preserves `project.source_file` and `project.pg` (user preferences).
    pub fn cancel(&mut self) {
        if let Some(handle) = self.abort_handle.take() {
            handle.abort();
        }
        self.stop_import();
        self.schema.clear();
        self.project.pg_testing = false;
        self.project.pg_ok = None;
        self.project.pg_error = None;
        self.screen = AppScreen::Setup;
    }

    /// « Cancel » during an import: the worker stops, the schema and the choices stay, and the screen goes back to
    /// Preview, so that a new import needs no new Pass 1 (#70).
    pub fn cancel_import(&mut self) {
        self.stop_import();
        self.screen = AppScreen::Preview;
    }

    fn stop_import(&mut self) {
        // Stop the subprocess worker if one is active: SIGTERM lets it put back the PostgreSQL
        // settings it changed (max_wal_size, autovacuum) before SIGKILL after the grace delay.
        // 2 min: a cancel during the load COMMITs waits for them first (~50 s on OFF 70 GB, #80).
        self.worker_kill
            .terminate(std::time::Duration::from_mins(2));
        self.worker_exited();
        self.import.pass2_progress = Pass2Progress::default();
        // drop_existing is reset intentionally — it is destructive and must be re-enabled explicitly.
        self.project.drop_existing = false;
    }

    /// A new analysis from Setup: the Pass 1 runs again. Coming back to Analysis from Strategy keeps the finished one
    /// (#140).
    pub fn start_analysis(&mut self) {
        self.schema.pass1_progress = Pass1Progress::default();
        self.screen = AppScreen::Analysis;
    }

    /// The worker of the import is gone: forget it and its socket, so that the next import starts a new worker instead
    /// of reconnecting to the old socket (#140).
    pub fn worker_exited(&mut self) {
        self.worker_kill = WorkerKillHandle::default();
        self.resume_socket = None;
    }

    /// Apply a `WorkerResult` read from the result file after an unexpected EOF.
    ///
    /// On success, synthesises a `Pass2Done` event so the UI shows the success banner. Otherwise, pushes a log
    /// line, which tells a cancelled import from a failed one (#119).
    pub fn apply_worker_result(&mut self, result: json2sql::ipc::WorkerResult) {
        use json2sql::ipc::WorkerStatus;
        if result.status == WorkerStatus::Success {
            self.apply_progress_event(ProgressEvent::Pass2Done {
                total_rows: result.total_rows,
                anomaly_count: result.anomaly_count,
                constraint_warning_count: result.constraint_warning_count,
                anomaly_dir: None,
            });
        } else {
            let what = if result.status == WorkerStatus::Cancelled {
                "Import annulé"
            } else {
                "Import en erreur"
            };
            let msg = result.message.unwrap_or_default();
            self.import
                .pass2_progress
                .push_log(format!("{what} (hors-connexion) : {msg}"));
        }
    }

    /// Apply a `ProgressEvent` coming from a Pass 1 / Pass 2 runner.
    #[allow(clippy::too_many_lines)]
    pub fn apply_progress_event(&mut self, event: ProgressEvent) {
        use ProgressEvent::{
            ConstraintsDone, ConstraintsProgress, ConstraintsStart, DdlDone, DdlProgress, DdlStart,
            Pass1Done, Pass1Log, Pass1Progress, Pass2AnomalyUpdate, Pass2Done, Pass2Error,
            Pass2Flush, Pass2Log, Pass2Progress,
        };
        match event {
            Pass1Progress {
                rows_scanned,
                bytes_read,
                total_bytes,
            } => {
                self.schema.pass1_progress.rows_scanned = rows_scanned;
                self.schema.pass1_progress.bytes_read = bytes_read;
                self.schema.pass1_progress.total_bytes = total_bytes;
                self.schema.pass1_progress.push_log(format!(
                    "Scanned {} records ({} / {})",
                    rows_scanned,
                    format_bytes(bytes_read),
                    format_bytes(total_bytes),
                ));
            }
            Pass1Done {
                total_rows,
                tables_count,
                columns_count,
            } => {
                self.schema.pass1_progress.rows_scanned = total_rows;
                self.schema.pass1_progress.tables_count = tables_count;
                self.schema.pass1_progress.columns_count = columns_count;
                self.schema.pass1_progress.done = true;
                self.schema.pass1_progress.push_log(format!(
                    "Schema complete: {tables_count} tables, {columns_count} columns"
                ));
            }
            Pass2Progress {
                rows_processed,
                bytes_read,
                total_bytes,
            } => {
                self.import.pass2_progress.rows_processed = rows_processed;
                self.import.pass2_progress.bytes_read = bytes_read;
                self.import.pass2_progress.total_bytes = total_bytes;
            }
            Pass2Flush {
                table_name,
                rows_flushed,
            } => {
                *self
                    .import
                    .pass2_progress
                    .rows_per_table
                    .entry(table_name.clone())
                    .or_default() += rows_flushed;
                self.import
                    .pass2_progress
                    .push_log(format!("flush {table_name} ({rows_flushed} rows)"));
            }
            Pass2AnomalyUpdate { table_name, count } => {
                self.import
                    .pass2_progress
                    .anomaly_counts_per_table
                    .insert(table_name, count);
            }
            Pass1Log(msg) => {
                self.schema.pass1_progress.push_log(msg);
            }
            Pass2Log(msg) => {
                self.import.pass2_progress.push_log(msg);
            }
            Pass2Done {
                total_rows,
                anomaly_count,
                constraint_warning_count,
                anomaly_dir,
            } => {
                self.import.pass2_progress.anomaly_dir = anomaly_dir;
                self.import.pass2_progress.rows_processed = total_rows;
                self.import.pass2_progress.total_anomalies = anomaly_count;
                self.import.pass2_progress.constraint_warning_count = constraint_warning_count;
                self.import.pass2_progress.done = true;
                if self.import.pass2_progress.constraints_skipped {
                    self.import.pass2_progress.constraints_complete = true;
                }
                self.import.pass2_progress.push_log(format!(
                    "Import complete: {total_rows} rows, {anomaly_count} anomalies, {constraint_warning_count} FK warnings"
                ));
            }
            Pass2Error {
                table_name,
                message,
            } => {
                self.import
                    .pass2_progress
                    .push_log(format!("Error in {table_name}: {message}"));
            }
            DdlStart { table_count } => {
                self.import.pass2_progress.ddl_table_count = table_count;
                self.import.pass2_progress.ddl_done = 0;
                self.import.pass2_progress.ddl_complete = false;
                self.import
                    .pass2_progress
                    .push_log(format!("Creating {table_count} tables…"));
            }
            DdlProgress { done, total } => {
                self.import.pass2_progress.ddl_done = done;
                self.import.pass2_progress.ddl_table_count = total;
            }
            DdlDone => {
                self.import.pass2_progress.ddl_complete = true;
                self.import.pass2_progress.push_log(format!(
                    "Tables created ({} total)",
                    self.import.pass2_progress.ddl_table_count
                ));
            }
            ConstraintsStart { table_count } => {
                self.import.pass2_progress.copy_complete = true;
                self.import.pass2_progress.constraints_done = 0;
                self.import.pass2_progress.constraints_total = table_count * 2;
                self.import.pass2_progress.constraints_complete = false;
                self.import.pass2_progress.push_log(format!(
                    "Applying PK + FK constraints ({table_count} tables)…"
                ));
            }
            ConstraintsProgress { done, total } => {
                self.import.pass2_progress.constraints_done = done;
                self.import.pass2_progress.constraints_total = total;
            }
            ConstraintsDone => {
                self.import.pass2_progress.constraints_complete = true;
                self.import
                    .pass2_progress
                    .push_log("Constraints applied".to_string());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    // --- TOML then split (#217) ---

    /// A Pass 1 (before the split, UI thresholds) of 40 rows: `id` and `name` everywhere, 15 keys `rare_*` seen in
    /// two rows each, so `items` is wide and sparse. Returns the result and the TOML path (removed on drop).
    fn wide_pass1(toml: &str) -> (json2sql::pass1::runner::Pass1Result, TempFile, TempFile) {
        use std::fmt::Write;
        let mut lines = String::new();
        for i in 0..40 {
            let rare = format!(",\"rare_{0}\": \"v{0}\"", i % 20);
            let rare = if i % 20 < 15 { rare.as_str() } else { "" };
            writeln!(lines, "{{\"id\": {i}, \"name\": \"n{i}\"{rare}}}").expect("write a row");
        }
        let input = TempFile::with("items.jsonl", &lines);
        let toml = TempFile::with("schema.toml", toml);
        let config = json2sql::pass1::runner::Pass1Config {
            root_table: "items".to_string(),
            registry: pass1_registry_config(HashSet::new()),
            num_workers: Some(1),
        };
        let result =
            json2sql::pass1::runner::run_before_split(&input.0, &config, None).expect("Pass 1");
        (result, input, toml)
    }

    /// A file in the temp dir, unique per test, removed on drop.
    struct TempFile(PathBuf);
    impl TempFile {
        fn with(name: &str, content: &str) -> Self {
            static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("j2s-ui-{}-{n}-{name}", std::process::id()));
            std::fs::write(&path, content).expect("write the temp file");
            Self(path)
        }
    }
    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn names(schemas: &[TableSchema]) -> Vec<&str> {
        let mut names: Vec<&str> = schemas.iter().map(|t| t.name.as_str()).collect();
        names.sort_unstable();
        names
    }

    /// The TOML at `path` as the project document.
    fn doc(toml: &TempFile) -> toml_edit::Document {
        read_toml_doc(&toml.0).expect("a TOML that parses")
    }

    /// The derived schema of `r` with `toml`, at the UI thresholds.
    fn derived(r: &json2sql::pass1::runner::Pass1Result, toml: &toml_edit::Document) -> Derived {
        let layer = Pass1Layer {
            schemas: &r.schemas,
            stats: &r.stats,
            samples: &r.samples,
        };
        derive(
            &layer,
            toml,
            &pass1_registry_config(HashSet::new()),
            false,
            json2sql::schema::grouping::auto::AutoSteps {
                suffix_unpivots: false,
                numbered_unpivots: false,
            },
        )
    }

    #[test]
    fn without_a_toml_the_wide_table_is_split() {
        let (r, _input, _toml) = wide_pass1("");
        let d = derived(&r, &toml_edit::Document::new());
        assert_eq!(d.warnings.expect("no TOML, no error"), []);
        assert!(names(&d.schemas).len() > 1, "{:?}", names(&d.schemas));
    }

    #[test]
    fn a_table_the_toml_sets_is_not_split_and_its_warnings_come_back() {
        let (r, _input, toml) =
            wide_pass1("[items]\nstrategy = \"jsonb\"\n\n[ghost]\nage = \"INTEGER\"\n");
        let d = derived(&r, &doc(&toml));
        assert_eq!(
            d.warnings.expect("a TOML that applies"),
            [json2sql::schema::config::ConfigWarning::UnknownTable(
                "ghost".to_string()
            )]
        );
        assert_eq!(names(&d.schemas), ["items"]);
        assert_eq!(
            *d.schemas[0].effective_strategy(),
            json2sql::schema::table_schema::InferredStrategy::Jsonb
        );
    }

    #[test]
    fn a_toml_that_does_not_parse_is_refused_when_read() {
        let (_r, _input, toml) = wide_pass1("[items\n");
        assert!(read_toml_doc(&toml.0).is_err());
    }

    #[test]
    fn a_toml_that_fails_to_apply_still_leaves_a_split_schema() {
        // valid TOML, but not a schema config: a top-level value is not a table section
        let (r, _input, toml) = wide_pass1("items = 1\n");
        let text = std::fs::read_to_string(&toml.0).expect("read the TOML");
        let d = derived(&r, &text.parse().expect("valid TOML"));
        assert!(d.warnings.is_err());
        assert!(names(&d.schemas).len() > 1, "{:?}", names(&d.schemas));
    }

    /// #217 U2: the schema is derived from clones, so deriving again gives the same result and the Pass 1 is kept.
    #[test]
    fn deriving_twice_gives_the_same_schema_and_leaves_the_pass1_alone() {
        let (r, _input, toml) = wide_pass1(JSONB_ITEMS);
        let before = serde_json::to_string(&r.schemas).expect("serialize");
        let once = derived(&r, &doc(&toml));
        let twice = derived(&r, &doc(&toml));
        assert_eq!(
            serde_json::to_string(&once.schemas).expect("serialize"),
            serde_json::to_string(&twice.schemas).expect("serialize")
        );
        assert_eq!(once.overflow.len(), twice.overflow.len());
        assert_eq!(
            serde_json::to_string(&r.schemas).expect("serialize"),
            before
        );
    }

    /// #217 U2: a TOML chosen after a Pass 1 of the UI applies at once, from the Pass 1 kept in memory (217a reloaded
    /// the snapshot, and did nothing after a live Pass 1).
    #[test]
    fn a_toml_changed_after_a_pass1_applies_at_once() {
        let (r, _input, toml) = wide_pass1(JSONB_ITEMS);
        let mut s = SchemaState::default();
        s.set_pass1(r.schemas.clone(), r.stats.clone());
        assert_eq!(
            s.set_derived(derived(&r, &toml_edit::Document::new())),
            None
        );
        assert!(names(&s.schemas).len() > 1, "split without the TOML");
        assert_eq!(s.set_derived(derived(&r, &doc(&toml))), None);
        assert_eq!(names(&s.schemas), ["items"]);
        assert_eq!(
            names(&s.pass1_schemas),
            names(&r.schemas),
            "the Pass 1 stays"
        );
    }

    /// #217 U3: a choice of the Strategy screen is a key of the TOML, which the derived schema applies.
    #[test]
    fn a_choice_written_in_the_toml_is_applied() {
        let (r, _input, _toml) = wide_pass1("");
        let mut d = toml_edit::Document::new();
        set_table_strategy(&mut d, "items", Some("jsonb"));
        assert_eq!(names(&derived(&r, &d).schemas), ["items"]);
        set_table_strategy(&mut d, "items", None);
        assert!(
            names(&derived(&r, &d).schemas).len() > 1,
            "Reset: split again"
        );
    }

    /// #217 U3: a slow recompute never replaces the result of a newer one.
    #[test]
    fn a_stale_recompute_is_dropped() {
        let (r, _input, toml) = wide_pass1(JSONB_ITEMS);
        let mut s = SchemaState::default();
        s.set_pass1(r.schemas.clone(), r.stats.clone());
        let old = s.next_generation();
        let new = s.next_generation();
        assert!(s.recomputing());
        assert_eq!(s.set_derived_for(new, derived(&r, &doc(&toml))), None);
        assert!(!s.recomputing(), "the newer result is shown");
        assert_eq!(
            s.set_derived_for(old, derived(&r, &toml_edit::Document::new())),
            None
        );
        assert_eq!(names(&s.schemas), ["items"], "the newer result stays");
        let failed = s.next_generation();
        s.recompute_failed(failed);
        assert!(!s.recomputing(), "a failed recompute no longer runs");
    }

    /// `r` saved as a snapshot, as `--schema-output` does.
    fn snapshot_of(r: &json2sql::pass1::runner::Pass1Result) -> TempFile {
        let file = TempFile::with("snapshot.json", "");
        let snapshot = json2sql::schema::persistence::SchemaSnapshot {
            version: json2sql::schema::persistence::format_version(&r.schemas),
            total_rows: r.total_rows,
            schemas: r.schemas.clone(),
            truncated_names: r.truncated_names.clone(),
            column_collisions: r.column_collisions.clone(),
            stats: r.stats.clone(),
            strategy_overrides: HashMap::new(),
            overflow_warnings: r.overflow_warnings.clone(),
            detected_format: r.detected_format.clone(),
            group_columns: Vec::new(),
            samples: Vec::new(),
            source: None,
        };
        json2sql::schema::persistence::write_snapshot(&snapshot, &file.0, false)
            .expect("save the snapshot");
        file
    }

    /// The snapshot at `snapshot` loaded in the state, then derived with `toml`, as the Setup screen does.
    fn derived_from_snapshot(snapshot: &TempFile, toml: &toml_edit::Document) -> SchemaState {
        let mut s = AppState::default();
        s.load_snapshot(json2sql::schema::persistence::load(&snapshot.0).expect("load"));
        let layer = Pass1Layer {
            schemas: &s.schema.pass1_schemas,
            stats: &s.schema.pass1_stats,
            samples: &s.schema.pass1_samples,
        };
        let d = derive(
            &layer,
            toml,
            &pass1_registry_config(HashSet::new()),
            false,
            json2sql::schema::grouping::auto::AutoSteps {
                suffix_unpivots: false,
                numbered_unpivots: false,
            },
        );
        assert_eq!(s.schema.set_derived(d), None);
        s.schema
    }

    const JSONB_ITEMS: &str = "[items]\nstrategy = \"jsonb\"\n";

    #[test]
    fn a_snapshot_loaded_with_the_toml_gives_the_schema_of_a_pass1_with_it() {
        let (r, _input, toml) = wide_pass1(JSONB_ITEMS);
        let direct = serde_json::to_string(&derived(&r, &doc(&toml)).schemas).expect("serialize");
        // a CLI snapshot: saved before the TOML and the split (#200)
        let snapshot = snapshot_of(&r);
        let s = derived_from_snapshot(&snapshot, &doc(&toml));
        assert_eq!(
            serde_json::to_string(&s.schemas).expect("serialize"),
            direct
        );
    }

    #[test]
    fn a_snapshot_saved_after_the_toml_reloads_with_it_unchanged() {
        let (r, _input, toml) = wide_pass1(JSONB_ITEMS);
        let d = derived(&r, &doc(&toml));
        let once = serde_json::to_string(&d.schemas).expect("serialize");
        // what Save writes in the UI until #217 U4: the schema after the TOML and the split
        let saved = json2sql::pass1::runner::Pass1Result {
            schemas: d.schemas,
            stats: d.stats,
            ..r
        };
        let snapshot = snapshot_of(&saved);
        let s = derived_from_snapshot(&snapshot, &doc(&toml));
        assert_eq!(
            s.config_warnings,
            [] as [json2sql::schema::config::ConfigWarning; 0],
            "#129: the same override is ignored silently"
        );
        assert_eq!(serde_json::to_string(&s.schemas).expect("serialize"), once);
    }

    /// Limit (#217, until the snapshot holds only the Pass 1 in U4): a snapshot the UI saved is already split, and a
    /// grid of the TOML is refused on its `AutoSplit` table, with a warning; the CLI does the same (`--schema-input`).
    #[test]
    fn a_grid_of_the_toml_is_refused_on_a_snapshot_already_split() {
        let (r, _input, toml) = wide_pass1("[items]\nsuffix_columns = [\"0\", \"1\", \"2\"]\n");
        let split = derived(&r, &toml_edit::Document::new());
        let saved = json2sql::pass1::runner::Pass1Result {
            schemas: split.schemas,
            stats: split.stats,
            ..r
        };
        let snapshot = snapshot_of(&saved);
        let s = derived_from_snapshot(&snapshot, &doc(&toml));
        assert!(
            matches!(
                s.config_warnings.as_slice(),
                [json2sql::schema::config::ConfigWarning::InvalidOverride { .. }]
            ),
            "the grid is refused with a warning"
        );
        assert_eq!(names(&s.schemas), ["items", "items_wide"]);
    }

    /// An older snapshot of `n` empty tables made from `source`.
    fn snapshot_from(
        source: Option<json2sql::schema::persistence::SourceFingerprint>,
    ) -> json2sql::schema::persistence::SchemaSnapshot {
        json2sql::schema::persistence::SchemaSnapshot {
            version: 2,
            total_rows: 1,
            schemas: vec![TableSchema::new("t".to_string(), vec!["t".to_string()], 0)],
            truncated_names: vec![],
            column_collisions: vec![],
            stats: vec![],
            strategy_overrides: HashMap::new(),
            overflow_warnings: vec![],
            detected_format: None,
            group_columns: vec![],
            samples: vec![],
            source,
        }
    }

    /// #217 U4: a snapshot made from another file than the source of the project (size or date) gives a warning; a
    /// project opened without a source takes that of its snapshot.
    #[test]
    fn the_source_of_a_snapshot_is_checked_against_the_project() {
        let input = TempFile::with("rows.jsonl", "{\"id\": 1}\n");
        let fingerprint = json2sql::schema::persistence::SourceFingerprint::of(&input.0);

        let mut s = AppState::default();
        s.load_snapshot(snapshot_from(fingerprint.clone()));
        assert_eq!(
            s.project.source_file.as_deref(),
            Some(input.0.as_path()),
            "the source of the snapshot"
        );
        assert_eq!(s.schema.source_warning, None, "same file");

        std::fs::write(&input.0, "{\"id\": 1}\n{\"id\": 2}\n").expect("change the file");
        let mut s = AppState::default();
        s.project.source_file = Some(input.0.clone());
        s.load_snapshot(snapshot_from(fingerprint));
        assert!(
            s.schema.source_warning.is_some(),
            "the file changed since the snapshot"
        );
    }

    /// #217 U4: choosing another source keeps the TOML and warns that the schema in memory comes from the old one.
    #[test]
    fn changing_the_source_warns_when_a_pass1_is_there() {
        let mut s = AppState::default();
        s.source_changed();
        assert_eq!(s.schema.source_warning, None, "no schema yet");
        s.load_snapshot(snapshot_from(None));
        s.source_changed();
        assert!(s.schema.source_warning.is_some());
    }

    /// #217 U5: an older snapshot of the UI is already split (an `AutoSplit` table: only the split makes one); its
    /// choices go to the TOML, and a warning says a grid of the TOML cannot apply to its split tables. A snapshot saved
    /// before the split (CLI, `pass1.json`) gives none.
    #[test]
    fn an_older_snapshot_already_split_gives_a_warning() {
        let mut s = AppState::default();
        s.load_snapshot(snapshot_from(None));
        assert_eq!(s.schema.snapshot_warning, None, "saved before the split");

        let mut split = snapshot_from(None);
        split.schemas[0].inferred_strategy =
            json2sql::schema::table_schema::InferredStrategy::AutoSplit {
                stable_threshold: 0.1,
                medium_keys: std::sync::Arc::default(),
                wide_table_name: "t_wide".to_string(),
            };
        let mut s = AppState::default();
        s.load_snapshot(split);
        assert!(s.schema.snapshot_warning.is_some());
    }

    // --- Sub-struct defaults ---

    #[test]
    fn project_state_default_has_expected_values() {
        let p = ProjectState::default();
        assert_eq!(p.pg.host, "localhost");
        assert_eq!(p.pg.port, 5432);
        assert!(!p.drop_existing);
        assert_eq!(p.workers, 1);
        assert!(p.source_file.is_none());
        assert!(p.anomaly_dir.is_none());
        assert!(!p.pg_testing);
        assert!(p.pg_ok.is_none());
        assert!(p.pg_error.is_none());
    }

    #[test]
    fn schema_state_is_empty_by_default() {
        let s = SchemaState::default();
        assert!(s.schemas.is_empty());
        assert!(!s.schema_snapshot_loaded);
        assert_eq!(s.last_selected, "");
        assert!(
            s.selected_tables.is_empty(),
            "nothing selected: the first table is shown"
        );
        assert!(s.truncated_names.is_empty());
        assert!(s.column_collisions.is_empty());
        assert!(s.pass1_stats.is_empty());
        assert!(!s.pass1_progress.done);
        assert_eq!(
            s.config_warnings,
            [] as [json2sql::schema::config::ConfigWarning; 0]
        );
    }

    #[test]
    fn schema_state_clear_resets_config_warnings() {
        use json2sql::schema::config::ConfigWarning;
        let mut s = SchemaState {
            config_warnings: vec![ConfigWarning::UnknownTable("t".to_string())],
            pass1_schemas: vec![TableSchema::new("t".to_string(), vec!["t".to_string()], 0)].into(),
            ..Default::default()
        };
        s.stats = s.pass1_stats.to_vec();
        s.clear();
        assert_eq!(
            s.config_warnings,
            [] as [json2sql::schema::config::ConfigWarning; 0]
        );
        assert!(
            s.pass1_schemas.is_empty(),
            "#217 U2: the Pass 1 layer goes too"
        );
        assert!(s.stats.is_empty());
    }

    #[test]
    fn the_tables_ticked_for_column_groups_in_an_older_snapshot_go_to_the_toml() {
        // #91 D3: an older snapshot of the UI keeps the tables ticked; #217: they become `column_groups = "auto"`
        use json2sql::schema::persistence::SchemaSnapshot;
        let mut s = AppState::default();
        s.load_snapshot(SchemaSnapshot {
            version: 2,
            total_rows: 0,
            schemas: vec![],
            truncated_names: vec![],
            column_collisions: vec![],
            stats: vec![],
            strategy_overrides: HashMap::new(),
            overflow_warnings: vec![],
            detected_format: None,
            group_columns: vec!["products".to_string()],
            samples: Vec::new(),
            source: None,
        });
        assert_eq!(
            s.project.toml_doc.to_string(),
            "[products]\ncolumn_groups = \"auto\"\n"
        );
    }

    fn empty_snapshot() -> json2sql::schema::persistence::SchemaSnapshot {
        json2sql::schema::persistence::SchemaSnapshot {
            version: 2,
            total_rows: 0,
            schemas: vec![],
            truncated_names: vec![],
            column_collisions: vec![],
            stats: vec![],
            strategy_overrides: HashMap::new(),
            overflow_warnings: vec![],
            detected_format: None,
            group_columns: vec![],
            samples: Vec::new(),
            source: None,
        }
    }

    /// #217: choices made in Strategy, not saved, then the snapshot loaded again: the TOML is back as on disk.
    #[test]
    fn loading_a_snapshot_again_drops_the_choices_not_saved() {
        let path = std::env::temp_dir().join(format!("j2s-ui-{}.toml", uuid::Uuid::now_v7()));
        std::fs::write(&path, "[a]\nstrategy = \"jsonb\"\n").expect("write the TOML");
        let mut s = AppState::default();
        s.project.schema_config = Some(path.clone());
        s.project.toml_doc = read_toml_doc(&path).expect("read the TOML");
        set_table_strategy(&mut s.project.toml_doc, "b", Some("skip"));
        s.project.toml_dirty = true;
        s.load_snapshot(empty_snapshot());
        std::fs::remove_file(&path).ok();
        assert_eq!(
            s.project.toml_doc.to_string(),
            "[a]\nstrategy = \"jsonb\"\n"
        );
        assert!(!s.project.toml_dirty);

        // without a TOML file: no choice left
        set_table_strategy(&mut s.project.toml_doc, "b", Some("skip"));
        s.project.toml_dirty = true;
        s.project.schema_config = None;
        s.load_snapshot(empty_snapshot());
        assert!(toml_strategies(&s.project.toml_doc).is_empty());
    }

    /// #217: a save that wrote the Pass 1 remembers its file; a save without it keeps the one known; a new Pass 1 forgets it.
    #[test]
    fn the_file_of_the_pass1_is_kept_until_a_new_pass1() {
        let mut s = AppState::default();
        s.project.toml_dirty = true;
        s.project_saved(
            PathBuf::from("/p/off.toml"),
            toml_edit::Document::new(),
            Some(PathBuf::from("/p/pass1.json")),
        );
        assert!(!s.project.toml_dirty);
        s.project_saved(
            PathBuf::from("/p/off-2.toml"),
            toml_edit::Document::new(),
            None,
        );
        assert_eq!(s.schema.pass1_file, Some(PathBuf::from("/p/pass1.json")));
        assert_eq!(
            s.project.schema_config,
            Some(PathBuf::from("/p/off-2.toml"))
        );
        s.schema.set_pass1(Vec::new(), Vec::new());
        assert_eq!(s.schema.pass1_file, None, "a new Pass 1 is to write");
    }

    #[test]
    fn import_state_is_empty_by_default() {
        let i = ImportState::default();
        assert!(!i.pass2_progress.done);
        assert_eq!(i.pass2_progress.rows_processed, 0);
        assert_eq!(i.pass2_progress.total_anomalies, 0);
    }

    #[test]
    fn app_state_delegates_to_sub_states() {
        let s = AppState::default();
        assert_eq!(s.project.pg.host, "localhost");
        assert!(s.schema.schemas.is_empty());
        assert!(!s.import.pass2_progress.done);
        assert!(s.abort_handle.is_none());
    }

    // --- AppState methods with updated field paths ---

    #[test]
    fn clear_snapshot_resets_schema_fields_but_keeps_project() {
        use json2sql::schema::persistence::SchemaSnapshot;

        let mut s = AppState::default();
        s.project.source_file = Some(std::path::PathBuf::from("/tmp/data.json"));
        s.project.pg.host = "myhost".to_string();
        s.load_snapshot(SchemaSnapshot {
            version: 1,
            total_rows: 10,
            schemas: vec![],
            truncated_names: vec![],
            column_collisions: vec![],
            stats: vec![],
            strategy_overrides: HashMap::new(),
            overflow_warnings: vec![],
            detected_format: None,
            group_columns: Vec::new(),
            samples: Vec::new(),
            source: None,
        });

        s.clear_snapshot();

        assert!(!s.schema.schema_snapshot_loaded);
        assert!(s.schema.schemas.is_empty());
        assert!(!s.schema.pass1_progress.done);
        // project fields preserved
        assert!(s.project.source_file.is_some());
        assert_eq!(s.project.pg.host, "myhost");
    }

    #[test]
    #[allow(clippy::too_many_lines)] // a snapshot literal, then the checks of the load
    fn load_snapshot_populates_schema_state_and_sets_flag() {
        use json2sql::schema::persistence::SchemaSnapshot;

        let snapshot = SchemaSnapshot {
            version: 1,
            total_rows: 42,
            schemas: vec![],
            truncated_names: vec![],
            column_collisions: vec![],
            stats: vec![],
            overflow_warnings: vec![],
            detected_format: None,
            group_columns: Vec::new(),
            samples: Vec::new(),
            source: None,
            strategy_overrides: {
                let mut m = HashMap::new();
                m.insert("t".to_string(), UserOverride::Jsonb);
                m
            },
        };

        let mut s = AppState::default();
        s.load_snapshot(snapshot);

        assert!(s.schema.schema_snapshot_loaded);
        assert_eq!(s.schema.pass1_progress.rows_scanned, 42);
        assert_eq!(
            toml_strategies(&s.project.toml_doc).get("t"),
            Some(&UserOverride::Jsonb),
            "#217: the choices of an older snapshot go to the TOML"
        );
        assert!(
            s.project.toml_dirty,
            "#217 U4: the TOML changed, the project must be saved"
        );
        let saved = s.pass1_snapshot();
        assert!(
            saved.strategy_overrides.is_empty() && saved.group_columns.is_empty(),
            "#217 U4: the snapshot of the project holds the Pass 1 alone"
        );
    }

    #[test]
    fn load_snapshot_deduplicates_schemas_by_name() {
        use json2sql::schema::persistence::SchemaSnapshot;
        use json2sql::schema::table_schema::TableSchema;

        let dup = TableSchema::new("dup".to_string(), vec!["dup".to_string()], 0);
        let other = TableSchema::new("other".to_string(), vec!["other".to_string()], 0);
        let snapshot = SchemaSnapshot {
            version: 1,
            total_rows: 3,
            schemas: vec![dup.clone(), other, dup], // duplicate "dup"
            truncated_names: vec![],
            column_collisions: vec![],
            stats: vec![],
            overflow_warnings: vec![],
            detected_format: None,
            group_columns: Vec::new(),
            samples: Vec::new(),
            source: None,
            strategy_overrides: HashMap::new(),
        };
        let mut s = AppState::default();
        s.load_snapshot(snapshot);

        assert_eq!(
            s.schema.schemas.len(),
            2,
            "duplicate table names must be removed on load"
        );
        let names: Vec<&str> = s.schema.schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(names.contains(&"dup"));
        assert!(names.contains(&"other"));
    }

    #[test]
    fn schema_state_fields_default_to_empty_and_false() {
        let s = AppState::default();
        assert!(!s.schema.schema_snapshot_loaded);
        assert!(s.schema.truncated_names.is_empty());
        assert!(s.schema.column_collisions.is_empty());
        assert!(s.schema.pass1_stats.is_empty());
    }

    #[test]
    fn cancel_resets_schema_and_import_but_keeps_project_source() {
        let mut s = AppState::default();
        s.project.source_file = Some(PathBuf::from("/tmp/data.json"));
        s.project.pg.host = "myhost".to_string();
        s.schema.schema_snapshot_loaded = true;
        s.schema
            .truncated_names
            .push(json2sql::schema::naming::TruncatedName {
                original_path: "a.b".to_string(),
                full_name: "a_b_long".to_string(),
                pg_name: "a_b".to_string(),
            });
        s.import.pass2_progress.rows_processed = 42;
        s.cancel();

        assert!(!s.schema.schema_snapshot_loaded);
        assert!(s.schema.truncated_names.is_empty());
        assert_eq!(s.import.pass2_progress.rows_processed, 0);
        assert!(!s.project.drop_existing, "drop_existing reset on cancel");
        // source_file and pg preserved
        assert!(s.project.source_file.is_some());
        assert_eq!(s.project.pg.host, "myhost");
    }

    /// « Cancel » during an import keeps the schema and goes back to Preview: no new Pass 1 needed (#70).
    #[test]
    fn cancel_import_keeps_the_schema_and_goes_back_to_preview() {
        let mut s = AppState {
            screen: AppScreen::Import,
            resume_socket: Some(PathBuf::from("/tmp/j2s.sock")),
            ..Default::default()
        };
        s.schema.set_pass1(
            vec![TableSchema::new("root".to_string(), vec![], 0)],
            vec![],
        );
        s.schema.pass1_progress.done = true;
        s.import.pass2_progress.rows_processed = 42;
        s.project.drop_existing = true;
        s.cancel_import();

        assert_eq!(s.screen, AppScreen::Preview);
        assert_eq!(s.schema.schemas.len(), 1);
        assert!(s.schema.pass1_progress.done);
        assert_eq!(s.import.pass2_progress.rows_processed, 0);
        assert!(s.resume_socket.is_none());
        assert!(!s.project.drop_existing, "drop_existing reset on cancel");
    }

    /// A new Pass 1 (maybe of another file) starts with no table selected (#140).
    #[test]
    fn a_new_pass1_empties_the_selection() {
        let mut s = SchemaState {
            selected_tables: HashSet::from(["root".to_string()]),
            last_selected: "root".to_string(),
            ..Default::default()
        };
        s.set_pass1(vec![], vec![]);
        assert!(s.selected_tables.is_empty());
        assert_eq!(s.last_selected, "");
    }

    /// « Start Analysis » runs the Pass 1 again; coming back to Analysis from Strategy keeps the finished one (#140).
    #[test]
    fn start_analysis_runs_the_pass1_again() {
        let mut s = AppState::default();
        s.schema.pass1_progress.done = true;
        s.start_analysis();
        assert!(!s.schema.pass1_progress.done);
        assert_eq!(s.screen, AppScreen::Analysis);
    }

    /// Once the worker is gone, the next import starts a new one instead of reconnecting to its socket (#140).
    #[test]
    fn a_finished_worker_is_forgotten_with_its_socket() {
        let mut s = AppState {
            resume_socket: Some(PathBuf::from("/tmp/j2s.sock")),
            ..Default::default()
        };
        s.worker_exited();
        assert!(s.resume_socket.is_none());
    }

    #[test]
    fn ready_to_start_delegates_to_project_is_complete() {
        let mut s = AppState::default();
        assert!(
            !s.ready_to_start(),
            "incomplete project should not be ready"
        );
        s.project.source_file = Some(PathBuf::from("/tmp/data.json"));
        s.project.pg.database = "mydb".to_string();
        s.project.pg.username = "user".to_string();
        assert!(s.ready_to_start());
    }

    #[test]
    fn pass2_parallel_default_is_in_valid_range() {
        let s = AppState::default();
        assert!(
            s.project.pass2_parallel >= 1,
            "pass2_parallel must be at least 1"
        );
        assert!(
            s.project.pass2_parallel <= 32,
            "pass2_parallel should not exceed 32"
        );
    }

    #[test]
    fn pass2_parallel_matches_available_cpus_capped_at_8() {
        let s = AppState::default();
        let cpus = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
        assert_eq!(s.project.pass2_parallel, cpus.min(8));
    }

    #[test]
    fn import_limit_defaults_to_none() {
        assert!(ProjectState::default().import_limit.is_none());
    }

    // --- format_bytes ---

    #[test]
    fn format_bytes_gigabytes() {
        assert_eq!(format_bytes(2_000_000_000), "2.0 GB");
    }

    #[test]
    fn format_bytes_megabytes() {
        assert_eq!(format_bytes(500_000_000), "500 MB");
    }

    #[test]
    fn format_bytes_kilobytes() {
        assert_eq!(format_bytes(500_000), "500 KB");
    }

    #[test]
    fn format_bytes_sub_mb_shows_kb() {
        assert_eq!(format_bytes(50_000), "50 KB");
    }

    #[test]
    fn format_bytes_gb_boundary() {
        assert_eq!(format_bytes(1_000_000_000), "1.0 GB");
    }

    #[test]
    fn pass2_flush_accumulates_once_per_table() {
        // Each Pass2Flush event adds to the per-table count.
        // Runner must emit exactly one Pass2Flush per table per run —
        // a second emit (duplicate) would double the displayed count.
        let mut s = AppState::default();
        s.apply_progress_event(ProgressEvent::Pass2Flush {
            table_name: "orders".to_string(),
            rows_flushed: 120,
        });
        assert_eq!(s.import.pass2_progress.rows_per_table["orders"], 120);
    }

    #[test]
    fn pass2_flush_duplicate_emit_doubles_count() {
        // Regression test: if runner.rs emits Pass2Flush twice for the same table,
        // the UI count doubles. This test documents the bug — runner.rs must not
        // emit the final batch (lines 598-607) alongside the per-COPY events (line 429).
        let mut s = AppState::default();
        s.apply_progress_event(ProgressEvent::Pass2Flush {
            table_name: "orders".to_string(),
            rows_flushed: 120,
        });
        s.apply_progress_event(ProgressEvent::Pass2Flush {
            table_name: "orders".to_string(),
            rows_flushed: 120,
        });
        assert_eq!(
            s.import.pass2_progress.rows_per_table["orders"], 240,
            "two identical Pass2Flush events double the count — runner must not emit both"
        );
    }

    #[test]
    fn apply_pass2_anomaly_update_stores_per_table_count() {
        let mut s = AppState::default();
        s.apply_progress_event(ProgressEvent::Pass2AnomalyUpdate {
            table_name: "orders".to_string(),
            count: 5,
        });
        s.apply_progress_event(ProgressEvent::Pass2AnomalyUpdate {
            table_name: "users".to_string(),
            count: 2,
        });
        assert_eq!(
            s.import.pass2_progress.anomaly_counts_per_table["orders"],
            5
        );
        assert_eq!(s.import.pass2_progress.anomaly_counts_per_table["users"], 2);
        assert_eq!(s.import.pass2_progress.anomaly_counts_per_table.len(), 2);
    }

    #[test]
    fn copy_complete_set_on_constraints_start() {
        let mut s = AppState::default();
        assert!(
            !s.import.pass2_progress.copy_complete,
            "false before ConstraintsStart"
        );

        // Streaming + inserting events should not set it
        s.apply_progress_event(ProgressEvent::Pass2Progress {
            rows_processed: 1000,
            bytes_read: 1_000_000,
            total_bytes: 100_000_000,
        });
        s.apply_progress_event(ProgressEvent::Pass2Flush {
            table_name: "users".to_string(),
            rows_flushed: 500,
        });
        assert!(
            !s.import.pass2_progress.copy_complete,
            "still false after streaming/flush"
        );

        s.apply_progress_event(ProgressEvent::ConstraintsStart { table_count: 3 });
        assert!(
            s.import.pass2_progress.copy_complete,
            "true once ConstraintsStart fires"
        );
    }

    #[test]
    fn apply_ddl_events_updates_state_correctly() {
        let mut s = AppState::default();
        s.apply_progress_event(ProgressEvent::DdlStart { table_count: 4 });
        assert_eq!(s.import.pass2_progress.ddl_table_count, 4);
        assert!(!s.import.pass2_progress.ddl_complete);

        s.apply_progress_event(ProgressEvent::DdlProgress { done: 2, total: 4 });
        assert_eq!(s.import.pass2_progress.ddl_done, 2);

        s.apply_progress_event(ProgressEvent::DdlDone);
        assert!(s.import.pass2_progress.ddl_complete);
        // DdlDone should have appended a log line
        assert!(s
            .import
            .pass2_progress
            .log_lines
            .iter()
            .any(|l| l.contains("Tables created")));
    }

    #[test]
    fn apply_constraints_events_updates_state_correctly() {
        let mut s = AppState::default();
        // 2 tables → total = 2 PKs + 1 FK (1 child) = 3 ops in real life, but
        // ConstraintsStart uses table_count for display, ConstraintsProgress carries total.
        s.apply_progress_event(ProgressEvent::ConstraintsStart { table_count: 3 });
        assert!(!s.import.pass2_progress.constraints_complete);

        s.apply_progress_event(ProgressEvent::ConstraintsProgress { done: 3, total: 5 });
        assert_eq!(s.import.pass2_progress.constraints_done, 3);
        assert_eq!(s.import.pass2_progress.constraints_total, 5);

        s.apply_progress_event(ProgressEvent::ConstraintsDone);
        assert!(s.import.pass2_progress.constraints_complete);
        assert!(s
            .import
            .pass2_progress
            .log_lines
            .iter()
            .any(|l| l.contains("Constraints applied")));
    }

    #[test]
    fn pct_b_source_reflects_empty_tables_correctly() {
        // Reproduces the 84% bug: 189 tables have rows, 36 are empty → rows_per_table.len() = 189
        // copy_complete must be the signal for 100%, not rows_per_table.len() / total
        let mut s = AppState::default();
        for i in 0..189u64 {
            s.apply_progress_event(ProgressEvent::Pass2Flush {
                table_name: format!("t{i}"),
                rows_flushed: 10,
            });
        }
        assert_eq!(s.import.pass2_progress.rows_per_table.len(), 189);
        assert!(!s.import.pass2_progress.copy_complete);

        // ConstraintsStart fires → copy_complete becomes true → pct_b must show 100%
        s.apply_progress_event(ProgressEvent::ConstraintsStart { table_count: 225 });
        assert!(s.import.pass2_progress.copy_complete);
    }

    #[test]
    fn throttled_batch_with_done_sets_done_flag() {
        // Simulates a batch of events applied together (as the throttled coroutine would do)
        // including Pass2Done at the end. The resulting state must be identical to
        // applying them one-by-one — and done must be true.
        let mut s = AppState::default();
        let batch = vec![
            ProgressEvent::Pass2Progress {
                rows_processed: 5_000,
                bytes_read: 1024,
                total_bytes: 2048,
            },
            ProgressEvent::Pass2Flush {
                table_name: "orders".to_string(),
                rows_flushed: 5_000,
            },
            ProgressEvent::Pass2Done {
                total_rows: 5_000,
                anomaly_count: 0,
                constraint_warning_count: 0,
                anomaly_dir: None,
            },
        ];
        for e in batch {
            s.apply_progress_event(e);
        }
        assert!(
            s.import.pass2_progress.done,
            "Pass2Done in batch must set done=true"
        );
        assert_eq!(s.import.pass2_progress.rows_processed, 5_000);
        assert_eq!(s.import.pass2_progress.rows_per_table["orders"], 5_000);
    }

    #[test]
    fn throttled_batch_residual_flush_preserves_last_log_line() {
        // After the channel closes (None), any pending events must be flushed.
        // This test verifies that Pass2Log in a residual batch appears in log_lines.
        let mut s = AppState::default();
        let residual = vec![ProgressEvent::Pass2Log("Import complete".to_string())];
        for e in residual {
            s.apply_progress_event(e);
        }
        assert!(
            s.import
                .pass2_progress
                .log_lines
                .iter()
                .any(|l| l.contains("Import complete")),
            "residual log event must appear after flush"
        );
    }

    #[test]
    fn pass2_progress_constraints_skipped_default_false() {
        let p = Pass2Progress::default();
        assert!(
            !p.constraints_skipped,
            "constraints_skipped must default to false"
        );
    }

    #[test]
    fn project_state_skip_constraints_default_false() {
        let p = ProjectState::default();
        assert!(
            !p.skip_constraints,
            "skip_constraints must default to false"
        );
    }

    #[test]
    fn pass2_done_with_constraints_skipped_forces_constraints_complete() {
        let mut s = AppState::default();
        s.import.pass2_progress.constraints_skipped = true;
        s.apply_progress_event(ProgressEvent::Pass2Done {
            total_rows: 100,
            anomaly_count: 0,
            constraint_warning_count: 0,
            anomaly_dir: None,
        });
        assert!(
            s.import.pass2_progress.constraints_complete,
            "constraints_complete must be forced true when constraints_skipped"
        );
    }

    #[test]
    fn pass2_done_without_constraints_skipped_leaves_constraints_incomplete() {
        let mut s = AppState::default();
        s.import.pass2_progress.constraints_skipped = false;
        s.apply_progress_event(ProgressEvent::Pass2Done {
            total_rows: 100,
            anomaly_count: 0,
            constraint_warning_count: 0,
            anomaly_dir: None,
        });
        assert!(
            !s.import.pass2_progress.constraints_complete,
            "constraints_complete must not be forced when constraints_skipped is false"
        );
    }
}
