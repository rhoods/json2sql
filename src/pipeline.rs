//! CLI-independent import pipeline.
//!
//! [`PipelineConfig`] holds all resolved parameters (no `clap` types). [`run_pipeline`]
//! orchestrates Pass 1 → overrides → Pass 2 and can be called directly from tests or
//! other callers without going through the CLI.
//!
//! Fonctions :
//! - struct `PipelineConfig` — tous les paramètres résolus d'un import complet json2sql.
//! - fn `run_pipeline` — enchaîne stdin → Pass 1 → overrides → dry-run ou vérifications d'avant DDL → DB → Pass 2 → rapport.
//! - fn `PipelineConfig::from_cli` — la config d'un import tirée des options de la ligne de commande.
//! - fn `final_schemas` — le schéma final d'un import (celui du DDL), sans base : pour les tests de conservation (#270).
//!
//! Pass 2 :
//! - fn `pass2_config` — la config de Pass 2 tirée de la ligne de commande et du format détecté en Pass 1.
//! - fn `connect_and_create_tables` — connecte PG et crée les tables (DDL sans contraintes).
//! - fn `run_pass2` — lance l'insertion des données (interruptible par Ctrl-C).
//! - fn `ctrl_c_interrupt` — se résout sur Ctrl-C (arrêt propre de la Pass 2).
//! - fn `finalize_pass2` — rapport final + vérification du taux d'anomalie max.
//!
//! Proposition de groupes de colonnes (#78) :
//! - fn `suggest_groups` — schéma finalisé puis proposition `column_groups` de toutes les tables larges, au lieu d'un import.
//! - fn `finalized_schema` — stdin → Pass 1 ou snapshot → surcharges (→ split) : le schéma que partagent import et proposition.
//!
//! Résolution d'entrée :
//! - fn `resolve_input` — bufferise stdin dans un fichier temporaire si aucun chemin n'est fourni.
//!
//! Pass 1 :
//! - fn `load_or_infer_schema` — lance Pass 1 ou restaure un snapshot (`--schema-input`, sinon la clé `snapshot` du TOML), affiche le résumé.
//! - fn `toml_snapshot` — le snapshot que nomme la clé `snapshot` du TOML, s'il existe (217b, lecture seule).
//! - fn `warn_if_other_source` — avertit si le snapshot vient d'un autre JSON que l'entrée (empreinte, 217b).
//! - fn `restore_from_snapshot` — charge un `SchemaSnapshot` et ré-applique les overrides persistés.
//! - fn `pass1_config` — la config de Pass 1 tirée de la ligne de commande (seuils du split compris).
//! - fn `run_pass1_workers` — lance Pass 1 séquentiel ou parallèle selon `num_workers`, sans le split des tables larges.
//! - fn `print_schema_summary` — affiche les tables inférées.
//!
//! Warnings Pass 1 :
//! - fn `report_pass1_warnings` — dispatch vers les 5 warns ci-dessous.
//! - fn `warn_truncated_names` — avertit des noms de table tronqués.
//! - fn `warn_column_collisions` — avertit des collisions de noms de colonnes.
//! - fn `warn_overflow` — avertit du dépassement du plafond de 1600 colonnes.
//! - fn `warn_skip_cascade` — avertit des vrais enfants cascadés par un `Skip` (#47).
//! - fn `warn_depth` — avertit d'une profondeur de nesting excessive.
//!
//! Post-traitement schéma :
//! - fn `post_process_schema` — dispatch snapshot → overrides → split des tables larges → groupes de colonnes → rapport.
//! - fn `apply_schema_config` — applique le TOML de surcharges.
//! - fn `save_schema_snapshot` — sauvegarde le snapshot si demandé.
//! - fn `split_with_group_columns` — groupes automatiques (#91) puis split des tables larges (#238), après le snapshot ; le TOML l'emporte.
//! - fn `emit_schema_report` — écrit le rapport de stats (stderr ou fichier).
//!
//! Dry-run & rapports :
//! - fn `print_dry_run_ddl` — affiche le DDL sans connexion DB.
//! - fn `aggregate_anomaly_stats` — agrège les anomalies par table (triées par nombre décroissant).
//! - fn `report_pass2_results` — affiche le résumé d'import (lignes/anomalies par table).
//! - fn `report_anomalies_by_table` — les 10 tables les plus touchées par les anomalies, et le dossier des fichiers.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::anomaly::reporter::AnomalyFormat;
use crate::error::{J2sError, Result};
use crate::pass1::runner::{Pass1Config, Pass1Result};
use crate::schema::config::SkipCascadeWarning;
use crate::schema::finalizer::OverflowWarning;
use crate::schema::grouping::embedding::StaticEmbedder;
use crate::schema::grouping::suggest::{suggest, Suggestion};
use crate::schema::naming::{ColumnCollision, TruncatedName};
use crate::schema::strategies::StrategyName;
use crate::schema::table_schema::TableSchema;

/// All parameters for a full json2sql import, resolved from CLI args or built directly.
#[allow(clippy::struct_excessive_bools)] // CLI flags require individual bools; grouping would obscure semantics
pub struct PipelineConfig {
    /// Input JSON file. `None` → read from stdin (buffered to a temp file).
    pub input: Option<PathBuf>,
    /// Root table name.
    pub root_table: String,
    /// `PostgreSQL` connection URL. Required unless `dry_run` is true.
    pub db_url: Option<String>,
    /// Target `PostgreSQL` schema (default: `"public"`).
    pub pg_schema: String,
    /// Drop existing tables before import.
    pub drop_existing: bool,
    /// Print DDL to stdout and return without connecting to any database.
    pub dry_run: bool,
    /// Minimum string length (bytes) to use `TEXT` instead of `VARCHAR`.
    pub text_threshold: u32,
    /// Warn when nesting depth exceeds this value. `None` = disabled.
    pub depth_limit: Option<usize>,
    /// Wide-table column threshold for automatic `Unpivot`/`Jsonb` strategy assignment.
    pub wide_column_threshold: usize,
    /// Minimum sibling count required for automatic `SiblingMerge` merging.
    pub sibling_threshold: usize,
    /// Minimum Jaccard similarity for sibling merging.
    pub sibling_jaccard: f64,
    /// Minimum key frequency to keep a column in the main table (`AutoSplit`).
    pub stable_threshold: f64,
    /// Minimum key frequency for the automatic column groups to take a key (#238).
    pub group_floor: f64,
    /// Number of Pass 1 worker threads (1 = sequential).
    pub num_workers: usize,
    /// Strategies to disable during Pass 1.
    pub disabled_strategies: HashSet<StrategyName>,
    /// Number of parallel `PostgreSQL` connections for Pass 2 COPY.
    pub parallel: usize,
    /// Directory for per-table NDJSON anomaly streaming files.
    pub anomaly_dir: Option<PathBuf>,
    /// Stop Pass 2 after N root objects. `None` = full import.
    pub limit: Option<u64>,
    /// Format for the anomaly summary report.
    pub anomaly_format: AnomalyFormat,
    /// Write the anomaly summary report to this file (stdout if `None`).
    pub anomaly_output: Option<PathBuf>,
    /// Abort if the anomaly rate exceeds this threshold (0.0–1.0). `None` = disabled.
    pub max_anomaly_rate: Option<f64>,
    /// TOML file with manual type overrides applied after Pass 1.
    pub schema_config: Option<PathBuf>,
    /// Save the Pass 1 schema snapshot to this file for later reuse.
    pub schema_output: Option<PathBuf>,
    /// Load a previously saved Pass 1 snapshot and skip Pass 1 entirely.
    pub schema_input: Option<PathBuf>,
    /// Print Pass 1 schema statistics to stderr.
    pub schema_report: bool,
    /// Write Pass 1 schema statistics to this file instead of stderr.
    pub schema_report_output: Option<PathBuf>,
    /// Skip the `add_constraints` phase at the end of Pass 2.
    pub skip_constraints: bool,
    /// Raise `max_wal_size` to 16 GB for the duration of Pass 2, then restore it (see `Pass2Config::tune_wal`).
    pub tune_wal: bool,
    /// Split the wide tables into 1:1 tables of the column groups their names confirm (#91), after the snapshot is
    /// saved; a table whose TOML section has a `column_groups` key is left to the TOML.
    pub group_columns: bool,
    /// Apply the suffix grids the Pass 1 sample confirms before the column groups (#243); off, `--suggest` only
    /// proposes them.
    pub suffix_unpivots: bool,
    /// Take the numbered lists the Pass 1 sample confirms (`strIngredient1..20`) out of their tables into tables of
    /// rows, before the grids and the groups (#264).
    pub numbered_unpivots: bool,
}

/// Run the full json2sql import pipeline.
///
/// Orchestrates stdin buffering → Pass 1 (schema inference or snapshot load) →
/// schema override application → DDL creation → Pass 2 (data insertion) → reporting.
pub async fn run_pipeline(mut cfg: PipelineConfig) -> Result<()> {
    let (_stdin_temp, input_path, pass1) = finalized_schema(&mut cfg, true)?;

    if cfg.dry_run {
        print_dry_run_ddl(&pass1.schemas, &cfg.pg_schema, cfg.drop_existing);
        return Ok(());
    }

    let db_url = cfg.db_url.as_deref().ok_or_else(|| {
        J2sError::InvalidInput(
            "No database URL provided. Use --db-url or set DATABASE_URL, or pass dry_run=true."
                .to_string(),
        )
    })?;
    let mut pass2_cfg = pass2_config(&pass1, &cfg);
    // Before any DDL: a wrong --table must not drop the existing tables (--drop-existing).
    pass2_cfg.hint_format = Some(crate::pass2::runner::check_before_ddl(
        &input_path,
        &pass1.schemas,
        &pass2_cfg,
    )?);
    let client =
        connect_and_create_tables(db_url, &pass1.schemas, &cfg.pg_schema, cfg.drop_existing)
            .await?;
    let pass2 = run_pass2(&input_path, &pass1, &client, db_url, &pass2_cfg).await?;
    finalize_pass2(&pass2, &cfg)
}

impl PipelineConfig {
    /// The config of an import from the command-line options (`main` and the tests that run the CLI's import).
    #[must_use]
    #[allow(clippy::too_many_lines)] // one line per option
    pub fn from_cli(cli: crate::cli::Cli) -> Self {
        let disabled_strategies: HashSet<_> = if cli.no_sibling_merge {
            [StrategyName::Sibling].into()
        } else {
            HashSet::new()
        };
        let root_table = cli.root_table_name();
        Self {
            input: cli.input,
            root_table,
            db_url: cli.db_url,
            pg_schema: cli.schema,
            drop_existing: cli.drop_existing,
            dry_run: cli.dry_run,
            text_threshold: cli.text_threshold,
            depth_limit: cli.depth_limit,
            wide_column_threshold: cli.wide_column_threshold,
            sibling_threshold: cli.sibling_threshold,
            sibling_jaccard: cli.sibling_jaccard,
            stable_threshold: cli.stable_threshold,
            group_floor: cli.group_floor,
            num_workers: cli.workers,
            disabled_strategies,
            parallel: cli.parallel,
            anomaly_dir: cli.anomaly_dir,
            limit: cli.limit,
            anomaly_format: cli.anomaly_format,
            anomaly_output: cli.anomaly_output,
            max_anomaly_rate: cli.max_anomaly_rate,
            schema_config: cli.schema_config,
            schema_output: cli.schema_output,
            schema_input: cli.schema_input,
            schema_report: cli.schema_report,
            schema_report_output: cli.schema_report_output,
            skip_constraints: cli.no_constraints,
            tune_wal: cli.tune_wal,
            group_columns: !cli.no_group_columns,
            suffix_unpivots: !cli.no_suffix_unpivots,
            numbered_unpivots: !cli.no_numbered_unpivots,
        }
    }
}

/// The final schema of an import, the one its DDL creates, without touching a database: the tests that check every
/// value of the input lands somewhere (#270) read which columns hold JSON keys from it.
#[allow(dead_code)] // the binary compiles this module too: only the tests of tests/ call it
pub fn final_schemas(mut cfg: PipelineConfig) -> Result<Vec<TableSchema>> {
    let (_stdin_temp, _input_path, pass1) = finalized_schema(&mut cfg, true)?;
    Ok(pass1.schemas)
}

/// Propose a split of every wide table instead of importing (`--suggest`, #78): the same Pass 1 (or
/// snapshot) and overrides as an import, then a proposal for each eligible table by the rule of the automatic groups,
/// from the sample Pass 1 keeps (#152): the input is not read again. `--limit 0` turns the data signals off. With the folder of a static embedding `model`, the columns left
/// in a table also get the two groups nearest to their name; the model is read first, so a bad folder fails before
/// the long Pass 1. No database is touched.
pub fn suggest_groups(mut cfg: PipelineConfig, model: Option<&Path>) -> Result<Suggestion> {
    let embedder = model.map(StaticEmbedder::load).transpose()?;
    // Before the split, as the import (#200); the proposals see the keys of the group view (#152).
    let (_stdin_temp, _input_path, pass1) = finalized_schema(&mut cfg, false)?;
    let config = cfg
        .schema_config
        .as_deref()
        .map(crate::schema::config::SchemaConfig::from_file)
        .transpose()?;
    // The Pass 1 sample, as the import reads it (#152); `--limit 0` turns the data signals off.
    let samples: &[_] = if cfg.limit == Some(0) {
        &[]
    } else {
        &pass1.samples
    };
    suggest(
        &pass1.schemas,
        &pass1.stats,
        samples,
        config.as_ref(),
        &pass1_config(&cfg).registry,
        crate::schema::grouping::auto::AutoSteps {
            suffix_unpivots: cfg.suffix_unpivots,
            numbered_unpivots: cfg.numbered_unpivots,
        },
        embedder.as_ref(),
    )
}

async fn connect_and_create_tables(
    db_url: &str,
    schemas: &[TableSchema],
    pg_schema: &str,
    drop_existing: bool,
) -> Result<tokio_postgres::Client> {
    eprintln!("\nConnecting to PostgreSQL...");
    let client = crate::db::connection::connect(db_url).await?;
    eprintln!("Connected.");
    eprintln!("\nCreating tables in schema '{pg_schema}'...");
    crate::db::ddl::create_tables_no_constraints(&client, schemas, pg_schema, drop_existing, None)
        .await?;
    Ok(client)
}

/// The Pass 2 config of an import: command line, and the format Pass 1 (or the snapshot) detected.
fn pass2_config(pass1: &Pass1Result, cfg: &PipelineConfig) -> crate::pass2::Pass2Config {
    crate::pass2::Pass2Config {
        root_table: cfg.root_table.clone(),
        pg_schema: cfg.pg_schema.clone(),
        parallel: cfg.parallel,
        anomaly_dir: cfg.anomaly_dir.clone(),
        limit: cfg.limit,
        mem_flush_threshold_bytes: None,
        ram_high_watermark: None,
        ram_low_watermark: None,
        verbose: false,
        hint_format: pass1.detected_format.clone(),
        skip_constraints: cfg.skip_constraints,
        tune_wal: cfg.tune_wal,
    }
}

async fn run_pass2(
    input_path: &Path,
    pass1: &Pass1Result,
    client: &tokio_postgres::Client,
    db_url: &str,
    pass2_cfg: &crate::pass2::Pass2Config,
) -> Result<crate::pass2::runner::Pass2Result> {
    eprintln!("\nPass 2: inserting data...");
    crate::pass2::runner::run_interruptible(
        input_path,
        &pass1.schemas,
        client,
        db_url,
        pass2_cfg,
        None,
        ctrl_c_interrupt(),
    )
    .await
}

/// Resolves on Ctrl-C, so Pass 2 stops through its cleanup path (`max_wal_size`, autovacuum put
/// back). Never resolves if the handler cannot be installed.
async fn ctrl_c_interrupt() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
    eprintln!("\nInterrupted — restoring PostgreSQL settings before exit...");
}

fn finalize_pass2(pass2: &crate::pass2::runner::Pass2Result, cfg: &PipelineConfig) -> Result<()> {
    report_pass2_results(pass2, pass2.anomaly_collector.anomaly_dir());

    let total_anomalies = pass2.anomaly_collector.total_anomalies();
    if total_anomalies > 0 || cfg.anomaly_output.is_some() {
        crate::anomaly::reporter::write_report(
            &pass2.anomaly_collector,
            &cfg.anomaly_format,
            cfg.anomaly_output.as_deref(),
        )?;
    }

    if let Some(max_rate) = cfg.max_anomaly_rate {
        let actual_rate = pass2.anomaly_collector.overall_anomaly_rate();
        if actual_rate > max_rate {
            return Err(J2sError::InvalidInput(format!(
                "Anomaly rate {:.4}% exceeds threshold {:.4}%",
                actual_rate * 100.0,
                max_rate * 100.0
            )));
        }
    }

    eprintln!("\nDone.");
    Ok(())
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

/// Stdin buffering, Pass 1 (or snapshot), schema overrides and, when `split`, the split of the wide tables: the
/// finalized schema, with the input path it was read from. The guard keeps a buffered stdin alive.
fn finalized_schema(
    cfg: &mut PipelineConfig,
    split: bool,
) -> Result<(Option<tempfile::NamedTempFile>, PathBuf, Pass1Result)> {
    let (stdin_temp, input_path) = resolve_input(std::mem::take(&mut cfg.input))?;
    // a buffered stdin has no fingerprint worth keeping or checking (217b)
    let source = stdin_temp.is_none().then_some(input_path.as_path());
    let mut pass1 = load_or_infer_schema(cfg, &input_path, source)?;
    let warnings = post_process_schema(&mut pass1, cfg, split, source)?;
    report_pass1_warnings(&pass1, cfg.depth_limit);
    for w in warnings {
        eprintln!("WARNING: {}", w.to_message());
    }
    Ok((stdin_temp, input_path, pass1))
}

/// Buffer stdin to a named temp file when no explicit input path is given.
/// Returns `(temp_file_guard, resolved_path)`. The guard must stay alive for
/// the duration of the pipeline so the temp file is not deleted prematurely.
fn resolve_input(input: Option<PathBuf>) -> Result<(Option<tempfile::NamedTempFile>, PathBuf)> {
    if let Some(path) = input {
        Ok((None, path))
    } else {
        eprintln!("No input specified, reading from stdin...");
        let mut temp = tempfile::NamedTempFile::new().map_err(J2sError::Io)?;
        std::io::copy(&mut std::io::stdin(), &mut temp).map_err(J2sError::Io)?;
        let path = temp.path().to_path_buf();
        eprintln!(
            "Buffered stdin to temp file ({} bytes).",
            temp.as_file().metadata().map_or(0, |m| m.len())
        );
        Ok((Some(temp), path))
    }
}

/// Run Pass 1 or restore from snapshot, then print the inferred schema summary.
fn load_or_infer_schema(
    cfg: &PipelineConfig,
    input_path: &Path,
    source: Option<&Path>,
) -> Result<Pass1Result> {
    let snapshot = match cfg.schema_input {
        Some(ref path) => Some(path.clone()),
        None => toml_snapshot(cfg)?,
    };
    let pass1 = if let Some(ref schema_path) = snapshot {
        restore_from_snapshot(schema_path, source)?
    } else {
        run_pass1_workers(input_path, cfg)?
    };
    print_schema_summary(&pass1);
    Ok(pass1)
}

/// The snapshot the `snapshot` key of the TOML names, when that file exists (217b); otherwise Pass 1 runs. Read only:
/// the CLI writes a snapshot with `--schema-output`, and `--schema-input` wins over the key.
fn toml_snapshot(cfg: &PipelineConfig) -> Result<Option<PathBuf>> {
    let Some(ref toml) = cfg.schema_config else {
        return Ok(None);
    };
    let Some(path) = crate::schema::config::SchemaConfig::from_file(toml)?.snapshot_path(toml)
    else {
        return Ok(None);
    };
    if path.exists() {
        return Ok(Some(path));
    }
    eprintln!(
        "Snapshot '{}' of the schema config not found: running Pass 1.",
        path.display()
    );
    Ok(None)
}

/// The snapshot was made from another JSON file than the input (size or date, 217b): a warning, the import goes on.
fn warn_if_other_source(
    fingerprint: Option<&crate::schema::persistence::SourceFingerprint>,
    input: Option<&Path>,
) {
    if let Some(message) = fingerprint
        .zip(input)
        .and_then(|(fp, input)| fp.differs_from(input))
    {
        eprintln!("WARNING: {message}");
    }
}

#[allow(clippy::too_many_lines)] // one line per snapshot field, named on purpose (#133)
fn restore_from_snapshot(schema_path: &Path, source: Option<&Path>) -> Result<Pass1Result> {
    eprintln!(
        "Loading schema snapshot from '{}'...",
        schema_path.display()
    );
    // No `..`: a field added to the snapshot does not compile until it is read here or set aside (#133).
    let crate::schema::persistence::SchemaSnapshot {
        version: _, // checked by `load`
        total_rows,
        mut schemas,
        truncated_names,
        column_collisions,
        stats,
        strategy_overrides,
        overflow_warnings,
        detected_format,
        group_columns,
        samples,
        source: snapshot_source,
    } = crate::schema::persistence::load(schema_path)?;
    warn_if_other_source(snapshot_source.as_ref(), source);
    let skip_cascade_warnings = if strategy_overrides.is_empty() {
        Vec::new()
    } else {
        crate::schema::config::apply_user_overrides(&mut schemas, &strategy_overrides)
    };
    eprintln!(
        "Snapshot loaded: {} tables, {total_rows} rows originally scanned.",
        schemas.len()
    );
    Ok(Pass1Result {
        schemas,
        total_rows,
        stats,
        truncated_names,
        column_collisions,
        overflow_warnings,
        skip_cascade_warnings,
        detected_format,
        group_columns,
        samples,
    })
}

#[allow(clippy::too_many_lines)] // verbose config struct construction, not multiple responsibilities
fn pass1_config(cfg: &PipelineConfig) -> Pass1Config {
    Pass1Config {
        root_table: cfg.root_table.clone(),
        registry: crate::schema::registry::RegistryConfig {
            text_threshold: cfg.text_threshold,
            wide_column_threshold: cfg.wide_column_threshold,
            sibling_threshold: cfg.sibling_threshold,
            sibling_jaccard: cfg.sibling_jaccard,
            stable_threshold: cfg.stable_threshold,
            group_floor: cfg.group_floor,
            disabled_strategies: cfg.disabled_strategies.clone(),
        },
        num_workers: None,
    }
}

fn run_pass1_workers(input_path: &Path, cfg: &PipelineConfig) -> Result<Pass1Result> {
    eprintln!(
        "Pass 1: inferring schema from '{}'...",
        input_path.display()
    );
    let base_cfg = pass1_config(cfg);
    if cfg.num_workers > 1 {
        let (workers, capped) = crate::pass1::runner::effective_workers(cfg.num_workers);
        if let Some(cap) = capped {
            eprintln!(
                "WARNING: num_workers {} exceeds available CPUs ({}); clamped to {}.",
                cfg.num_workers, cap, cap
            );
        }
        eprintln!("Using {workers} parallel workers for schema inference.");
        crate::pass1::runner::run_parallel_before_split(
            input_path,
            &Pass1Config {
                num_workers: Some(workers),
                ..base_cfg
            },
            None,
        )
    } else {
        crate::pass1::runner::run_before_split(input_path, &base_cfg, None)
    }
}

fn print_schema_summary(pass1: &Pass1Result) {
    eprintln!("\nInferred schema ({} tables):", pass1.schemas.len());
    for schema in &pass1.schemas {
        eprintln!(
            "  {} ({} columns){}",
            schema.name,
            schema.columns.len(),
            schema
                .parent_table
                .as_deref()
                .map_or_default(|p| format!(" → parent: {p}"))
        );
    }
}

/// Emit Pass 1 warnings: truncated names, column collisions, overflow, depth limit.
fn report_pass1_warnings(pass1: &Pass1Result, depth_limit: Option<usize>) {
    warn_truncated_names(&pass1.truncated_names);
    warn_column_collisions(&pass1.column_collisions);
    warn_overflow(&pass1.overflow_warnings);
    warn_skip_cascade(&pass1.skip_cascade_warnings);
    warn_depth(&pass1.schemas, depth_limit);
}

fn warn_truncated_names(names: &[TruncatedName]) {
    if names.is_empty() {
        return;
    }
    eprintln!(
        "\nWARNING: {} table name(s) exceeded 63 chars and were truncated:",
        names.len()
    );
    for t in names {
        eprintln!(
            "  {} → {} (original: {})",
            t.full_name, t.pg_name, t.original_path
        );
    }
}

fn warn_column_collisions(collisions: &[ColumnCollision]) {
    if collisions.is_empty() {
        return;
    }
    let total: usize = collisions.iter().map(|c| c.original_names.len()).sum();
    eprintln!(
        "\nWARNING: {} column name collision(s) resolved by hash suffix ({} fields affected):",
        collisions.len(),
        total
    );
    for collision in collisions {
        eprintln!(
            "  table '{}': {} fields all sanitize to '{}' →",
            collision.table_name,
            collision.original_names.len(),
            collision.sanitized_name
        );
        for (orig, resolved) in collision
            .original_names
            .iter()
            .zip(&collision.resolved_names)
        {
            eprintln!("    '{orig}' → '{resolved}'");
        }
    }
}

fn warn_overflow(warnings: &[OverflowWarning]) {
    if warnings.is_empty() {
        return;
    }
    eprintln!(
        "\nWARNING: {} table(s) exceeded PostgreSQL's 1600-column limit and were converted to JSONB:",
        warnings.len()
    );
    for w in warnings {
        eprintln!(
            "  {} ({} data columns → single 'data JSONB' column)",
            w.table_name, w.original_column_count
        );
    }
    eprintln!(
        "  Their sub-objects stay inside the JSONB column: no child table is created for them."
    );
}

fn warn_skip_cascade(warnings: &[SkipCascadeWarning]) {
    if warnings.is_empty() {
        return;
    }
    eprintln!(
        "\nWARNING: {} table(s) removed by Skip cascaded onto real children:",
        warnings.len()
    );
    for w in warnings {
        eprintln!("  {} → {}", w.removed_table, w.cascaded_children.join(", "));
    }
}

fn warn_depth(schemas: &[TableSchema], depth_limit: Option<usize>) {
    let Some(limit) = depth_limit else { return };
    let deep: Vec<_> = schemas.iter().filter(|s| s.depth > limit).collect();
    if deep.is_empty() {
        return;
    }
    eprintln!(
        "\nWARNING: {} table(s) exceed depth limit of {}:",
        deep.len(),
        limit
    );
    for s in &deep {
        eprintln!("  {} (depth {})", s.name, s.depth);
    }
}

/// Save the snapshot, apply schema config overrides, split the wide tables (when `split`), split into column groups
/// and emit the stats report. The snapshot is saved first, before the split: a later run reloads it with another
/// TOML and splits again from its statistics, without Pass 1. The TOML sees every key of a wide table; the automatic
/// groups of `--group-columns` come after the split, as the Pass 1 samples they read (#200).
fn post_process_schema(
    pass1: &mut Pass1Result,
    cfg: &PipelineConfig,
    split: bool,
    source: Option<&Path>,
) -> Result<Vec<crate::schema::config::ConfigWarning>> {
    save_schema_snapshot(pass1, cfg, source)?;
    let warnings = apply_schema_config(pass1, cfg)?;
    if split {
        split_with_group_columns(pass1, cfg)?;
    }
    emit_schema_report(pass1, cfg)?;
    Ok(warnings)
}

/// The automatic column groups (#91), then the split of the wide tables (#238): the groups the names and the Pass 1
/// sample confirm, for every wide table when `--group-columns` (or, without it, the tables ticked in the UI snapshot
/// that was loaded, D3) whose TOML section has no `column_groups` key (even empty: that is the opt-out). Runs after the
/// snapshot is saved, so that a snapshot never holds automatic groups and a TOML given later still wins (D1). Its
/// warnings say they come from the strategy. The rule is `split_with_groups`, shared with the UI (#217).
fn split_with_group_columns(pass1: &mut Pass1Result, cfg: &PipelineConfig) -> Result<()> {
    let config = cfg
        .schema_config
        .as_deref()
        .map(crate::schema::config::SchemaConfig::from_file)
        .transpose()?;
    // shortcut: reads the small TOML a second time after apply_schema_config; pass the parsed config down if it grows.
    let (overflow, warnings, _) = crate::schema::grouping::auto::split_with_groups(
        &mut pass1.schemas,
        &mut pass1.stats,
        &pass1.samples,
        config.as_ref(),
        &pass1_config(cfg).registry,
        (cfg.group_columns, &pass1.group_columns),
        crate::schema::grouping::auto::AutoSteps {
            suffix_unpivots: cfg.suffix_unpivots,
            numbered_unpivots: cfg.numbered_unpivots,
        },
    );
    pass1.overflow_warnings.extend(overflow);
    for w in warnings {
        let message = w.to_message();
        let message = message.strip_prefix("schema-config: ").unwrap_or(&message);
        // a numbered list taken out is a notice, not a problem (#264)
        let label = if matches!(w, crate::schema::config::ConfigWarning::NumberedList { .. }) {
            "numbered-unpivots"
        } else {
            "WARNING: group-columns"
        };
        eprintln!("{label}: {message}");
    }
    Ok(())
}

fn apply_schema_config(
    pass1: &mut Pass1Result,
    cfg: &PipelineConfig,
) -> Result<Vec<crate::schema::config::ConfigWarning>> {
    let Some(ref config_path) = cfg.schema_config else {
        return Ok(vec![]);
    };
    eprintln!(
        "\nApplying schema overrides from '{}'...",
        config_path.display()
    );
    let warnings = crate::schema::config::apply_config_file(
        &mut pass1.schemas,
        &mut pass1.stats,
        config_path,
    )?;
    eprintln!("Schema after overrides: {} tables", pass1.schemas.len());
    Ok(warnings)
}

fn save_schema_snapshot(
    pass1: &Pass1Result,
    cfg: &PipelineConfig,
    source: Option<&Path>,
) -> Result<()> {
    let Some(ref out_path) = cfg.schema_output else {
        return Ok(());
    };
    let snapshot = crate::schema::persistence::SchemaSnapshot {
        version: crate::schema::persistence::format_version(&pass1.schemas),
        total_rows: pass1.total_rows,
        schemas: pass1.schemas.clone(),
        truncated_names: pass1.truncated_names.clone(),
        column_collisions: pass1.column_collisions.clone(),
        stats: pass1.stats.clone(),
        strategy_overrides: std::collections::HashMap::new(),
        overflow_warnings: pass1.overflow_warnings.clone(),
        detected_format: pass1.detected_format.clone(),
        group_columns: pass1.group_columns.clone(),
        samples: pass1.samples.clone(),
        source: source.and_then(crate::schema::persistence::SourceFingerprint::of),
    };
    crate::schema::persistence::write_snapshot(&snapshot, out_path, false)?;
    eprintln!("Schema snapshot saved to '{}'.", out_path.display());
    Ok(())
}

fn emit_schema_report(pass1: &Pass1Result, cfg: &PipelineConfig) -> Result<()> {
    if !cfg.schema_report && cfg.schema_report_output.is_none() {
        return Ok(());
    }
    if let Some(ref path) = cfg.schema_report_output {
        let mut file = std::fs::File::create(path).map_err(J2sError::Io)?;
        crate::schema::stats::write_text_report(&pass1.stats, pass1.total_rows, &mut file)
            .map_err(J2sError::Io)?;
    } else {
        crate::schema::stats::write_text_report(
            &pass1.stats,
            pass1.total_rows,
            &mut std::io::stderr(),
        )
        .map_err(J2sError::Io)?;
    }
    Ok(())
}

/// Print to stdout the statements Pass 2 runs, phase by phase, built by the functions it uses (#148).
/// Without a database, the steps that depend on it are left out: the FKs of a previous import
/// dropped before the load, and the PKs already there skipped.
fn print_dry_run_ddl(
    schemas: &[crate::schema::table_schema::TableSchema],
    pg_schema: &str,
    drop_existing: bool,
) {
    use crate::db::ddl;
    println!("-- DDL generated by json2sql (dry-run, no database connection)\n");
    if drop_existing && !schemas.is_empty() {
        println!("{};\n", ddl::build_batch_drop_sql(schemas, pg_schema));
    }
    for schema in schemas {
        println!(
            "{};\n",
            ddl::generate_create_table_no_constraints(schema, pg_schema)
        );
    }
    println!("-- After the data load:\n");
    for schema in schemas {
        println!("{};", ddl::generate_add_pk_sql(schema, pg_schema));
    }
    for sql in schemas
        .iter()
        .filter_map(|s| ddl::generate_add_fk_sql(s, pg_schema))
    {
        println!("{sql};");
    }
    for sql in schemas
        .iter()
        .filter_map(|s| ddl::generate_validate_fk_sql(s, pg_schema))
    {
        println!("{sql};");
    }
}

/// Aggregate anomaly summaries by table: returns `(table, anomaly_count, total_rows)` sorted
/// by anomaly count descending, ties broken alphabetically.
fn aggregate_anomaly_stats(
    summaries: &[crate::anomaly::collector::AnomalySummary],
) -> Vec<(String, u64, u64)> {
    let mut by_table: std::collections::HashMap<String, (u64, u64)> =
        std::collections::HashMap::new();
    for s in summaries {
        let e = by_table.entry(s.table.clone()).or_insert((0, s.total_rows));
        e.0 += s.anomaly_count;
    }
    let mut stats: Vec<(String, u64, u64)> = by_table
        .into_iter()
        .map(|(t, (anom, rows))| (t, anom, rows))
        .collect();
    stats.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    stats
}

/// Print the import summary (rows per table + top anomaly tables).
fn report_pass2_results(pass2: &crate::pass2::runner::Pass2Result, anomaly_dir: Option<&Path>) {
    eprintln!("\n=== Import Summary ===");
    let mut table_names: Vec<&String> = pass2.rows_per_table.keys().collect();
    table_names.sort();
    for name in &table_names {
        eprintln!("  {name}: {} rows", pass2.rows_per_table[*name]);
    }

    let total_rows: u64 = pass2.rows_per_table.values().sum();
    let total_anomalies = pass2.anomaly_collector.total_anomalies();
    eprintln!("\nTotal rows inserted: {total_rows}");
    eprintln!("Total anomalies:     {total_anomalies}");

    if total_anomalies > 0 {
        report_anomalies_by_table(pass2, anomaly_dir);
    }
}

/// The 10 tables with the most anomalies, and where the anomaly files are.
fn report_anomalies_by_table(
    pass2: &crate::pass2::runner::Pass2Result,
    anomaly_dir: Option<&Path>,
) {
    let summaries = pass2.anomaly_collector.summaries();
    let table_stats = aggregate_anomaly_stats(&summaries);
    eprintln!("\nAnomalies by table (top 10):");
    for (table, anom, rows) in table_stats.iter().take(10) {
        #[allow(clippy::cast_precision_loss)]
        let rate = if *rows > 0 {
            *anom as f64 / *rows as f64 * 100.0
        } else {
            0.0
        };
        eprintln!("  {table:40} {anom:>8} anomalies / {rows:>10} rows ({rate:.2}%)");
    }
    if table_stats.len() > 10 {
        eprintln!(
            "  ... and {} more tables with anomalies",
            table_stats.len() - 10
        );
    }
    if let Some(dir) = anomaly_dir {
        eprintln!("\nAnomaly files written to: {}", dir.display());
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use crate::anomaly::collector::AnomalySummary;
    use crate::anomaly::reporter::AnomalyFormat;
    use crate::pass1::runner::Pass1Result;
    use crate::schema::config::ConfigWarning;
    use crate::schema::table_schema::TableSchema;

    fn minimal_pass1(schemas: Vec<TableSchema>) -> Pass1Result {
        Pass1Result {
            schemas,
            total_rows: 0,
            stats: vec![],
            truncated_names: vec![],
            column_collisions: vec![],
            overflow_warnings: vec![],
            skip_cascade_warnings: vec![],
            detected_format: None,
            group_columns: vec![],
            samples: vec![],
        }
    }

    #[allow(clippy::too_many_lines)] // flat struct literal, one line per field
    fn minimal_pipeline_cfg(schema_config: Option<std::path::PathBuf>) -> PipelineConfig {
        PipelineConfig {
            input: None,
            root_table: "root".to_string(),
            db_url: None,
            pg_schema: "public".to_string(),
            drop_existing: false,
            dry_run: false,
            text_threshold: 256,
            depth_limit: None,
            wide_column_threshold: 50,
            sibling_threshold: 3,
            sibling_jaccard: 0.8,
            stable_threshold: 0.8,
            group_floor: 0.01,
            num_workers: 1,
            disabled_strategies: std::collections::HashSet::new(),
            parallel: 1,
            anomaly_dir: None,
            limit: None,
            anomaly_format: AnomalyFormat::Json,
            anomaly_output: None,
            max_anomaly_rate: None,
            schema_config,
            schema_output: None,
            schema_input: None,
            schema_report: false,
            schema_report_output: None,
            skip_constraints: false,
            tune_wal: false,
            group_columns: false,
            suffix_unpivots: false,
            numbered_unpivots: false,
        }
    }

    #[test]
    fn pipeline_config_skip_constraints_false_means_run_constraints() {
        let cfg = minimal_pipeline_cfg(None);
        assert!(
            !cfg.skip_constraints,
            "default skip_constraints must be false"
        );
    }

    #[test]
    fn pipeline_config_skip_constraints_true_propagates() {
        let cfg = PipelineConfig {
            skip_constraints: true,
            ..minimal_pipeline_cfg(None)
        };
        assert!(
            cfg.skip_constraints,
            "skip_constraints must be settable to true"
        );
    }

    /// Objects with two families of six columns and twelve unrelated ones, all filled.
    fn wide_jsonl(rows: usize) -> tempfile::NamedTempFile {
        use std::io::Write;
        const OTHER: [&str; 12] = [
            "quartz", "bamboo", "violin", "ember", "glacier", "harbor", "lantern", "meadow",
            "oyster", "pebble", "saddle", "thimble",
        ];
        let names: Vec<String> = ('a'..='f')
            .flat_map(|c| [format!("kiwi_{c}"), format!("zulu_{c}")])
            .chain(OTHER.iter().map(|n| (*n).to_string()))
            .collect();
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for i in 0..rows {
            let object: serde_json::Map<String, serde_json::Value> = names
                .iter()
                .map(|n| (n.clone(), serde_json::json!(format!("v{}", i % 5))))
                .collect();
            writeln!(file, "{}", serde_json::Value::Object(object)).unwrap();
        }
        file
    }

    fn cfg_for(file: &tempfile::NamedTempFile) -> PipelineConfig {
        PipelineConfig {
            input: Some(file.path().to_path_buf()),
            ..minimal_pipeline_cfg(None)
        }
    }

    #[test]
    fn suggest_groups_runs_pass_1_then_reads_the_rows_of_the_wide_table() {
        let file = wide_jsonl(60);
        let s = suggest_groups(cfg_for(&file), None).unwrap();
        assert_eq!(s.tables, ["root"]);
        let parsed: toml::Table =
            toml::from_str(&s.toml).unwrap_or_else(|e| panic!("{e}\n{}", s.toml));
        let groups = parsed["root"]["column_groups"].as_table().unwrap();
        assert!(
            groups.contains_key("kiwi") && groups.contains_key("zulu"),
            "{:?}",
            groups.keys().collect::<Vec<_>>()
        );
        assert!(
            s.report.contains("Data signals: on, 60 rows sampled"),
            "{}",
            s.report
        );
    }

    #[test]
    fn suggest_groups_reads_the_sample_of_pass_1_and_a_zero_limit_turns_it_off() {
        // #152: no second read of the file; --limit only bounds Pass 2, but 0 still turns the data signals off
        let file = wide_jsonl(60);
        let with = |limit| {
            suggest_groups(
                PipelineConfig {
                    limit,
                    ..cfg_for(&file)
                },
                None,
            )
            .unwrap()
            .report
        };
        let report = with(Some(25));
        assert!(
            report.contains("Data signals: on, 60 rows sampled"),
            "{report}"
        );
        let report = with(Some(0));
        assert!(
            report.contains("Data signals: off") && report.contains("--limit 0"),
            "{report}"
        );
    }

    #[test]
    fn suggest_groups_proposes_every_wide_table_of_the_file_from_one_sample() {
        use std::io::Write;
        let wide = |i: usize| -> serde_json::Map<String, serde_json::Value> {
            ('a'..='f')
                .flat_map(|c| [format!("kiwi_{c}"), format!("zulu_{c}")])
                .chain((0..12).map(|n| format!("filler{}", char::from(b'a' + n))))
                .map(|name| (name, serde_json::json!(format!("v{}", i % 5))))
                .collect()
        };
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for i in 0..60 {
            let mut object = wide(i);
            object.insert("props".to_string(), serde_json::Value::Object(wide(i)));
            writeln!(file, "{}", serde_json::Value::Object(object)).unwrap();
        }
        let s = suggest_groups(cfg_for(&file), None).unwrap();
        assert_eq!(s.tables, ["root", "root_props"]);
        assert_eq!(
            s.report
                .matches("Data signals: on, 60 rows sampled")
                .count(),
            2,
            "{}",
            s.report
        );
    }

    /// The tables of the finalized schema of `cfg`.
    fn table_names(cfg: PipelineConfig) -> Vec<String> {
        let mut cfg = cfg;
        let (_temp, _path, pass1) = finalized_schema(&mut cfg, true).unwrap();
        pass1.schemas.iter().map(|s| s.name.clone()).collect()
    }

    /// `cfg_for(file)` with `--group-columns`.
    fn grouped(file: &tempfile::NamedTempFile) -> PipelineConfig {
        PipelineConfig {
            group_columns: true,
            ..cfg_for(file)
        }
    }

    fn with_toml(cfg: PipelineConfig, text: &str) -> (PipelineConfig, tempfile::NamedTempFile) {
        let toml = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(toml.path(), text).unwrap();
        (
            PipelineConfig {
                schema_config: Some(toml.path().to_path_buf()),
                ..cfg
            },
            toml,
        )
    }

    #[test]
    fn group_columns_splits_the_wide_tables_by_their_names() {
        let file = wide_jsonl(60);
        assert_eq!(
            table_names(grouped(&file)),
            ["root", "root_kiwi", "root_zulu"]
        );
    }

    /// 217b: `column_groups = "auto"` asks for the automatic groups on that table only, without `--group-columns`.
    #[test]
    fn column_groups_auto_in_the_toml_splits_that_table_by_its_names() {
        let file = wide_jsonl(60);
        let (cfg, _toml) = with_toml(cfg_for(&file), "[root]\ncolumn_groups = \"auto\"\n");
        let mut cfg = cfg;
        let (_temp, _path, pass1) = finalized_schema(&mut cfg, true).unwrap();
        assert_eq!(
            pass1
                .schemas
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["root", "root_kiwi", "root_zulu"]
        );
        let root = TableSchema::new("root".to_string(), vec!["root".to_string()], 0);
        assert_eq!(
            apply_schema_config(&mut minimal_pass1(vec![root]), &cfg).unwrap(),
            [],
            "\"auto\" is not a malformed column_groups"
        );
    }

    #[test]
    fn another_string_in_column_groups_is_still_malformed() {
        let file = wide_jsonl(60);
        let (mut cfg, _toml) = with_toml(cfg_for(&file), "[root]\ncolumn_groups = \"yes\"\n");
        let (_temp, _path, pass1) = finalized_schema(&mut cfg, true).unwrap();
        assert_eq!(pass1.schemas.len(), 1);
    }

    #[test]
    fn without_group_columns_nothing_is_split() {
        let file = wide_jsonl(60);
        let mut cfg = cfg_for(&file);
        let (_temp, _path, pass1) = finalized_schema(&mut cfg, true).unwrap();
        assert_eq!(pass1.schemas.len(), 1);
        assert_eq!(pass1.schemas[0].column_groups.len(), 0);
    }

    #[test]
    fn the_column_groups_of_the_toml_win_over_the_strategy() {
        let file = wide_jsonl(60);
        let (cfg, _toml) = with_toml(
            grouped(&file),
            "[root.column_groups]\nmine = [\"quartz\", \"bamboo\", \"violin\"]\n",
        );
        assert_eq!(table_names(cfg), ["root", "root_mine"]);
    }

    #[test]
    fn an_empty_column_groups_in_the_toml_keeps_the_table_whole() {
        let file = wide_jsonl(60);
        let (cfg, _toml) = with_toml(grouped(&file), "[root]\ncolumn_groups = {}\n");
        assert_eq!(table_names(cfg), ["root"]);
    }

    #[test]
    fn the_snapshot_is_saved_before_the_strategy() {
        // #91 D1: a later TOML must still be able to win, so the automatic groups are never in a snapshot
        let file = wide_jsonl(60);
        let snapshot = tempfile::NamedTempFile::new().unwrap();
        let cfg = PipelineConfig {
            schema_output: Some(snapshot.path().to_path_buf()),
            ..grouped(&file)
        };
        assert_eq!(table_names(cfg).len(), 3);
        let saved = crate::schema::persistence::load(snapshot.path()).unwrap();
        assert_eq!(saved.schemas.len(), 1);
        assert_eq!(
            saved.version,
            crate::schema::persistence::SCHEMA_FORMAT_VERSION
        );
    }

    #[test]
    fn the_statistics_of_the_moved_columns_follow_them_to_their_group_table() {
        let file = wide_jsonl(60);
        let mut cfg = grouped(&file);
        let (_temp, _path, pass1) = finalized_schema(&mut cfg, true).unwrap();
        let tables: Vec<(&str, &str)> = pass1
            .stats
            .iter()
            .map(|s| (s.table_name.as_str(), s.column_name.as_str()))
            .collect();
        assert!(tables.contains(&("root_kiwi", "kiwi_a")), "{tables:?}");
        assert!(!tables.contains(&("root", "kiwi_a")), "{tables:?}");
    }

    /// Lines with the same wide object at the root and under `props`: the tables `root` and `root_props`.
    fn two_wide_jsonl(rows: usize) -> tempfile::NamedTempFile {
        use std::io::Write;
        let wide = |i: usize| -> serde_json::Map<String, serde_json::Value> {
            ('a'..='f')
                .flat_map(|c| [format!("kiwi_{c}"), format!("zulu_{c}")])
                .chain((0..12).map(|n| format!("filler{}", char::from(b'a' + n))))
                .map(|name| (name, serde_json::json!(format!("v{}", i % 5))))
                .collect()
        };
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for i in 0..rows {
            let mut object = wide(i);
            object.insert("props".to_string(), serde_json::Value::Object(wide(i)));
            writeln!(file, "{}", serde_json::Value::Object(object)).unwrap();
        }
        file
    }

    /// Runs `cfg` once to save its snapshot, and returns the snapshot file.
    fn snapshot_of(cfg: PipelineConfig) -> tempfile::NamedTempFile {
        let snapshot = tempfile::NamedTempFile::new().unwrap();
        table_names(PipelineConfig {
            schema_output: Some(snapshot.path().to_path_buf()),
            ..cfg
        });
        snapshot
    }

    /// `cfg` reading the snapshot `snapshot` instead of running Pass 1 on an input that does not exist.
    fn from_snapshot(snapshot: &tempfile::NamedTempFile, group_columns: bool) -> PipelineConfig {
        PipelineConfig {
            input: Some("/nonexistent/input.json".into()),
            schema_input: Some(snapshot.path().to_path_buf()),
            group_columns,
            ..minimal_pipeline_cfg(None)
        }
    }

    fn sorted(mut names: Vec<String>) -> Vec<String> {
        names.sort();
        names
    }

    /// 217b: the `snapshot` key of the TOML, relative to its folder, is read instead of running Pass 1.
    #[test]
    fn the_snapshot_named_by_the_toml_is_read_without_reading_the_input() {
        let file = wide_jsonl(60);
        let dir = tempfile::tempdir().unwrap();
        table_names(PipelineConfig {
            schema_output: Some(dir.path().join("pass1.json")),
            ..cfg_for(&file)
        });
        let toml = dir.path().join("json2sql.toml");
        std::fs::write(&toml, "snapshot = \"pass1.json\"\n").unwrap();
        let cfg = PipelineConfig {
            input: Some("/nonexistent/input.json".into()),
            schema_config: Some(toml),
            ..minimal_pipeline_cfg(None)
        };
        assert_eq!(table_names(cfg), ["root"]);
    }

    #[test]
    fn a_snapshot_named_by_the_toml_that_is_missing_means_a_pass1() {
        let file = wide_jsonl(60);
        let dir = tempfile::tempdir().unwrap();
        let toml = dir.path().join("json2sql.toml");
        std::fs::write(&toml, "snapshot = \"pass1.json\"\n").unwrap();
        let cfg = PipelineConfig {
            schema_config: Some(toml),
            ..cfg_for(&file)
        };
        assert_eq!(table_names(cfg), ["root"]);
        assert!(
            !dir.path().join("pass1.json").exists(),
            "the CLI only reads the key"
        );
    }

    #[test]
    fn schema_output_records_the_fingerprint_of_the_input() {
        let file = wide_jsonl(60);
        let snapshot = snapshot_of(cfg_for(&file));
        let saved = crate::schema::persistence::load(snapshot.path()).unwrap();
        let source = saved.source.expect("the CLI records its input");
        assert_eq!(source.size, std::fs::metadata(file.path()).unwrap().len());
        assert_eq!(source.differs_from(file.path()), None);
    }

    #[test]
    fn a_snapshot_is_split_without_reading_the_input() {
        let file = wide_jsonl(60);
        let snapshot = snapshot_of(cfg_for(&file));
        assert_eq!(
            table_names(from_snapshot(&snapshot, true)),
            ["root", "root_kiwi", "root_zulu"]
        );
    }

    #[test]
    fn splitting_a_snapshot_gives_the_schema_of_a_direct_run() {
        let file = wide_jsonl(60);
        let direct = {
            let mut cfg = grouped(&file);
            serde_json::to_string(&finalized_schema(&mut cfg, true).unwrap().2.schemas).unwrap()
        };
        let snapshot = snapshot_of(grouped(&file));
        let mut cfg = from_snapshot(&snapshot, true);
        let again =
            serde_json::to_string(&finalized_schema(&mut cfg, true).unwrap().2.schemas).unwrap();
        assert_eq!(again, direct);
    }

    /// The snapshot is saved before the TOML (#200): it holds no group, and the TOML given again at the reload makes
    /// them, while `--group-columns` splits the other tables.
    #[test]
    fn a_snapshot_is_saved_before_the_toml_which_the_reload_applies_again() {
        const TOML: &str =
            "[root_props.column_groups]\nmine = [\"fillera\", \"fillerb\", \"fillerc\"]\n";
        let file = two_wide_jsonl(60);
        let (cfg, _toml) = with_toml(cfg_for(&file), TOML);
        let snapshot = snapshot_of(cfg);
        let saved = crate::schema::persistence::load(snapshot.path()).unwrap();
        assert!(saved.schemas.iter().all(|s| s.column_groups.is_empty()));
        let (cfg, _toml) = with_toml(from_snapshot(&snapshot, true), TOML);
        assert_eq!(
            sorted(table_names(cfg)),
            [
                "root",
                "root_kiwi",
                "root_props",
                "root_props_mine",
                "root_zulu"
            ]
        );
    }

    /// Lines of a wide root table: `nutrition_x` and `nutriscore_x` hold the same six values (the data confirm their
    /// fusion), and twelve unrelated columns their own values.
    fn fused_jsonl(rows: usize) -> tempfile::NamedTempFile {
        use std::io::Write;
        const OTHER: [&str; 12] = [
            "quartz", "bamboo", "violin", "ember", "glacier", "harbor", "lantern", "meadow",
            "oyster", "pebble", "saddle", "thimble",
        ];
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for i in 0..rows {
            let mut row = serde_json::Map::new();
            for p in ["nutrition", "nutriscore"] {
                for suffix in ["fat", "sugar", "salt", "fiber"] {
                    row.insert(
                        format!("{p}_{suffix}"),
                        serde_json::json!(format!("{suffix}{}", i % 6)),
                    );
                }
            }
            for n in OTHER {
                row.insert(n.to_string(), serde_json::json!(format!("{n}{}", i % 6)));
            }
            writeln!(file, "{}", serde_json::Value::Object(row)).unwrap();
        }
        file
    }

    #[test]
    fn group_columns_applies_the_fusions_the_data_of_pass_1_confirm() {
        // #91 phase 2: one pass over the file, and the fusion the names alone leave to confirm is applied
        let file = fused_jsonl(60);
        assert_eq!(
            table_names(grouped(&file)),
            ["root", "root_nutriscore_nutrition"]
        );
        let snapshot = snapshot_of(cfg_for(&file));
        assert_eq!(
            table_names(from_snapshot(&snapshot, true)),
            ["root", "root_nutriscore_nutrition"],
            "from the snapshot too"
        );
    }

    #[test]
    fn group_columns_applies_the_active_groups_suggest_groups_proposes() {
        // parity with --suggest when the sample holds the whole file
        let file = fused_jsonl(60);
        let s = suggest_groups(cfg_for(&file), None).unwrap();
        let parsed: toml::Table = toml::from_str(&s.toml).unwrap();
        let mut proposed: Vec<String> = parsed["root"]["column_groups"]
            .as_table()
            .unwrap()
            .keys()
            .map(|g| format!("root_{g}"))
            .collect();
        proposed.sort();
        let mut applied: Vec<String> = table_names(grouped(&file))
            .into_iter()
            .filter(|t| t != "root")
            .collect();
        applied.sort();
        assert_eq!(applied, proposed);
    }

    #[test]
    fn the_snapshot_carries_the_samples_of_pass_1_and_gives_them_back() {
        // #91 phase 2: every snapshot carries the data signals of its wide tables
        let file = wide_jsonl(60);
        let snapshot = snapshot_of(cfg_for(&file));
        let saved = crate::schema::persistence::load(snapshot.path()).unwrap();
        assert_eq!(saved.samples.len(), 1);
        assert_eq!(
            (
                saved.samples[0].table.as_str(),
                saved.samples[0].sample.presence.rows()
            ),
            ("root", 60)
        );
        let mut cfg = from_snapshot(&snapshot, false);
        let (_temp, _path, pass1) = finalized_schema(&mut cfg, true).unwrap();
        assert_eq!(pass1.samples.len(), 1);
        assert_eq!(pass1.samples[0].columns, saved.samples[0].columns);
    }

    #[test]
    fn the_tables_ticked_in_a_ui_snapshot_are_split_without_the_flag_and_stay_ticked() {
        // #91 D3: the CLI honors the switches of the UI, like its strategy overrides
        let file = two_wide_jsonl(60);
        let snapshot = snapshot_of(cfg_for(&file));
        let mut saved = crate::schema::persistence::load(snapshot.path()).unwrap();
        saved.group_columns = vec!["root_props".to_string()];
        crate::schema::persistence::write_snapshot(&saved, snapshot.path(), false).unwrap();
        let resaved = tempfile::NamedTempFile::new().unwrap();
        let cfg = PipelineConfig {
            schema_output: Some(resaved.path().to_path_buf()),
            ..from_snapshot(&snapshot, false)
        };
        assert_eq!(
            sorted(table_names(cfg)),
            ["root", "root_props", "root_props_kiwi", "root_props_zulu"]
        );
        let again = crate::schema::persistence::load(resaved.path()).unwrap();
        assert_eq!(again.group_columns, ["root_props"]);
        assert_eq!(
            again.schemas.len(),
            2,
            "the groups themselves are never saved"
        );
    }

    /// A model folder with the words `kiwi`, `zulu` and `quartz` as rows of two dimensions.
    fn toy_model() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let vocab = serde_json::json!({"[UNK]": 0, "kiwi": 1, "zulu": 2, "quartz": 3});
        let tokenizer = serde_json::json!({
            "normalizer": {"type": "BertNormalizer", "lowercase": true, "strip_accents": null},
            "pre_tokenizer": {"type": "BertPreTokenizer"},
            "model": {"type": "WordPiece", "vocab": vocab}
        });
        std::fs::write(dir.path().join("tokenizer.json"), tokenizer.to_string()).unwrap();
        let rows: [[f32; 2]; 4] = [[0.0, 0.0], [1.0, 0.0], [0.0, 1.0], [1.0, 1.0]];
        let header = serde_json::json!({"embeddings": {"dtype": "F32", "shape": [4, 2], "data_offsets": [0, 32]}}).to_string();
        let mut file = (header.len() as u64).to_le_bytes().to_vec();
        file.extend(header.bytes());
        file.extend(rows.iter().flatten().flat_map(|x| x.to_le_bytes()));
        std::fs::write(dir.path().join("model.safetensors"), file).unwrap();
        dir
    }

    #[test]
    fn suggest_groups_with_a_model_suggests_groups_for_the_columns_that_stay() {
        let (file, model) = (wide_jsonl(60), toy_model());
        let s = suggest_groups(cfg_for(&file), Some(model.path())).unwrap();
        assert!(
            s.report
                .contains("- `quartz` → `kiwi` (0.71), `zulu` (0.71)"),
            "{}",
            s.report
        );
    }

    #[test]
    fn suggest_groups_reads_the_model_before_the_long_pass_1() {
        let missing = std::path::Path::new("/nonexistent/model");
        let cfg = PipelineConfig {
            input: Some("/nonexistent/input.json".into()),
            ..minimal_pipeline_cfg(None)
        };
        let err = suggest_groups(cfg, Some(missing)).unwrap_err().to_string();
        assert!(
            err.contains("/nonexistent/model"),
            "the model fails first: {err}"
        );
    }

    #[test]
    fn suggest_groups_without_a_wide_table_says_what_is_needed() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "{\"id\": 1}\n{\"id\": 2}\n").unwrap();
        let err = suggest_groups(cfg_for(&file), None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("at least 20 data columns"), "{err}");
    }

    #[test]
    fn pass1_turns_scalar_arrays_into_array_columns() {
        // #84: no caller can ask for junction tables any more
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/users.jsonl");
        let cfg = PipelineConfig {
            root_table: "users".to_string(),
            ..minimal_pipeline_cfg(None)
        };
        let pass1 = run_pass1_workers(&path, &cfg).unwrap();
        let names: Vec<_> = pass1.schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(
            !names.contains(&"users_tags"),
            "no junction table expected, got {names:?}"
        );
        let users = pass1.schemas.iter().find(|s| s.name == "users").unwrap();
        let tags = users
            .find_by_original("tags")
            .expect("`tags` must be a column of `users`");
        assert!(
            matches!(tags.pg_type, crate::schema::type_tracker::PgType::Array(_)),
            "got {:?}",
            tags.pg_type
        );
    }

    #[test]
    fn apply_schema_config_none_returns_empty() {
        let mut pass1 = minimal_pass1(vec![]);
        let cfg = minimal_pipeline_cfg(None);
        let warnings = apply_schema_config(&mut pass1, &cfg).unwrap();
        assert_eq!(warnings, []);
    }

    /// `items`: `j2s_id`, the columns `x1` to `x3` for a group and `y1`.
    fn splittable_items() -> TableSchema {
        use crate::schema::table_schema::ColumnSchema;
        use crate::schema::type_tracker::PgType;
        let mut parent = TableSchema::new("items".to_string(), vec!["items".to_string()], 0);
        parent
            .columns
            .push(ColumnSchema::generated("j2s_id", PgType::Uuid));
        for name in ["x1", "x2", "x3", "y1"] {
            parent.columns.push(ColumnSchema {
                name: name.to_string(),
                original_name: name.to_string(),
                pg_type: PgType::Text,
                not_null: false,
                is_generated: false,
                is_parent_fk: false,
                numeric_scale: None,
            });
        }
        parent
    }

    fn stat_of(table: &str, column: &str) -> crate::schema::stats::ColumnStats {
        crate::schema::stats::ColumnStats {
            table_name: table.to_string(),
            column_name: column.to_string(),
            original_name: column.to_string(),
            pg_type: crate::schema::type_tracker::PgType::Text,
            total_count: 5,
            null_count: 0,
            type_histogram: Vec::new(),
        }
    }

    #[test]
    fn apply_schema_config_moves_the_statistics_of_a_column_to_its_group_table() {
        let mut pass1 = minimal_pass1(vec![splittable_items()]);
        pass1.stats = vec![stat_of("items", "x1"), stat_of("items", "y1")];
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            tmp.path(),
            "[items.column_groups]\nalpha = [\"x1\", \"x2\", \"x3\"]\n",
        )
        .unwrap();
        let cfg = minimal_pipeline_cfg(Some(tmp.path().to_path_buf()));
        assert_eq!(apply_schema_config(&mut pass1, &cfg).unwrap(), []);
        assert_eq!(pass1.schemas.len(), 2);
        let stats: Vec<(&str, &str)> = pass1
            .stats
            .iter()
            .map(|s| (s.table_name.as_str(), s.column_name.as_str()))
            .collect();
        assert_eq!(stats, [("items", "y1"), ("items_alpha", "x1")]);
    }

    #[test]
    fn apply_schema_config_propagates_unknown_table_warning() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), "[ghost_table]\nage = \"INTEGER\"\n").unwrap();

        let mut pass1 = minimal_pass1(vec![TableSchema::new(
            "real_table".to_string(),
            vec!["real_table".to_string()],
            0,
        )]);
        let cfg = minimal_pipeline_cfg(Some(tmp.path().to_path_buf()));
        let warnings = apply_schema_config(&mut pass1, &cfg).unwrap();
        assert_eq!(
            warnings,
            vec![ConfigWarning::UnknownTable("ghost_table".to_string())]
        );
    }

    fn summary(table: &str, anomaly_count: u64, total_rows: u64) -> AnomalySummary {
        AnomalySummary {
            table: table.to_string(),
            column: String::new(),
            expected_type: String::new(),
            anomaly_count,
            total_rows,
            anomaly_rate: 0.0,
            examples: vec![],
        }
    }

    #[test]
    fn test_aggregate_anomaly_stats_sorts_by_count_desc() {
        let summaries = vec![
            summary("a", 5, 100),
            summary("b", 20, 200),
            summary("c", 1, 50),
        ];
        let stats = aggregate_anomaly_stats(&summaries);
        assert_eq!(stats[0].0, "b");
        assert_eq!(stats[1].0, "a");
        assert_eq!(stats[2].0, "c");
    }

    #[test]
    fn test_aggregate_anomaly_stats_merges_same_table() {
        let summaries = vec![summary("t", 3, 10), summary("t", 7, 10)];
        let stats = aggregate_anomaly_stats(&summaries);
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0], ("t".to_string(), 10, 10));
    }

    #[test]
    fn test_aggregate_anomaly_stats_tie_broken_by_name() {
        let summaries = vec![summary("z", 5, 100), summary("a", 5, 100)];
        let stats = aggregate_anomaly_stats(&summaries);
        assert_eq!(stats[0].0, "a");
        assert_eq!(stats[1].0, "z");
    }

    #[test]
    fn test_aggregate_anomaly_stats_empty() {
        assert_eq!(aggregate_anomaly_stats(&[]), []);
    }
}
