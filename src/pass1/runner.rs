//! Pass 1 — schema inference: stream the JSON file once and build a finalized table schema.
//!
//! Entry points:
//! - [`run`] — single-threaded, produces a [`Pass1Result`] with finalized schemas.
//! - [`run_inspect`] — like `run` but also collects per-column value statistics.
//! - [`run_parallel`] — multi-worker variant; merges per-worker registries at the end.
//! - [`run_before_split`], [`run_parallel_before_split`] — the same, wide tables not split yet (#200).
//!
//! Wide-table strategies ([`crate::schema::table_schema::InferredStrategy`]) are selected
//! at the end of the pass — not row-by-row — by `split_wide_tables`, which the CLI runs after
//! the TOML and the column groups.
//! The resulting [`Pass1Result::schemas`] are sorted topologically (parents before children)
//! and are ready to be serialized or handed directly to Pass 2.
//!
//! Fonctions :
//! - fn `emit_root_wrapper_warning` — log si format wrapper détecté, et avertit des clés racine d'une enveloppe non
//!   importées (#83).
//! - fn `send_log` — envoie une ligne de log à l'IHM, s'il y en a une.
//! - struct `Pass1Config` — tous les paramètres contrôlant un run de Pass 1.
//! - struct `Pass1Result` — résultat de Pass 1 (schémas, stats, warnings, format détecté).
//!
//! Séquentiel :
//! - fn `run` — `run_before_split`, puis le split des tables larges.
//! - fn `run_before_split` — orchestre l'ouverture, le scan, la finalisation (sans le split).
//! - fn `split` — split des tables larges d'un `Pass1Result` aux seuils de la config (#200).
//! - fn `observe_rows` — le scan séquentiel : chaque ligne racine observée, par `read_rows` (#110).
//! - struct `Progress` — où va la progression de la lecture : barre CLI et/ou canal IHM.
//! - fn `Progress<'_>::row` — une ligne de plus lue ; l'IHM en est avertie toutes les `PROGRESS_INTERVAL` lignes.
//! - fn `Progress<'_>::finish` — le dernier compte, si la dernière ligne ne l'a pas déjà envoyé.
//! - fn `Progress<'_>::send` — envoie un événement de progression à l'IHM, s'il y en a une.
//! - fn `read_rows` — la seule boucle de lecture de la Pass 1 (#110) : lignes brutes, échantillon, progression ; chaque variante dit quoi faire d'une ligne.
//! - fn `root_object` — l'objet d'une ligne racine brute ; toute autre valeur racine est une erreur.
//! - fn `build_pass1_result` — finalise le registre (sans le split) et construit `Pass1Result`.
//! - fn `samples_of` — échantillons par table des tables larges éligibles, à partir des lignes gardées par le thread de lecture (#91, phase 2).
//!
//! Inspection (`run_inspect`, aperçu sans stratégies) :
//! - struct `InspectResult` — résultat d'un run d'inspection (schéma brut, pas de guard ni stratégies).
//! - fn `run_inspect` — scanne les N premiers objets sans guard ni stratégies wide.
//! - fn `build_inspect_registry` — registre aux seuils désactivés.
//!
//! Parallèle (`run_parallel`, N threads + merge) :
//! - fn `effective_workers` — plafonne au nombre de CPU logiques.
//! - fn `run_parallel` — `run_parallel_before_split`, puis le split des tables larges.
//! - fn `run_parallel_before_split` — orchestre lecteur + workers + merge (sans le split).
//! - fn `spawn_worker_threads` — lance les threads consommant le channel MPMC.
//! - fn `read_and_dispatch` — thread lecteur, envoie les objets bruts dans un canal partagé : chaque worker prend la ligne suivante dès qu'il est libre.
//! - fn `join_and_merge_workers` — joint tous les threads et fusionne leurs `SchemaRegistry`
//!   (agrège les erreurs de tous les workers, n'en perd aucune).

use std::path::Path;

use crossbeam_channel;
use serde_json::Value;
use simd_json;

use super::row_sample::{RowSampler, SampledRow};
use crate::error::Result;
use crate::io::progress::ProgressTracker;
use crate::io::progress_event::{ProgressEvent, ProgressTx};
use crate::io::reader::{file_size, JsonFormat, JsonReader};
use crate::schema::config::SkipCascadeWarning;
use crate::schema::finalizer::OverflowWarning;
use crate::schema::grouping::sample::StoredSample;
use crate::schema::naming::{ColumnCollision, TruncatedName};
use crate::schema::registry::{RegistryConfig, SchemaRegistry};
use crate::schema::stats::ColumnStats;
use crate::schema::table_schema::TableSchema;

const PROGRESS_INTERVAL: u64 = 1_000;

fn emit_root_wrapper_warning(
    format: &JsonFormat,
    left_out: &[String],
    progress_tx: Option<&ProgressTx>,
) {
    if let JsonFormat::RootWrapper(keys) = format {
        let msg = format!(
            "Root wrapper detected — streaming keys: [{}]",
            keys.join(", ")
        );
        eprintln!("{msg}");
        send_log(progress_tx, msg);
    }
    if let JsonFormat::Envelope(key) = format {
        let msg = format!(
            "Warning: envelope detected — streaming the objects of '{key}' as the root rows; root keys not \
             imported: [{}]. A file holding one record (a one-line JSON Lines file included) is read the same way: \
             to import it as one record instead, wrap it in brackets ([ {{...}} ])",
            left_out.join(", ")
        );
        eprintln!("{msg}");
        send_log(progress_tx, msg);
    }
}

/// Send a log line to the UI, when there is one.
fn send_log(progress_tx: Option<&ProgressTx>, msg: String) {
    if let Some(tx) = progress_tx {
        let _ = tx.send(ProgressEvent::Pass1Log(msg));
    }
}

/// All parameters controlling a Pass 1 run.
pub struct Pass1Config {
    pub root_table: String,
    pub registry: RegistryConfig,
    /// Used by `run_parallel` only; ignored by run and `run_inspect`.
    pub num_workers: Option<usize>,
}

/// Result of Pass 1.
pub struct Pass1Result {
    pub schemas: Vec<TableSchema>,
    pub total_rows: u64,
    pub stats: Vec<ColumnStats>,
    /// Table names that were truncated to fit the 63-byte `PostgreSQL` limit.
    pub truncated_names: Vec<TruncatedName>,
    /// Column name collisions resolved by hash suffix (multiple JSON fields → same SQL identifier).
    pub column_collisions: Vec<ColumnCollision>,
    /// Tables auto-converted to JSONB because they exceeded `PostgreSQL`'s 1600-column limit.
    pub overflow_warnings: Vec<OverflowWarning>,
    /// Real children cascaded away by a `Skip` override. Always empty on a fresh Pass 1 run —
    /// only populated when restoring a snapshot whose `strategy_overrides` include a `Skip`.
    pub skip_cascade_warnings: Vec<SkipCascadeWarning>,
    /// JSON format detected during pass1. `None` when restored from an old snapshot that
    /// predates this field — pass2 will re-detect in that case.
    pub detected_format: Option<JsonFormat>,
    /// Tables ticked for column groups in the UI (#91), read from a snapshot. Always empty on a fresh Pass 1 run.
    pub group_columns: Vec<String>,
    /// Presence and values of the eligible wide tables in a bounded sample of the rows (#91, phase 2): the data
    /// signals of the column groups, without reading the file again.
    pub samples: Vec<StoredSample>,
}

/// Run Pass 1: stream through the entire file and build the schema.
/// Returns finalized table schemas sorted topologically, wide tables split.
///
/// `progress_tx` — optional channel for streaming progress to the IHM.
/// Pass `None` for CLI / headless mode (terminal progress bar is used instead).
#[allow(dead_code)] // library API (IHM, tests); the CLI splits after its overrides
pub fn run(
    path: &Path,
    config: &Pass1Config,
    progress_tx: Option<ProgressTx>,
) -> Result<Pass1Result> {
    let mut result = run_before_split(path, config, progress_tx)?;
    split(&mut result, config);
    Ok(result)
}

/// Split the wide tables of `result` at the thresholds of `config` (#200).
pub fn split(result: &mut Pass1Result, config: &Pass1Config) {
    let overflow = crate::schema::registry::split_wide_tables(
        &mut result.schemas,
        &result.stats,
        &config.registry,
    );
    result.overflow_warnings.extend(overflow);
}

/// Like `run`, without the split of the wide tables: the overrides and the column groups see every
/// key first, then `split` runs (#200).
#[allow(clippy::needless_pass_by_value)] // public API: callers pass owned Option<ProgressTx>
pub fn run_before_split(
    path: &Path,
    config: &Pass1Config,
    progress_tx: Option<ProgressTx>,
) -> Result<Pass1Result> {
    let total_bytes = file_size(path)?;
    // Terminal progress bar: used only in CLI mode (when no IHM channel provided).
    let progress = progress_tx
        .is_none()
        .then(|| ProgressTracker::new(total_bytes, "Pass 1"));
    let mut registry = SchemaRegistry::new(config.registry.clone());
    send_log(progress_tx.as_ref(), "Detecting JSON format…".to_string());
    let (mut reader, format) = JsonReader::open(path)?;
    emit_root_wrapper_warning(&format, reader.left_out_keys(), progress_tx.as_ref());
    let mut sampler = RowSampler::new(total_bytes);
    let reading = Progress {
        bar: progress.as_ref(),
        tx: progress_tx.as_ref(),
        total_bytes,
    };
    let total_rows = observe_rows(&mut reader, &mut registry, config, &reading, &mut sampler)?;
    if let Some(ref bar) = progress {
        bar.finish();
    }
    eprintln!("Pass 1 complete: {total_rows} rows, building schema...");
    Ok(build_pass1_result(
        registry,
        total_rows,
        format,
        progress_tx.as_ref(),
        sampler.into_rows(),
    ))
}

/// The sequential scan: every root row of `reader` observed by `registry` (#110: through [`read_rows`]).
///
/// # Errors
/// A read error, or a root value that is not an object.
fn observe_rows(
    reader: &mut JsonReader,
    registry: &mut SchemaRegistry,
    config: &Pass1Config,
    progress: &Progress<'_>,
    sampler: &mut RowSampler,
) -> Result<u64> {
    read_rows(reader, Some(sampler), progress, |_, key, mut bytes| {
        let obj = root_object(&mut bytes)?;
        registry.observe_root(key.as_deref().unwrap_or(&config.root_table), &obj);
        Ok(true)
    })
}

/// Where the progress of the reading goes: the terminal bar (CLI) and/or the channel of the UI.
struct Progress<'a> {
    bar: Option<&'a ProgressTracker>,
    tx: Option<&'a ProgressTx>,
    total_bytes: u64,
}

impl Progress<'_> {
    /// No progress (the inspection).
    const NONE: Progress<'static> = Progress {
        bar: None,
        tx: None,
        total_bytes: 0,
    };

    /// One more row read, `bytes_read` into the file; the UI hears of it every `PROGRESS_INTERVAL` rows.
    fn row(&self, rows: u64, bytes_read: u64) {
        if let Some(bar) = self.bar {
            bar.inc_rows(1);
            bar.set_bytes(bytes_read);
        }
        if rows.is_multiple_of(PROGRESS_INTERVAL) {
            self.send(rows, bytes_read);
        }
    }

    /// The last count, unless the last row already sent it.
    fn finish(&self, rows: u64, bytes_read: u64) {
        if rows > 0 && !rows.is_multiple_of(PROGRESS_INTERVAL) {
            self.send(rows, bytes_read);
        }
    }

    fn send(&self, rows_scanned: u64, bytes_read: u64) {
        if let Some(tx) = self.tx {
            let _ = tx.send(ProgressEvent::Pass1Progress {
                rows_scanned,
                bytes_read,
                total_bytes: self.total_bytes,
            });
        }
    }
}

/// The one read loop of Pass 1 (#110): each raw root row of `reader` with its index and its wrapper key goes to
/// `handle`, which says whether to read on; the rows `sampler` wants are kept as read (the same bytes whatever the
/// number of workers), and the progress follows the rows read. Returns the rows read.
///
/// # Errors
/// A read error, or the first error of `handle`.
fn read_rows(
    reader: &mut JsonReader,
    mut sampler: Option<&mut RowSampler>,
    progress: &Progress<'_>,
    mut handle: impl FnMut(u64, Option<String>, Vec<u8>) -> Result<bool>,
) -> Result<u64> {
    let mut rows = 0u64;
    while let Some(item) = reader.next_raw() {
        let bytes = item?;
        let key = reader.current_key().map(str::to_string);
        let end = reader.bytes_read();
        if let Some(sampler) = sampler.as_deref_mut().filter(|s| s.wants(end)) {
            sampler.keep(end, key.clone(), bytes.clone());
        }
        let more = handle(rows, key, bytes)?;
        rows += 1;
        progress.row(rows, end);
        if !more {
            break;
        }
    }
    progress.finish(rows, reader.bytes_read());
    Ok(rows)
}

/// The object of a raw root row, parsed in place; anything else at the root is an error.
///
/// # Errors
/// Malformed JSON, or a root value that is not an object.
fn root_object(bytes: &mut [u8]) -> Result<serde_json::Map<String, Value>> {
    match simd_json::from_slice::<Value>(bytes).map_err(crate::io::reader::simd_err)? {
        Value::Object(obj) => Ok(obj),
        other => Err(crate::error::J2sError::InvalidInput(format!(
            "Expected JSON object at root level, found: {other}"
        ))),
    }
}

fn build_pass1_result(
    mut registry: SchemaRegistry,
    total_rows: u64,
    format: JsonFormat,
    progress_tx: Option<&ProgressTx>,
    kept_rows: Vec<SampledRow>,
) -> Pass1Result {
    let schemas = registry.finalize_before_split();
    let stats = registry.collect_stats();
    // The automatic column groups read the samples after the split: they sample the split tables (#200).
    let samples = samples_of(&registry.split_view(&schemas, &stats), kept_rows);
    let truncated_names = registry.truncated_names().to_vec();
    let column_collisions = registry.column_collisions().to_vec();
    let tables_count = schemas.len();
    let columns_count = schemas.iter().map(|s| s.columns.len()).sum::<usize>();
    eprintln!("Schema: {tables_count} tables, {columns_count} total columns");
    if let Some(tx) = progress_tx {
        let _ = tx.send(ProgressEvent::Pass1Done {
            total_rows,
            tables_count,
            columns_count,
        });
    }
    Pass1Result {
        schemas,
        total_rows,
        stats,
        truncated_names,
        column_collisions,
        overflow_warnings: Vec::new(),
        skip_cascade_warnings: Vec::new(),
        detected_format: Some(format),
        group_columns: Vec::new(),
        samples,
    }
}

/// The per-table samples of the eligible wide tables, from the rows the reading thread kept; the rows are dropped.
fn samples_of(schemas: &[TableSchema], sampled: Vec<SampledRow>) -> Vec<StoredSample> {
    let count = sampled.len();
    // parsed one at a time: a parsed row weighs several times its bytes
    let rows = sampled.into_iter().filter_map(|row| {
        let mut bytes = row.bytes;
        simd_json::from_slice::<Value>(&mut bytes)
            .ok()
            .map(|value| (row.key, value))
    });
    crate::schema::grouping::suggest::samples_of_rows(schemas, rows, count)
}

/// Result of an inspect run (raw schema, no strategies or guards applied).
pub struct InspectResult {
    pub schemas: Vec<TableSchema>,
    pub rows_scanned: u64,
    pub anomaly_count: usize,
    /// The raw JSON objects that were scanned (up to `limit`), in order.
    pub sampled_objects: Vec<Value>,
}

/// Run a lightweight schema inspection on the first `limit` objects of a JSON file.
///
/// Unlike `run`, this function:
/// - Stops after `limit` root objects (no full-file scan required)
/// - Does NOT apply `apply_column_limit_guard`
/// - Does NOT apply wide-table strategies, sibling merging, or any overrides
/// - Disables sibling detection and wide-table heuristics (thresholds set to `usize::MAX` / 0)
///
/// Useful for quickly understanding the structure of a large file before a full import.
pub fn run_inspect(
    path: &std::path::Path,
    config: &Pass1Config,
    limit: usize,
) -> Result<InspectResult> {
    let mut registry = build_inspect_registry(config);
    let (mut reader, format) = JsonReader::open(path)?;
    emit_root_wrapper_warning(&format, reader.left_out_keys(), None);
    if let JsonFormat::RootWrapper(keys) = &format {
        if keys.len() > 1 {
            eprintln!(
                "  Note: inspect limit applies to '{}' only (multi-key wrapper)",
                keys[0]
            );
        }
    }
    let mut sampled_objects: Vec<Value> = Vec::new();
    let rows_scanned = if limit == 0 {
        0
    } else {
        read_rows(&mut reader, None, &Progress::NONE, |_, key, mut bytes| {
            let obj = root_object(&mut bytes)?;
            registry.observe_root(key.as_deref().unwrap_or(&config.root_table), &obj);
            sampled_objects.push(Value::Object(obj));
            Ok(sampled_objects.len() < limit)
        })?
    };
    let anomaly_count = registry.anomaly_iter().count();
    let schemas = registry.finalize();
    Ok(InspectResult {
        schemas,
        rows_scanned,
        anomaly_count,
        sampled_objects,
    })
}

fn build_inspect_registry(config: &Pass1Config) -> SchemaRegistry {
    use crate::schema::strategies::StrategyName;
    use std::collections::HashSet;
    SchemaRegistry::new(RegistryConfig {
        text_threshold: config.registry.text_threshold,
        wide_column_threshold: usize::MAX,
        sibling_threshold: usize::MAX,
        sibling_jaccard: 1.0,
        stable_threshold: 0.0,
        group_floor: 0.01,
        disabled_strategies: HashSet::from([StrategyName::Sibling]),
    })
}

/// Clamp `requested` workers to the number of logical CPUs available.
///
/// Returns `(effective, Some(cap))` when clamping occurred, `(requested, None)` otherwise.
/// A `requested` value of 0 is treated as 1 (sequential).
/// Callers are expected to emit a warning when `Some(cap)` is returned.
#[must_use]
pub fn effective_workers(requested: usize) -> (usize, Option<usize>) {
    let requested = requested.max(1);
    let cap = std::thread::available_parallelism().map_or(usize::MAX, std::num::NonZero::get); // if detection fails, don't cap
    if requested > cap {
        (cap, Some(cap))
    } else {
        (requested, None)
    }
}

/// Run Pass 1 with `config.num_workers` parallel schema-inference threads.
///
/// One reader thread streams and parses the file sequentially (preserving I/O order),
/// distributing each parsed object to the worker threads via a bounded channel.
/// Each worker maintains its own `SchemaRegistry`; they are merged and finalized once
/// the reader is done.
///
/// `config.num_workers = None` or `Some(1)` is equivalent to sequential processing with extra
/// overhead; prefer `run()` for single-threaded use.
#[allow(dead_code)] // library API (IHM, tests); the CLI splits after its overrides
pub fn run_parallel(
    path: &Path,
    config: &Pass1Config,
    progress_tx: Option<ProgressTx>,
) -> Result<Pass1Result> {
    let mut result = run_parallel_before_split(path, config, progress_tx)?;
    split(&mut result, config);
    Ok(result)
}

/// Like `run_parallel`, without the split of the wide tables (see `run_before_split`).
#[allow(clippy::needless_pass_by_value)] // public API: callers pass owned Option<ProgressTx>
pub fn run_parallel_before_split(
    path: &Path,
    config: &Pass1Config,
    progress_tx: Option<ProgressTx>,
) -> Result<Pass1Result> {
    let num_workers = config.num_workers.unwrap_or(1).max(1);
    let total_bytes = file_size(path)?;

    let progress = progress_tx
        .is_none()
        .then(|| ProgressTracker::new(total_bytes, "Pass 1 (parallel)"));
    let ptx = progress_tx.as_ref();

    // Bounded MPMC channel — capacity: 4 slots per worker gives the reader a small lead.
    // At typical JSON object sizes (~1–100 KB), peak buffer ≈ num_workers × 4 × object_size.
    let (tx, rx) = crossbeam_channel::bounded::<(u64, Option<String>, Vec<u8>)>(num_workers * 4);
    let worker_handles = spawn_worker_threads(rx, config, num_workers);

    let mut sampler = RowSampler::new(total_bytes);
    let reading = Progress {
        bar: progress.as_ref(),
        tx: ptx,
        total_bytes,
    };
    let (total_rows, reader_err, format) = read_and_dispatch(path, tx, &reading, &mut sampler)?;

    let (merged, worker_err) = join_and_merge_workers(worker_handles, config);

    if let Some(ref bar) = progress {
        bar.finish();
    }

    // Reader errors take priority: an I/O failure is the most actionable signal.
    if let Some(e) = reader_err.or(worker_err) {
        return Err(e);
    }

    eprintln!(
        "Pass 1 complete (parallel, {num_workers} workers): {total_rows} rows, building schema..."
    );
    let result = build_pass1_result(merged, total_rows, format, ptx, sampler.into_rows());
    Ok(result)
}

/// Spawn `num_workers` threads, each consuming JSON object bytes from `rx` and building
/// an independent `SchemaRegistry`. The original `rx` is dropped at the end of this function;
/// each worker holds its own clone.
#[allow(clippy::needless_pass_by_value)] // rx is dropped here to signal workers that reading is done
fn spawn_worker_threads(
    rx: crossbeam_channel::Receiver<(u64, Option<String>, Vec<u8>)>,
    config: &Pass1Config,
    num_workers: usize,
) -> Vec<std::thread::JoinHandle<crate::error::Result<SchemaRegistry>>> {
    let fallback_root = config.root_table.clone();
    let registry_cfg = config.registry.clone();

    let handles = (0..num_workers)
        .map(|_| {
            let rx = rx.clone();
            let fallback_root = fallback_root.clone();
            let registry_cfg = registry_cfg.clone();
            let mut reg = SchemaRegistry::new(registry_cfg);
            std::thread::spawn(move || {
                while let Ok((row, key, mut bytes)) = rx.recv() {
                    let root = key.as_deref().unwrap_or(&fallback_root);
                    // simd_json mutates the slice in-place (zero-copy parsing); bytes is owned here.
                    reg.observe_row(row, root, &root_object(&mut bytes)?);
                }
                Ok(reg)
            })
        })
        .collect();
    // rx is dropped here — workers keep their clones; the reader uses only tx.
    handles
}

/// Stream JSON objects from `path`, sending raw bytes to workers via `tx`.
///
/// Returns `(total_rows, reader_err, format)`. Drops `tx` on return to signal workers that
/// reading is done. Returns `Err` only for I/O errors opening the file; parse errors are
/// returned as the `Option<J2sError>`.
#[allow(clippy::needless_pass_by_value)] // tx is dropped at return to signal workers that reading is done
#[allow(clippy::too_many_lines)] // streaming read+dispatch loop; do not split — extracting would move tx/rx across fn boundaries
fn read_and_dispatch(
    path: &Path,
    tx: crossbeam_channel::Sender<(u64, Option<String>, Vec<u8>)>,
    progress: &Progress<'_>,
    sampler: &mut RowSampler,
) -> Result<(u64, Option<crate::error::J2sError>, JsonFormat)> {
    send_log(progress.tx, "Detecting JSON format…".to_string());
    let (mut reader, format) = JsonReader::open(path)?;
    emit_root_wrapper_warning(&format, reader.left_out_keys(), progress.tx);
    let mut sent = 0u64;
    // the row index lets the merge put the columns back in the order of the file (#90); a failed send means every
    // worker died, and their error comes out of the join
    let read = read_rows(&mut reader, Some(sampler), progress, |row, key, bytes| {
        sent = row + 1;
        Ok(tx.send((row, key, bytes)).is_ok())
    });
    // tx dropped here — signals workers that reading is done.
    Ok(match read {
        Ok(rows) => (rows, None, format),
        Err(e) => (sent, Some(e), format),
    })
}

/// Join all worker threads and merge their `SchemaRegistry` results.
///
/// Joins ALL handles before propagating any error so no thread is left detached.
/// Returns `(merged_registry, aggregated_worker_error)`.
fn join_and_merge_workers(
    handles: Vec<std::thread::JoinHandle<crate::error::Result<SchemaRegistry>>>,
    config: &Pass1Config,
) -> (SchemaRegistry, Option<crate::error::J2sError>) {
    let join_results: Vec<_> = handles
        .into_iter()
        .map(std::thread::JoinHandle::join)
        .collect();

    let mut merged = SchemaRegistry::new(config.registry.clone());
    let mut worker_errors: Vec<String> = Vec::new();
    for result in join_results {
        match result.map_err(|_| {
            crate::error::J2sError::Schema("Pass 1 worker thread panicked unexpectedly".to_string())
        }) {
            Ok(Ok(reg)) => {
                if worker_errors.is_empty() {
                    merged.merge(reg);
                }
            }
            Err(e) | Ok(Err(e)) => {
                let msg = match e {
                    crate::error::J2sError::InvalidInput(m) => m,
                    other => other.to_string(),
                };
                worker_errors.push(msg);
            }
        }
    }
    let worker_err = (!worker_errors.is_empty())
        .then(|| crate::error::J2sError::InvalidInput(worker_errors.join(" | ")));
    (merged, worker_err)
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods, clippy::too_many_lines))]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::path::Path;

    fn fixture(name: &str) -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name)
    }

    fn inspect_config(root: &str) -> Pass1Config {
        Pass1Config {
            root_table: root.to_string(),
            registry: RegistryConfig {
                text_threshold: 256,
                wide_column_threshold: usize::MAX,
                sibling_threshold: usize::MAX,
                sibling_jaccard: 1.0,
                stable_threshold: 0.0,
                group_floor: 0.01,
                disabled_strategies: HashSet::new(),
            },
            num_workers: None,
        }
    }

    #[test]
    fn test_inspect_respects_limit() {
        let path = fixture("users.jsonl"); // 3 rows
        let result = run_inspect(&path, &inspect_config("users"), 2).unwrap();
        assert_eq!(result.rows_scanned, 2, "should stop at limit");
    }

    #[test]
    fn test_inspect_reads_all_when_limit_exceeds_file() {
        let path = fixture("users.jsonl"); // 3 rows
        let result = run_inspect(&path, &inspect_config("users"), 1000).unwrap();
        assert_eq!(
            result.rows_scanned, 3,
            "should read all rows when limit > file size"
        );
    }

    #[test]
    fn test_inspect_shows_scalar_arrays_as_array_columns() {
        // #84: `inspect` builds its own registry, so it must follow the engine default too
        let result = run_inspect(&fixture("users.jsonl"), &inspect_config("users"), 10).unwrap();
        let names: Vec<_> = result.schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(
            !names.contains(&"users_tags"),
            "no junction table expected, got {names:?}"
        );
        let users = result.schemas.iter().find(|s| s.name == "users").unwrap();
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
    fn test_inspect_returns_schemas() {
        let path = fixture("users.jsonl");
        let result = run_inspect(&path, &inspect_config("users"), 10).unwrap();
        assert!(
            !result.schemas.is_empty(),
            "should infer at least one table"
        );
        assert!(
            result.schemas.iter().any(|s| s.name == "users"),
            "root table must be present"
        );
    }

    #[test]
    fn test_inspect_no_column_limit_guard() {
        use crate::schema::table_schema::InferredStrategy;
        let path = fixture("users.jsonl");
        let result = run_inspect(&path, &inspect_config("users"), 10).unwrap();
        assert!(
            result
                .schemas
                .iter()
                .all(|s| !matches!(s.inferred_strategy, InferredStrategy::Jsonb)),
            "column limit guard must not be applied in inspect mode"
        );
    }

    #[test]
    #[allow(clippy::cast_possible_truncation)] // small fixture (3 rows), never near usize::MAX
    fn test_inspect_sampled_objects_count_matches_rows_scanned() {
        let path = fixture("users.jsonl"); // 3 rows
        let result = run_inspect(&path, &inspect_config("users"), 2).unwrap();
        assert_eq!(result.sampled_objects.len(), result.rows_scanned as usize);
        assert_eq!(result.sampled_objects.len(), 2);
    }

    #[test]
    fn test_inspect_sampled_objects_are_json_objects() {
        let path = fixture("users.jsonl");
        let result = run_inspect(&path, &inspect_config("users"), 3).unwrap();
        for obj in &result.sampled_objects {
            assert!(obj.is_object(), "each sampled item must be a JSON object");
        }
    }

    #[test]
    fn test_inspect_sampled_objects_all_when_limit_exceeds_file() {
        let path = fixture("users.jsonl"); // 3 rows
        let result = run_inspect(&path, &inspect_config("users"), 1000).unwrap();
        assert_eq!(result.sampled_objects.len(), 3);
    }

    #[test]
    fn test_inspect_errors_on_non_object_root() {
        use std::io::Write;
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        writeln!(tmp, "42").unwrap(); // scalar, not object
        let result = run_inspect(tmp.path(), &inspect_config("t"), 10);
        assert!(result.is_err(), "scalar at root level must be an error");
    }

    // ── run_parallel tests ──────────────────────────────────────────────────

    fn run_parallel_default(
        path: &std::path::Path,
        workers: usize,
    ) -> crate::error::Result<Pass1Result> {
        run_parallel(
            path,
            &Pass1Config {
                root_table: "users".to_string(),
                registry: RegistryConfig {
                    text_threshold: 256,
                    wide_column_threshold: usize::MAX,
                    sibling_threshold: usize::MAX,
                    sibling_jaccard: 1.0,
                    stable_threshold: 0.0,
                    group_floor: 0.01,
                    disabled_strategies: HashSet::new(),
                },
                num_workers: Some(workers),
            },
            None,
        )
    }

    /// 40 000 rows of a dense table of 24 columns: more rows than the sample keeps.
    fn wide_file() -> tempfile::NamedTempFile {
        use std::io::Write;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        for i in 0..40_000_u32 {
            let row: serde_json::Map<String, Value> = (0..24)
                .map(|c| {
                    (
                        format!("k{c:02}"),
                        serde_json::json!(format!("v{}", (i + c) % 7)),
                    )
                })
                .collect();
            writeln!(f, "{}", Value::Object(row)).unwrap();
        }
        f
    }

    #[test]
    fn pass_1_keeps_the_same_bounded_sample_whatever_the_number_of_workers() {
        // #91 phase 2: the data signals come with the schema, the same for every run of the same file
        let f = wide_file();
        let config = Pass1Config {
            num_workers: Some(4),
            ..run_config_for("users")
        };
        let (one, four) = (
            run(f.path(), &config, None).unwrap(),
            run_parallel(f.path(), &config, None).unwrap(),
        );
        assert_eq!(one.samples.len(), 1);
        let (a, b) = (&one.samples[0], &four.samples[0]);
        assert_eq!((a.table.as_str(), a.columns.len()), ("users", 24));
        assert_eq!(a.columns, b.columns);
        let rows = a.sample.presence.rows();
        assert!(
            (10_000..=20_000).contains(&rows),
            "{rows} rows, at most the budget, spread over the file"
        );
        assert_eq!(rows, b.sample.presence.rows());
        for c in 0..24 {
            assert_eq!(
                a.sample.values.vocabulary(c),
                b.sample.values.vocabulary(c),
                "column {c}"
            );
        }
    }

    /// 2 000 rows of a dense table of 24 columns, as an indented JSON array: a row is longer as read than as compact JSON.
    fn indented_file() -> tempfile::NamedTempFile {
        use std::io::Write;
        let rows: Vec<Value> = (0..2_000_u32)
            .map(|i| {
                Value::Object(
                    (0..24)
                        .map(|c| {
                            (
                                format!("k{c:02}"),
                                serde_json::json!(format!("v{}", (i + c) % 7)),
                            )
                        })
                        .collect(),
                )
            })
            .collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        write!(f, "{}", serde_json::to_string_pretty(&rows).unwrap()).unwrap();
        f
    }

    #[test]
    fn the_sample_keeps_the_rows_as_read_whatever_the_number_of_workers() {
        // #110: one read loop; the sequential run kept the row rewritten as compact JSON, the parallel one the bytes
        // read, so the byte budget was reached at other rows
        let f = indented_file();
        let mut sampler = RowSampler::with_budgets(file_size(f.path()).unwrap(), 2_000, 40_000);
        let (mut reader, _) = JsonReader::open(f.path()).unwrap();
        let rows = read_rows(
            &mut reader,
            Some(&mut sampler),
            &Progress::NONE,
            |_, _, _| Ok(true),
        )
        .unwrap();
        assert_eq!(rows, 2_000);
        let kept = sampler.into_rows();
        assert!(
            kept.iter().all(|r| r.bytes.contains(&b'\n')),
            "the rows as read, indented"
        );
        assert!(kept.len() < 2_000, "the byte budget halved the sample");

        let config = Pass1Config {
            num_workers: Some(4),
            ..run_config_for("users")
        };
        let (one, four) = (
            run(f.path(), &config, None).unwrap(),
            run_parallel(f.path(), &config, None).unwrap(),
        );
        let (a, b) = (&one.samples[0], &four.samples[0]);
        assert_eq!(a.sample.presence.rows(), b.sample.presence.rows());
        for c in 0..24 {
            assert_eq!(
                a.sample.values.vocabulary(c),
                b.sample.values.vocabulary(c),
                "column {c}"
            );
        }
    }

    #[test]
    fn the_inspection_stops_at_its_limit_and_a_zero_limit_reads_nothing() {
        let f = indented_file();
        let config = run_config_for("users");
        assert_eq!(run_inspect(f.path(), &config, 3).unwrap().rows_scanned, 3);
        let none = run_inspect(f.path(), &config, 0).unwrap();
        assert_eq!((none.rows_scanned, none.sampled_objects.len()), (0, 0));
    }

    /// #90: the columns come in the order of the file whatever the number of workers, so two runs give the same DDL.
    #[test]
    fn parallel_pass_1_keeps_the_column_order_of_the_file() {
        use std::io::Write as _;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        // every row brings new keys, at the root, in a child object and in an array of objects
        for i in 0..3_000 {
            let k = i % 400;
            writeln!(
                f,
                r#"{{"id":{i},"k{k}":1,"tags":["t"],"t{k}":["x"],"o":{{"o{k}":true}},"a":[{{"a{k}":"v"}}]}}"#
            )
            .unwrap();
        }
        let config = Pass1Config {
            num_workers: Some(8),
            ..run_config_for("rows")
        };
        let order = |r: &Pass1Result| -> Vec<(String, Vec<String>)> {
            r.schemas
                .iter()
                .map(|s| {
                    (
                        s.name.clone(),
                        s.columns.iter().map(|c| c.name.clone()).collect(),
                    )
                })
                .collect()
        };
        let sequential = order(&run(f.path(), &config, None).unwrap());
        assert!(sequential.iter().any(|(_, cols)| cols.len() > 400));
        for _ in 0..5 {
            assert_eq!(
                order(&run_parallel(f.path(), &config, None).unwrap()),
                sequential
            );
        }
    }

    fn run_config_for(root: &str) -> Pass1Config {
        Pass1Config {
            root_table: root.to_string(),
            registry: RegistryConfig {
                wide_column_threshold: usize::MAX,
                ..RegistryConfig::default()
            },
            num_workers: None,
        }
    }

    #[test]
    fn test_parallel_single_worker_correct_row_count() {
        let path = fixture("users.jsonl");
        let result = run_parallel_default(&path, 1).unwrap();
        assert_eq!(result.total_rows, 3);
    }

    #[test]
    fn test_parallel_multi_worker_correct_row_count() {
        let path = fixture("users.jsonl");
        let result = run_parallel_default(&path, 4).unwrap();
        assert_eq!(result.total_rows, 3);
    }

    #[test]
    fn test_parallel_produces_root_table() {
        let path = fixture("users.jsonl");
        let result = run_parallel_default(&path, 2).unwrap();
        assert!(!result.schemas.is_empty());
        assert!(
            result.schemas.iter().any(|s| s.name == "users"),
            "root table must be present"
        );
    }

    #[test]
    fn test_parallel_worker_count_zero_treated_as_one() {
        let path = fixture("users.jsonl");
        let result = run_parallel_default(&path, 0).unwrap();
        assert_eq!(result.total_rows, 3);
    }

    #[test]
    fn test_parallel_error_with_many_workers_returns_err_cleanly() {
        // All worker handles must be joined before propagating — no detached threads.
        // Uses many workers to stress the join-before-propagate path.
        use std::io::Write;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(b"[{\"a\": 1}, 42, {\"b\": 2}]").unwrap();
        f.flush().unwrap();
        let result = run_parallel(
            f.path(),
            &Pass1Config {
                root_table: "root".to_string(),
                registry: RegistryConfig {
                    text_threshold: 256,
                    wide_column_threshold: usize::MAX,
                    sibling_threshold: usize::MAX,
                    sibling_jaccard: 1.0,
                    stable_threshold: 0.0,
                    group_floor: 0.01,
                    disabled_strategies: HashSet::new(),
                },
                num_workers: Some(8),
            },
            None,
        );
        assert!(
            result.is_err(),
            "must return Err for non-object root element"
        );
    }

    #[test]
    fn test_parallel_multiple_worker_errors_aggregated_in_message() {
        // When multiple workers encounter errors, all error messages must appear
        // in the final Err — not just the first worker's error.
        use std::io::Write;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        // 8 non-object root elements — with 4 workers each will see at least one error.
        f.write_all(b"[42, 43, 44, 45, 46, 47, 48, 49]").unwrap();
        f.flush().unwrap();
        let result = run_parallel(
            f.path(),
            &Pass1Config {
                root_table: "root".to_string(),
                registry: RegistryConfig {
                    text_threshold: 256,
                    wide_column_threshold: usize::MAX,
                    sibling_threshold: usize::MAX,
                    sibling_jaccard: 1.0,
                    stable_threshold: 0.0,
                    group_floor: 0.01,
                    disabled_strategies: HashSet::new(),
                },
                num_workers: Some(4),
            },
            None,
        );
        match result {
            Err(crate::error::J2sError::InvalidInput(msg)) => {
                // With 4 workers and 8 bad elements, each worker sees ≥1 error.
                // Aggregation must produce a message with ≥2 "root level" occurrences.
                let count = msg.matches("root level").count();
                assert!(
                    count >= 2,
                    "expected ≥2 errors aggregated in message, got {count}: {msg}"
                );
            }
            Err(e) => panic!("expected InvalidInput, got: {e}"),
            Ok(_) => panic!("expected Err"),
        }
    }

    #[test]
    fn test_parallel_non_object_root_returns_invalid_input_error() {
        use std::io::Write;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(b"[{\"a\": 1}, 42]").unwrap();
        f.flush().unwrap();
        let result = run_parallel(
            f.path(),
            &Pass1Config {
                root_table: "root".to_string(),
                registry: RegistryConfig {
                    text_threshold: 256,
                    wide_column_threshold: usize::MAX,
                    sibling_threshold: usize::MAX,
                    sibling_jaccard: 1.0,
                    stable_threshold: 0.0,
                    group_floor: 0.01,
                    disabled_strategies: HashSet::new(),
                },
                num_workers: Some(1),
            },
            None,
        );
        match result {
            Err(crate::error::J2sError::InvalidInput(msg)) => assert!(
                msg.contains("root level"),
                "error must mention root level: {msg}"
            ),
            Err(e) => panic!("expected InvalidInput, got: {e}"),
            Ok(_) => panic!("expected Err for non-object root element"),
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)] // single test case, long due to verbose config struct construction
    fn test_parallel_worker_error_no_double_invalid_input_prefix() {
        use std::io::Write;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(b"[42]").unwrap();
        f.flush().unwrap();
        let result = run_parallel(
            f.path(),
            &Pass1Config {
                root_table: "root".to_string(),
                registry: RegistryConfig {
                    text_threshold: 256,
                    wide_column_threshold: usize::MAX,
                    sibling_threshold: usize::MAX,
                    sibling_jaccard: 1.0,
                    stable_threshold: 0.0,
                    group_floor: 0.01,
                    disabled_strategies: HashSet::new(),
                },
                num_workers: Some(1),
            },
            None,
        );
        match result {
            Err(crate::error::J2sError::InvalidInput(msg)) => {
                assert!(
                    !msg.contains("Invalid input:"),
                    "aggregated error must not contain double 'Invalid input:' prefix, got: {msg}"
                );
            }
            Err(e) => panic!("expected InvalidInput, got: {e}"),
            Ok(_) => panic!("expected Err"),
        }
    }

    use super::effective_workers;

    #[test]
    fn test_effective_workers_zero_becomes_one() {
        let (n, warn) = effective_workers(0);
        assert_eq!(n, 1);
        assert!(warn.is_none());
    }

    #[test]
    fn test_effective_workers_one_no_warning() {
        let (n, warn) = effective_workers(1);
        assert_eq!(n, 1);
        assert!(warn.is_none());
    }

    #[test]
    fn test_effective_workers_over_cap_is_clamped() {
        let cap = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        let (n, warn) = effective_workers(cap + 1000);
        assert_eq!(n, cap, "must be clamped to cap");
        assert_eq!(warn, Some(cap), "must report the cap when clamping");
    }

    // ── wrapper format pipeline tests ───────────────────────────────────────

    fn wrapper_config(root: &str) -> Pass1Config {
        Pass1Config {
            root_table: root.to_string(),
            registry: RegistryConfig {
                text_threshold: 256,
                wide_column_threshold: usize::MAX,
                sibling_threshold: usize::MAX,
                sibling_jaccard: 1.0,
                stable_threshold: 0.0,
                group_floor: 0.01,
                disabled_strategies: HashSet::new(),
            },
            num_workers: None,
        }
    }

    #[test]
    fn test_run_on_wrapper_mono_key_correct_row_count() {
        let path = fixture("wrapper_mono.json");
        let result = run(&path, &wrapper_config("foods"), None).unwrap();
        assert_eq!(result.total_rows, 2);
    }

    #[test]
    fn test_run_on_wrapper_multi_key_correct_row_count() {
        let path = fixture("wrapper_multi.json");
        let result = run(&path, &wrapper_config("foods"), None).unwrap();
        assert_eq!(result.total_rows, 4); // 2 Foods + 2 Nutrients
    }

    #[test]
    fn test_run_on_wrapper_table_named_after_key_not_config() {
        let path = fixture("wrapper_mono.json");
        let result = run(&path, &wrapper_config("wrong_name"), None).unwrap();
        let names: Vec<&str> = result.schemas.iter().map(|s| s.name.as_str()).collect();
        // SchemaRegistry normalises names; "Foods" → "foods"
        assert!(
            names.contains(&"foods"),
            "table should be 'foods' (normalised wrapper key 'Foods'), got: {names:?}"
        );
        assert!(
            !names.contains(&"wrong_name"),
            "table must NOT be named after config.root_table"
        );
    }

    #[test]
    fn test_run_on_wrapper_multi_key_produces_separate_tables() {
        let path = fixture("wrapper_multi.json");
        let result = run(&path, &wrapper_config("wrong_name"), None).unwrap();
        let names: Vec<&str> = result.schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(
            names.contains(&"foods"),
            "should have 'foods' table, got: {names:?}"
        );
        assert!(
            names.contains(&"nutrients"),
            "should have 'nutrients' table, got: {names:?}"
        );
    }

    #[test]
    fn test_run_inspect_on_wrapper_table_named_after_key() {
        let path = fixture("wrapper_mono.json");
        let result = run_inspect(&path, &inspect_config("wrong_name"), 100).unwrap();
        let names: Vec<&str> = result.schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(
            names.contains(&"foods"),
            "inspect table should be 'foods' (normalised 'Foods'), got: {names:?}"
        );
    }

    #[test]
    fn test_run_parallel_on_wrapper_table_named_after_key() {
        let path = fixture("wrapper_mono.json");
        let result = run_parallel(
            &path,
            &Pass1Config {
                root_table: "wrong_name".to_string(),
                registry: RegistryConfig {
                    text_threshold: 256,
                    wide_column_threshold: usize::MAX,
                    sibling_threshold: usize::MAX,
                    sibling_jaccard: 1.0,
                    stable_threshold: 0.0,
                    group_floor: 0.01,
                    disabled_strategies: HashSet::new(),
                },
                num_workers: Some(1),
            },
            None,
        )
        .unwrap();
        let names: Vec<&str> = result.schemas.iter().map(|s| s.name.as_str()).collect();
        assert!(
            names.contains(&"foods"),
            "parallel: table should be 'foods' (normalised 'Foods'), got: {names:?}"
        );
    }

    #[test]
    fn test_run_inspect_on_wrapper_succeeds() {
        let path = fixture("wrapper_mono.json");
        let result = run_inspect(&path, &inspect_config("foods"), 100).unwrap();
        assert_eq!(result.rows_scanned, 2);
        assert!(!result.schemas.is_empty());
    }

    #[test]
    fn test_run_on_wrapper_sends_pass1log_to_ihm_channel() {
        use crate::io::progress_event::ProgressEvent;
        use tokio::sync::mpsc;
        let path = fixture("wrapper_mono.json");
        let (tx, mut rx) = mpsc::unbounded_channel();
        run(&path, &wrapper_config("foods"), Some(tx)).unwrap();
        let events: Vec<ProgressEvent> = {
            let mut v = Vec::new();
            while let Ok(e) = rx.try_recv() {
                v.push(e);
            }
            v
        };
        let log_msgs: Vec<&str> = events
            .iter()
            .filter_map(|e| {
                if let ProgressEvent::Pass1Log(msg) = e {
                    Some(msg.as_str())
                } else {
                    None
                }
            })
            .collect();
        assert!(
            log_msgs
                .iter()
                .any(|m| m.contains("Root wrapper") && m.contains("Foods")),
            "expected Pass1Log with wrapper warning, got: {log_msgs:?}"
        );
    }

    #[test]
    fn test_run_parallel_on_wrapper_correct_row_count() {
        let path = fixture("wrapper_mono.json");
        let result = run_parallel(
            &path,
            &Pass1Config {
                root_table: "foods".to_string(),
                registry: RegistryConfig {
                    text_threshold: 256,
                    wide_column_threshold: usize::MAX,
                    sibling_threshold: usize::MAX,
                    sibling_jaccard: 1.0,
                    stable_threshold: 0.0,
                    group_floor: 0.01,
                    disabled_strategies: HashSet::new(),
                },
                num_workers: Some(2),
            },
            None,
        )
        .unwrap();
        assert_eq!(result.total_rows, 2);
    }

    #[test]
    fn test_effective_workers_exactly_at_cap_no_warning() {
        let cap = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        let (n, warn) = effective_workers(cap);
        assert_eq!(n, cap);
        assert!(warn.is_none(), "exactly at cap must not warn");
    }

    // --- detected_format in Pass1Result ---

    #[test]
    fn test_run_sets_detected_format_array() {
        let path = fixture("users.json");
        let result = run(&path, &wrapper_config("users"), None).unwrap();
        assert_eq!(
            result.detected_format,
            Some(crate::io::reader::JsonFormat::Array)
        );
    }

    #[test]
    fn test_run_sets_detected_format_lines() {
        let path = fixture("users.jsonl");
        let result = run(&path, &wrapper_config("users"), None).unwrap();
        assert_eq!(
            result.detected_format,
            Some(crate::io::reader::JsonFormat::Lines)
        );
    }

    #[test]
    fn test_run_sets_detected_format_root_wrapper() {
        let path = fixture("wrapper_mono.json");
        let result = run(&path, &wrapper_config("foods"), None).unwrap();
        assert_eq!(
            result.detected_format,
            Some(crate::io::reader::JsonFormat::RootWrapper(vec![
                "Foods".to_string()
            ]))
        );
    }

    #[test]
    fn test_run_parallel_sets_detected_format() {
        let path = fixture("users.json");
        let result = run_parallel(
            &path,
            &Pass1Config {
                num_workers: Some(2),
                ..wrapper_config("users")
            },
            None,
        )
        .unwrap();
        assert_eq!(
            result.detected_format,
            Some(crate::io::reader::JsonFormat::Array)
        );
    }
}
