//! CLI entry point for json2sql.
//!
//! Parses arguments via [`cli`], converts to [`pipeline::PipelineConfig`], and dispatches
//! to [`pipeline::run_pipeline`]. The `inspect` subcommand and `--suggest` are handled inline here.
//!
//! Fonctions :
//! - fn `main` — parse la CLI, dispatch vers `inspect`, la proposition de groupes ou le pipeline d'import complet.
//! - fn `run_suggest_groups` — écrit le TOML `column_groups` des tables larges et affiche le rapport.
//! - fn `run_inspect` — exécute Pass 1 seule (sans stratégies ni overrides) et affiche un résumé.
//! - fn `write_schema_tree` — écrit chaque table avec son parent et ses colonnes de données.
//! - fn `write_inspect_outputs` — écrit le schéma inféré (stdout ou fichier) et le résumé d'anomalies.
//! - fn `write_sample_file` — écrit les objets JSON échantillonnés en NDJSON.
#![forbid(unsafe_code)]
#![deny(dead_code)]
#![deny(clippy::all)]
#![deny(clippy::pedantic)]
#![deny(clippy::nursery)]

mod anomaly;
mod cli;
mod db;
mod error;
mod io;
mod pass1;
mod pass2;
mod pipeline;
mod schema;

use clap::Parser;
use cli::{Cli, Commands};
use error::Result;
use schema::strategies::StrategyName;

#[tokio::main]
#[allow(clippy::too_many_lines)] // CLI dispatch: each branch handles a distinct subcommand
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Commands::Inspect {
            ref input,
            limit,
            ref table,
            text_threshold,
            ref sample_output,
            ref output,
        }) => {
            let root = table.clone().unwrap_or_else(|| {
                input
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("root")
                    .to_string()
            });
            run_inspect(
                input,
                &root,
                text_threshold,
                limit,
                sample_output.as_deref(),
                output.as_deref(),
            )
            .map_err(|e| anyhow::anyhow!("{e}"))
        }
        None => {
            // Before any file I/O: a script that still passes the option removed by #267 learns its new name.
            if !cli.disable_strategy.is_empty() {
                anyhow::bail!(
                    "--disable-strategy no longer exists (#267): --no-sibling-merge turns the sibling merge off"
                );
            }
            let disabled_strategies: std::collections::HashSet<_> = if cli.no_sibling_merge {
                [StrategyName::Sibling].into()
            } else {
                std::collections::HashSet::new()
            };
            // A floor above the stable threshold would group fewer keys than the split keeps (#238).
            if !(cli.group_floor > 0.0 && cli.group_floor <= cli.stable_threshold) {
                anyhow::bail!(
                    "--group-floor {} must be greater than 0 and at most --stable-threshold {}",
                    cli.group_floor,
                    cli.stable_threshold
                );
            }
            let root_table = cli.root_table_name();
            let (suggest_groups, embedding_model) = (cli.suggest, cli.embedding_model);
            let cfg = pipeline::PipelineConfig {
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
            };
            let result = match suggest_groups {
                Some(ref out) => run_suggest_groups(cfg, out, embedding_model.as_deref()),
                None => pipeline::run_pipeline(cfg).await,
            };
            result.map_err(|e| anyhow::anyhow!("{e}"))
        }
    }
}

fn run_suggest_groups(
    cfg: pipeline::PipelineConfig,
    out: &std::path::Path,
    model: Option<&std::path::Path>,
) -> Result<()> {
    let suggestion = pipeline::suggest_groups(cfg, model)?;
    std::fs::write(out, &suggestion.toml).map_err(error::J2sError::Io)?;
    eprintln!(
        "Column groups of {} table(s) written → {}",
        suggestion.tables.len(),
        out.display()
    );
    println!("{}", suggestion.report);
    Ok(())
}

fn run_inspect(
    path: &std::path::Path,
    root_table: &str,
    text_threshold: u32,
    limit: usize,
    sample_output: Option<&std::path::Path>,
    output: Option<&std::path::Path>,
) -> Result<()> {
    eprintln!(
        "Inspecting '{}' (limit: {} objects)...",
        path.display(),
        limit
    );
    let result = pass1::runner::run_inspect(
        path,
        &pass1::runner::Pass1Config {
            root_table: root_table.to_string(),
            // `run_inspect` reads only the text threshold (#112).
            registry: schema::registry::RegistryConfig {
                text_threshold,
                ..Default::default()
            },
            num_workers: None,
        },
        limit,
    )?;

    eprintln!(
        "\nScanned {} object(s) → {} table(s) detected\n",
        result.rows_scanned,
        result.schemas.len()
    );
    write_inspect_outputs(&result, output, sample_output)
}

/// Each table with its parent and its data columns (name, SQL type).
fn write_schema_tree(
    out: &mut dyn std::io::Write,
    schemas: &[schema::table_schema::TableSchema],
) -> std::io::Result<()> {
    for schema in schemas {
        let data_cols: Vec<_> = schema.data_columns().collect();
        writeln!(out, "┌─ {} ({} columns)", schema.name, data_cols.len())?;
        if let Some(parent) = &schema.parent_table {
            writeln!(out, "│  parent: {parent}")?;
        }
        for col in &data_cols {
            writeln!(out, "│  {:30} {}", col.name, col.pg_type.as_sql())?;
        }
        writeln!(out)?;
    }
    Ok(())
}

fn write_inspect_outputs(
    result: &pass1::runner::InspectResult,
    output: Option<&std::path::Path>,
    sample_output: Option<&std::path::Path>,
) -> Result<()> {
    use std::io::Write;
    let mut schema_out: Box<dyn Write> = match output {
        Some(p) => Box::new(std::io::BufWriter::new(
            std::fs::File::create(p).map_err(error::J2sError::Io)?,
        )),
        None => Box::new(std::io::stdout()),
    };
    write_schema_tree(&mut schema_out, &result.schemas).map_err(error::J2sError::Io)?;
    if let Some(p) = output {
        eprintln!("Schema written → {}", p.display());
    }
    if result.anomaly_count > 0 {
        eprintln!(
            "⚠ {} column(s) with mixed types detected (re-run with --schema-report for details)",
            result.anomaly_count
        );
    } else {
        eprintln!("✓ No type anomalies detected");
    }
    if let Some(out_path) = sample_output {
        write_sample_file(&result.sampled_objects, out_path)?;
    }
    Ok(())
}

fn write_sample_file(objects: &[serde_json::Value], out_path: &std::path::Path) -> Result<()> {
    use std::io::Write;
    let file = std::fs::File::create(out_path).map_err(error::J2sError::Io)?;
    let mut writer = std::io::BufWriter::new(file);
    for obj in objects {
        serde_json::to_writer(&mut writer, obj).map_err(|e| error::J2sError::Json {
            source: e,
            position: 0,
        })?;
        writeln!(writer).map_err(error::J2sError::Io)?;
    }
    eprintln!(
        "Sample written: {} objects → {}",
        objects.len(),
        out_path.display()
    );
    Ok(())
}
