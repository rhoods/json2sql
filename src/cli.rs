//! Command-line argument definitions for the json2sql CLI.
//!
//! Built with Clap. The root struct is [`Cli`]; the optional [`Commands`] enum selects
//! the `inspect` subcommand (schema preview without data loading). When no subcommand is
//! given, the default import pipeline runs.
//!
//! Fonctions :
//! - enum `Commands` — sous-commandes optionnelles (variante `Inspect` : aperçu de schéma sans chargement).
//! - struct `Cli` — struct racine `clap`, tous les flags et options de la commande.
//! - fn `Cli::root_table_name` — dérive le nom de la table racine depuis `--table` ou le nom du fichier d'entrée.
use clap::{Parser, Subcommand};

use crate::schema::registry::RegistryConfig;
use std::path::PathBuf;

/// Subcommands (optional — omit for the default import mode).
#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Inspect a JSON file: infer raw schema on the first N objects without applying
    /// merge strategies, wide-table heuristics, or any overrides.
    /// Useful for diagnosing the structure of large files before a full import.
    Inspect {
        /// Input JSON file to inspect (JSON array or JSON-Lines format)
        #[arg(value_name = "FILE")]
        input: std::path::PathBuf,

        /// Maximum number of root objects to scan (default: 500)
        #[arg(long, default_value_t = 500, value_name = "N")]
        limit: usize,

        /// Root table name (defaults to filename without extension)
        #[arg(long, value_name = "NAME")]
        table: Option<String>,

        /// Minimum string length to use TEXT instead of VARCHAR (default: 256)
        #[arg(long, default_value_t = RegistryConfig::DEFAULT_TEXT_THRESHOLD, value_name = "N")]
        text_threshold: u32,

        /// Write the scanned objects as NDJSON to this file
        #[arg(long, value_name = "FILE")]
        sample_output: Option<std::path::PathBuf>,

        /// Write the inferred schema to this file instead of stdout
        #[arg(long, value_name = "FILE")]
        output: Option<std::path::PathBuf>,
    },
}

#[derive(Parser, Debug)]
#[command(
    name = "json2sql",
    about = "Convert large nested JSON files to PostgreSQL databases",
    version
)]
#[allow(clippy::struct_excessive_bools)] // CLI flags are individual booleans by convention
pub struct Cli {
    /// Subcommand (omit for default import mode)
    #[command(subcommand)]
    pub command: Option<Commands>,

    /// Input JSON file (JSON array or JSON-Lines format); reads from stdin if omitted
    #[arg(short, long, value_name = "FILE")]
    pub input: Option<PathBuf>,

    /// `PostgreSQL` connection string (e.g. <postgres://user:pass@localhost/dbname>)
    #[arg(short, long, value_name = "DSN", env = "DATABASE_URL")]
    pub db_url: Option<String>,

    /// Target `PostgreSQL` schema (default: public)
    #[arg(long, default_value = "public")]
    pub schema: String,

    /// Root table name (defaults to input filename without extension)
    #[arg(long, value_name = "NAME")]
    pub table: Option<String>,

    /// Drop existing tables before import
    #[arg(long, default_value_t = false)]
    pub drop_existing: bool,

    /// Directory for per-table NDJSON anomaly files streamed during Pass 2
    /// (one subfolder per import, one file per table with anomalies: <dir>/<YYYY-MM-DD_HHMMSS>/<table>_anomalies.ndjson)
    #[arg(long, value_name = "DIR")]
    pub anomaly_dir: Option<PathBuf>,

    /// Output file for anomaly report (stdout if omitted)
    #[arg(long, value_name = "FILE")]
    pub anomaly_output: Option<PathBuf>,

    /// Anomaly report format
    #[arg(long, default_value = "json")]
    pub anomaly_format: AnomalyFormat,

    /// Abort if anomaly rate exceeds this threshold (0.0–1.0, disabled by default)
    #[arg(long, value_name = "RATE")]
    pub max_anomaly_rate: Option<f64>,

    /// Minimum string length to use TEXT instead of VARCHAR (default: 256)
    #[arg(long, default_value_t = RegistryConfig::DEFAULT_TEXT_THRESHOLD)]
    pub text_threshold: u32,

    /// Flush a table's buffer to `PostgreSQL` every N rows during Pass 2, keeping
    /// temp-file disk usage bounded. Use 0 to disable (buffer everything first).
    /// (default: 100000)
    #[arg(long, default_value_t = 100_000)]
    pub batch_size: usize,

    /// Wrap all COPY operations in a single transaction; rollback on error
    #[arg(long, default_value_t = false)]
    pub transaction: bool,

    /// Print inferred DDL to stdout without connecting to any database
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,

    /// Warn when nesting depth exceeds N levels (disabled by default)
    #[arg(long, value_name = "N")]
    pub depth_limit: Option<usize>,

    /// Print Pass 1 schema statistics (type distribution per column) to stderr
    #[arg(long, default_value_t = false)]
    pub schema_report: bool,

    /// Write Pass 1 schema statistics to FILE instead of stderr (implies --schema-report)
    #[arg(long, value_name = "FILE")]
    pub schema_report_output: Option<PathBuf>,

    /// TOML file with manual type overrides applied after schema inference
    #[arg(long, value_name = "FILE")]
    pub schema_config: Option<PathBuf>,

    /// Save the Pass 1 schema snapshot to FILE (JSON) for later reuse with --schema-input
    #[arg(long, value_name = "FILE")]
    pub schema_output: Option<PathBuf>,

    /// Load a previously saved Pass 1 schema snapshot from FILE and skip Pass 1 entirely
    #[arg(long, value_name = "FILE")]
    pub schema_input: Option<PathBuf>,

    /// Number of parallel `PostgreSQL` connections for COPY (default: 1, sequential)
    #[arg(long, default_value_t = 1, value_name = "N")]
    pub parallel: usize,

    /// Tables with more scalar columns than this threshold, and sparse, are split: frequent keys stay columns,
    /// the others go to a key/value companion table (all of them when the values are of one type). Override per
    /// table via --schema-config (`strategy = "columns"|"unpivot"|"jsonb"`). Set to 0 to disable automatic
    /// wide-table detection.
    #[arg(long, default_value_t = RegistryConfig::DEFAULT_WIDE_COLUMN_THRESHOLD, value_name = "N")]
    pub wide_column_threshold: usize,

    /// Minimum number of sibling child tables required to trigger automatic `SiblingMerge` merging.
    /// Sibling tables share the same parent and have similar column schemas (see --sibling-jaccard).
    /// Set to 0 to disable automatic sibling detection.
    #[arg(long, default_value_t = RegistryConfig::DEFAULT_SIBLING_THRESHOLD, value_name = "N")]
    pub sibling_threshold: usize,

    /// Minimum Jaccard similarity (0.0–1.0) between sibling table column sets required for merging.
    /// Lower values allow merging tables with more schema divergence.
    #[arg(long, default_value_t = RegistryConfig::DEFAULT_SIBLING_JACCARD, value_name = "F")]
    pub sibling_jaccard: f64,

    /// Fraction of rows a key must appear in to count as stable: it stays a column when the split cuts a
    /// wide table, root or child. Every other key goes to the key/value companion table (`_wide` or
    /// `_unpivot`): none is dropped.
    #[arg(long, default_value_t = RegistryConfig::DEFAULT_STABLE_THRESHOLD, value_name = "F")]
    pub stable_threshold: f64,

    /// Fraction of rows a key must appear in for the automatic column groups to take it (#238): above it, the keys of
    /// a wide table can join a thematic group table; below it, they go to the key/value companion. Greater than 0 and
    /// at most --stable-threshold.
    #[arg(long, default_value_t = RegistryConfig::DEFAULT_GROUP_FLOOR, value_name = "F")]
    pub group_floor: f64,

    /// Number of worker threads for parallel Pass 1 schema inference (default: 1, sequential).
    /// Values > 1 distribute schema inference across N threads; useful for large files on multi-core machines.
    #[arg(long, default_value_t = 1, value_name = "N")]
    pub workers: usize,

    /// Do not merge sibling objects (#267, was `--disable-strategy sibling`): the objects under the keys of one
    /// parent (`images.front`, `images.back`…) keep one table each instead of one table with a `key` column, or one
    /// table per shape when they do not all have the same columns. See --sibling-threshold and --sibling-jaccard.
    #[arg(long, default_value_t = false)]
    pub no_sibling_merge: bool,

    /// Removed (#267), replaced by --no-sibling-merge: kept hidden to say so, instead of an unknown option.
    #[arg(long = "disable-strategy", value_name = "STRATEGY", hide = true)]
    pub disable_strategy: Vec<String>,

    /// Stop pass 2 after inserting N root objects. Pass 1 always runs on the full file.
    /// 0 = create tables with no rows. Default: no limit (full import).
    #[arg(long, value_name = "N")]
    pub limit: Option<u64>,

    /// Skip the constraint phase (PRIMARY KEY + FOREIGN KEY) at the end of Pass 2.
    /// Useful for dev/exploration runs or pipelines that apply constraints in a separate step.
    /// No-op when combined with --dry-run (which exits before Pass 2).
    #[arg(long, default_value_t = false)]
    pub no_constraints: bool,

    /// Raise `max_wal_size` to 16 GB for the duration of Pass 2 (fewer checkpoints during the
    /// bulk load), then restore the previous value. Server-wide setting: needs a superuser role
    /// (or `GRANT ALTER SYSTEM ON PARAMETER max_wal_size`); without it, a warning and no change.
    #[arg(long, default_value_t = false)]
    pub tune_wal: bool,

    /// Instead of importing, propose a split of every wide table (`Columns` or `AutoSplit`, at least 20 data columns)
    /// into 1:1 thematic tables, and the suffix grids its names form (commented): write the TOML to FILE and print
    /// the report. No database is needed. Was `--suggest-groups` before #200.
    #[arg(long, value_name = "FILE", conflicts_with = "dry_run")]
    pub suggest: Option<PathBuf>,

    /// Accepted for scripts written before #238, when the column groups were off by default: they are now on, see
    /// --no-group-columns.
    #[arg(long, default_value_t = false, conflicts_with_all = ["suggest", "no_group_columns"])]
    pub group_columns: bool,

    /// Do not split the wide tables into 1:1 tables of column groups (#238). By default, every wide table (`Columns`,
    /// `AutoSplit` or a merged table, at least 20 data columns) gets the groups its names and the Pass 1 sample confirm,
    /// over its keys above --group-floor, before the split cuts what is left. A `column_groups` key in the
    /// --schema-config section of a table wins (`column_groups = {}` keeps the table whole).
    #[arg(long, default_value_t = false)]
    pub no_group_columns: bool,

    /// Do not apply the suffix grids by themselves (#243): they stay proposed by --suggest, as before. By default, the
    /// grid of a child table (`x`, `x_100g`, `x_unit`…: one `_unpivot` row per base) is applied before the column groups
    /// when the Pass 1 sample confirms it: at least two suffixes filled together, carried by at least three bases, and
    /// at least 30 % of the table's keys; and what it leaves makes no wide table (at most --wide-column-threshold
    /// columns). A table the split would unpivot (values of one type) gets its grid too (#249). A `suffix_columns`,
    /// `prefix_columns`, `strategy` or `column_groups` key in the --schema-config section of a table wins.
    #[arg(long, default_value_t = false)]
    pub no_suffix_unpivots: bool,

    /// Do not turn the numbered lists into tables of rows (#264). By default, a family of at least 8 columns whose
    /// names differ only by a rank following on from 0 or 1 (`strIngredient1..20`) leaves its table for a table of
    /// rows, one per filled rank (`j2s_order` = the rank), when the Pass 1 sample confirms that the filled ranks come
    /// first. Families filled together rank by rank (`strMeasure1..20`) share the table. Numbers that are values
    /// (`POP1950..POP2050`) stay columns. `numbered_unpivot = false`, or a `suffix_columns`, `prefix_columns`, `strategy`
    /// or `column_groups` key, in the --schema-config section of a table keeps its columns.
    #[arg(long, default_value_t = false)]
    pub no_numbered_unpivots: bool,

    /// With --suggest: folder of a static embedding model (`Model2Vec`, `WordPiece` tokenizer, for example
    /// `potion-base-8M`) used to suggest the two nearest groups for each column left in a table. Never downloaded.
    #[arg(long, value_name = "DIR", requires = "suggest")]
    pub embedding_model: Option<PathBuf>,
}

/// Re-exported from [`crate::anomaly::reporter`] so callers can use it via `cli::AnomalyFormat`.
pub use crate::anomaly::reporter::AnomalyFormat;

impl Cli {
    /// Derive root table name from input file or explicit --table flag
    #[must_use]
    pub fn root_table_name(&self) -> String {
        if let Some(ref name) = self.table {
            return name.clone();
        }
        self.input
            .as_ref()
            .and_then(|p| p.file_stem())
            .and_then(|s| s.to_str())
            .unwrap_or("root")
            .to_string()
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;

    #[test]
    fn test_inspect_subcommand_parses() {
        let cli = Cli::try_parse_from(["json2sql", "inspect", "data.json"]).unwrap();
        assert!(matches!(cli.command, Some(Commands::Inspect { .. })));
    }

    #[test]
    fn test_inspect_limit_default() {
        let cli = Cli::try_parse_from(["json2sql", "inspect", "data.json"]).unwrap();
        if let Some(Commands::Inspect { limit, .. }) = cli.command {
            assert_eq!(limit, 500);
        } else {
            panic!("expected Inspect subcommand");
        }
    }

    #[test]
    fn test_inspect_limit_custom() {
        let cli =
            Cli::try_parse_from(["json2sql", "inspect", "data.json", "--limit", "200"]).unwrap();
        if let Some(Commands::Inspect { limit, .. }) = cli.command {
            assert_eq!(limit, 200);
        } else {
            panic!("expected Inspect subcommand");
        }
    }

    #[test]
    fn test_array_as_pg_array_flag_is_gone() {
        // Scalar arrays are always PG array columns (#84): the old flag is an unknown argument, no alias.
        let err = Cli::try_parse_from(["json2sql", "--input", "x.json", "--array-as-pg-array"])
            .unwrap_err();
        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument);
    }

    #[test]
    fn test_no_subcommand_is_import_mode() {
        let cli = Cli::try_parse_from(["json2sql", "--input", "data.json"]).unwrap();
        assert!(cli.command.is_none());
    }

    #[test]
    fn test_no_sibling_merge_parses_and_is_off_by_default() {
        let cli =
            Cli::try_parse_from(["json2sql", "--input", "x.json", "--no-sibling-merge"]).unwrap();
        assert!(cli.no_sibling_merge);
        let cli = Cli::try_parse_from(["json2sql", "--input", "x.json"]).unwrap();
        assert!(!cli.no_sibling_merge);
        assert_eq!(cli.disable_strategy, Vec::<String>::new());
    }

    #[test]
    fn test_disable_strategy_is_still_read_to_point_to_no_sibling_merge() {
        // #267: `main` refuses it with a message naming --no-sibling-merge; clap alone would only say it is unknown.
        let cli = Cli::try_parse_from([
            "json2sql",
            "--input",
            "x.json",
            "--disable-strategy",
            "sibling",
        ])
        .unwrap();
        assert_eq!(cli.disable_strategy, vec!["sibling"]);
    }

    #[test]
    fn test_suggest_groups_is_renamed_suggest() {
        // #200, T10: the option proposes the suffix grids too; the old name fails and clap points to the new one.
        let err = Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--suggest-groups",
            "groups.toml",
        ])
        .unwrap_err()
        .to_string();
        assert!(err.contains("'--suggest'"), "{err}");
    }

    #[test]
    fn test_no_suffix_grids_is_renamed_no_suffix_unpivots() {
        // #267: the suffix grid is an unpivot like the numbered list; the old name fails and clap points to the new one.
        // `--no-suffix-pivots`: its name on master for a day (PR #268).
        for old in ["--no-suffix-grids", "--no-suffix-pivots"] {
            let err = Cli::try_parse_from(["json2sql", "--input", "data.json", old])
                .unwrap_err()
                .to_string();
            assert!(err.contains("'--no-suffix-unpivots'"), "{old}: {err}");
        }
    }

    #[test]
    fn test_no_numbered_pivots_is_renamed_no_numbered_unpivots() {
        // #267: the old name fails and clap points to the new one.
        let err = Cli::try_parse_from(["json2sql", "--input", "data.json", "--no-numbered-pivots"])
            .unwrap_err()
            .to_string();
        assert!(err.contains("'--no-numbered-unpivots'"), "{err}");
    }

    #[test]
    fn test_suggest_groups_default_is_off() {
        let cli = Cli::try_parse_from(["json2sql", "--input", "data.json"]).unwrap();
        assert!(cli.suggest.is_none());
    }

    #[test]
    fn test_suggest_groups_parses_a_file() {
        let cli = Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--suggest",
            "groups.toml",
        ])
        .unwrap();
        assert_eq!(cli.suggest, Some(PathBuf::from("groups.toml")));
    }

    #[test]
    fn test_embedding_model_goes_with_suggest_groups() {
        let with = Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--suggest",
            "groups.toml",
            "--embedding-model",
            "models/potion",
        ])
        .unwrap();
        assert_eq!(with.embedding_model, Some(PathBuf::from("models/potion")));
        assert!(Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--embedding-model",
            "models/potion"
        ])
        .is_err());
    }

    #[test]
    fn test_suggest_groups_excludes_dry_run() {
        assert!(Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--suggest",
            "groups.toml",
            "--dry-run",
        ])
        .is_err());
    }

    #[test]
    fn test_group_columns_are_on_unless_no_group_columns() {
        // #238: on by default; --group-columns is still accepted, --no-group-columns turns them off
        let cli = |args: &[&str]| {
            let mut all = vec!["json2sql", "--input", "data.json"];
            all.extend(args);
            Cli::try_parse_from(all)
        };
        assert!(!cli(&[]).unwrap().no_group_columns);
        assert!(cli(&["--group-columns"]).is_ok());
        assert!(cli(&["--no-group-columns"]).unwrap().no_group_columns);
        assert!(cli(&["--group-columns", "--no-group-columns"]).is_err());
        // #243: the suffix unpivots too, unless --no-suffix-unpivots
        assert!(!cli(&[]).unwrap().no_suffix_unpivots);
        assert!(cli(&["--no-suffix-unpivots"]).unwrap().no_suffix_unpivots);
        // #264: the numbered lists too, unless --no-numbered-unpivots
        assert!(!cli(&[]).unwrap().no_numbered_unpivots);
        assert!(
            cli(&["--no-numbered-unpivots"])
                .unwrap()
                .no_numbered_unpivots
        );
    }

    #[test]
    fn test_group_columns_excludes_suggest_groups() {
        // the proposal would run on tables the strategy already split
        assert!(Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--group-columns",
            "--suggest",
            "groups.toml",
        ])
        .is_err());
    }

    #[test]
    fn test_limit_default_is_none() {
        let cli = Cli::try_parse_from(["json2sql", "--input", "data.json"]).unwrap();
        assert!(cli.limit.is_none());
    }

    #[test]
    fn test_limit_parses_value() {
        let cli =
            Cli::try_parse_from(["json2sql", "--input", "data.json", "--limit", "500"]).unwrap();
        assert_eq!(cli.limit, Some(500));
    }

    #[test]
    fn test_limit_zero_parses() {
        let cli =
            Cli::try_parse_from(["json2sql", "--input", "data.json", "--limit", "0"]).unwrap();
        assert_eq!(cli.limit, Some(0));
    }

    #[test]
    fn test_limit_composable_with_no_sibling_merge() {
        let cli = Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--no-sibling-merge",
            "--limit",
            "100",
        ])
        .unwrap();
        assert!(cli.no_sibling_merge);
        assert_eq!(cli.limit, Some(100));
    }

    #[test]
    fn test_no_constraints_default_false() {
        let cli = Cli::try_parse_from(["json2sql", "--input", "data.json"]).unwrap();
        assert!(
            !cli.no_constraints,
            "--no-constraints must default to false"
        );
    }

    #[test]
    fn test_no_constraints_flag_parses() {
        let cli =
            Cli::try_parse_from(["json2sql", "--input", "data.json", "--no-constraints"]).unwrap();
        assert!(
            cli.no_constraints,
            "--no-constraints flag must set field to true"
        );
    }

    #[test]
    fn test_no_constraints_composable_with_dry_run() {
        // --dry-run exits before pass2, so --no-constraints is a silent no-op — but it must parse
        let cli = Cli::try_parse_from([
            "json2sql",
            "--input",
            "data.json",
            "--dry-run",
            "--no-constraints",
        ])
        .unwrap();
        assert!(cli.dry_run);
        assert!(cli.no_constraints);
    }

    #[test]
    fn test_tune_wal_flag_parses() {
        assert!(
            !Cli::try_parse_from(["json2sql", "--input", "d.json"])
                .unwrap()
                .tune_wal
        );
        let cli = Cli::try_parse_from(["json2sql", "--input", "d.json", "--tune-wal"]).unwrap();
        assert!(cli.tune_wal);
    }
}
