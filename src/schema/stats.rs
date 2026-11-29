//! Per-column type distribution statistics, computed after every full Pass 1: they feed the split of the wide
//! tables, the snapshot and `--schema-report`.
//!
//! [`ColumnStats`] records null counts and a histogram of observed JSON types for each
//! data column. Mixed-type columns (`is_mixed() == true`) are candidates for anomalies
//! in Pass 2 when values can't be coerced to the inferred `PostgreSQL` type.
//!
//! Fonctions :
//! - type `ObservedKeys` — les clés scalaires d'une table, par clé JSON, telles que les lit le split (#200).
//! - fn `observed_keys_by_table` — les `ObservedKeys` de chaque table des stats (le split, les grilles proposées).
//! - struct `ColumnStats` — distribution de types pour une colonne observée pendant Pass 1.
//! - fn `ColumnStats::is_mixed` — vrai si plusieurs types JSON ont été observés pour la colonne.
//! - fn `ColumnStats::non_null_count` — nombre de valeurs non nulles.
//! - fn `ColumnStats::add` — ajoute les comptes de la même clé d'une autre table fusionnée avec celle-ci (#137).
//! - fn `write_column_line` — écrit une ligne de rapport pour une colonne (avec histogramme si mixte).
//! - fn `write_text_report` — écrit le rapport texte complet (groupé par table).

use indexmap::IndexMap;

use crate::schema::type_tracker::{widen_pg_types, PgType};

/// The scalar keys of one table as the wide-table split reads them, by JSON key: type and counts (#200).
pub type ObservedKeys = IndexMap<String, ColumnStats>;

/// The scalar keys of each table in `stats`, by JSON key. A PG array column (a field also seen as an
/// array, #48) is not a scalar key; objects and arrays have no statistics.
#[must_use]
pub fn observed_keys_by_table<'a>(
    stats: impl IntoIterator<Item = &'a ColumnStats>,
) -> std::collections::HashMap<&'a str, ObservedKeys> {
    let mut by_table: std::collections::HashMap<&str, ObservedKeys> =
        std::collections::HashMap::new();
    for stat in stats
        .into_iter()
        .filter(|s| !matches!(s.pg_type, PgType::Array(_)))
    {
        by_table
            .entry(stat.table_name.as_str())
            .or_default()
            .insert(stat.original_name.clone(), stat.clone());
    }
    by_table
}

/// Type distribution for one column observed during Pass 1.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ColumnStats {
    pub table_name: String,
    pub column_name: String,
    /// The JSON key of the column: two keys can share a column name (`energy-kcal`, `energy_kcal`). Empty in
    /// snapshots saved before #200.
    #[serde(default)]
    pub original_name: String,
    pub pg_type: PgType,
    pub total_count: u64,
    pub null_count: u64,
    /// Histogram of observed JSON types: [(`type_label`, count), ...]
    /// Empty for generated j2s_ columns.
    pub type_histogram: Vec<(String, u64)>,
}

impl ColumnStats {
    /// True if more than one JSON type was observed (potential anomalies).
    #[must_use]
    pub const fn is_mixed(&self) -> bool {
        self.type_histogram.len() > 1
    }

    /// Non-null count.
    #[must_use]
    pub const fn non_null_count(&self) -> u64 {
        self.total_count.saturating_sub(self.null_count)
    }

    /// Adds the counts of the same key in another table whose rows the cascade merged with these (#137): the rows
    /// are distinct, so the sums are what one observation of the merged table would have counted.
    pub fn add(&mut self, other: &Self) {
        self.total_count += other.total_count;
        self.null_count += other.null_count;
        for (label, count) in &other.type_histogram {
            match self.type_histogram.iter_mut().find(|(l, _)| l == label) {
                Some((_, n)) => *n += count,
                None => self.type_histogram.push((label.clone(), *count)),
            }
        }
        self.pg_type = widen_pg_types(self.pg_type.clone(), &other.pg_type);
    }
}

fn write_column_line(col: &ColumnStats, writer: &mut dyn std::io::Write) -> std::io::Result<()> {
    if col.is_mixed() {
        let histogram: Vec<String> = col
            .type_histogram
            .iter()
            .map(|(t, n)| format!("{n} {t}"))
            .collect();
        writeln!(
            writer,
            "  {:<30} {:<22} {} non-null  ** MIXED: {} **",
            col.column_name,
            col.pg_type.as_sql(),
            col.non_null_count(),
            histogram.join(", ")
        )
    } else {
        writeln!(
            writer,
            "  {:<30} {:<22} {} non-null",
            col.column_name,
            col.pg_type.as_sql(),
            col.non_null_count(),
        )
    }
}

/// Write a human-readable schema statistics report to `writer`.
pub fn write_text_report(
    stats: &[ColumnStats],
    total_rows: u64,
    writer: &mut dyn std::io::Write,
) -> std::io::Result<()> {
    writeln!(writer, "=== Pass 1 Schema Statistics ===")?;
    writeln!(writer, "Total root rows: {total_rows}")?;
    let mut current_table = "";
    for col in stats {
        if col.table_name != current_table {
            writeln!(writer, "\nTable: {}", col.table_name)?;
            current_table = &col.table_name;
        }
        write_column_line(col, writer)?;
    }
    writeln!(writer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stat(
        pg_type: PgType,
        total_count: u64,
        null_count: u64,
        histogram: &[(&str, u64)],
    ) -> ColumnStats {
        ColumnStats {
            table_name: "a".to_string(),
            column_name: "x".to_string(),
            original_name: "x".to_string(),
            pg_type,
            total_count,
            null_count,
            type_histogram: histogram
                .iter()
                .map(|(t, n)| ((*t).to_string(), *n))
                .collect(),
        }
    }

    /// The counts of one key in two merged tables add up, its types widen (#137).
    #[test]
    fn the_stats_of_one_key_in_two_merged_tables_add_up() {
        let mut a = stat(PgType::Integer, 10, 2, &[("integer", 8)]);
        a.add(&stat(
            PgType::DoublePrecision,
            5,
            1,
            &[("integer", 1), ("float", 3)],
        ));
        assert_eq!((a.total_count, a.null_count), (15, 3));
        assert_eq!(
            a.type_histogram,
            [("integer".to_string(), 9), ("float".to_string(), 3)]
        );
        assert_eq!(a.pg_type, PgType::DoublePrecision);
    }
}
