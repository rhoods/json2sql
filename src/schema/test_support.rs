//! Aides partagées par les tests du schéma (#113) : un objet racine, un registre aux colonnes tableau PG, une
//! colonne tableau unique.
#![allow(clippy::disallowed_methods)]

use crate::schema::registry::{RegistryConfig, SchemaRegistry};
use crate::schema::type_tracker::PgType;
use serde_json::Value;

pub fn make_root(value: &Value) -> &serde_json::Map<String, Value> {
    value.as_object().unwrap()
}

// ── issue #48 : tableaux de scalaires + occurrences mixtes scalaire/array ──

pub fn pg_array_reg(wide_column_threshold: usize) -> SchemaRegistry {
    SchemaRegistry::new(RegistryConfig {
        wide_column_threshold,
        ..Default::default()
    })
}

pub fn assert_single_array_col(schema: &crate::schema::table_schema::TableSchema, field: &str) {
    let cols: Vec<_> = schema
        .columns
        .iter()
        .filter(|c| c.original_name == field)
        .collect();
    assert_eq!(
        cols.len(),
        1,
        "'{field}' must yield exactly one column in '{}', got {cols:?}",
        schema.name
    );
    assert!(
        matches!(cols[0].pg_type, PgType::Array(_)),
        "'{field}' must be a PG array, got {:?}",
        cols[0].pg_type
    );
}
