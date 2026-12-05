//! Integration tests for `pipeline::run_pipeline()`.
//!
//! These tests build `PipelineConfig` directly — no CLI parsing — to verify that
//! the public API is usable in integration tests and external callers.
//!
//! Requires `TEST_DATABASE_URL` for DB tests; dry-run tests run without a database.
#![allow(clippy::disallowed_methods)]

mod common;

use std::collections::HashSet;
use std::path::PathBuf;

use json2sql::anomaly::reporter::AnomalyFormat;
use json2sql::pipeline::{run_pipeline, PipelineConfig};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

fn base_config(root: &str, input: &str) -> PipelineConfig {
    PipelineConfig {
        input: Some(fixture(input)),
        root_table: root.to_string(),
        db_url: None,
        pg_schema: "public".to_string(),
        drop_existing: false,
        dry_run: false,
        text_threshold: 256,
        depth_limit: None,
        wide_column_threshold: 100,
        sibling_threshold: 2,
        sibling_jaccard: 0.5,
        stable_threshold: 0.10,
        group_floor: 0.01,
        num_workers: 1,
        disabled_strategies: HashSet::new(),
        parallel: 1,
        anomaly_dir: None,
        limit: None,
        anomaly_format: AnomalyFormat::Json,
        anomaly_output: None,
        max_anomaly_rate: None,
        schema_config: None,
        schema_output: None,
        schema_input: None,
        schema_report: false,
        schema_report_output: None,
        skip_constraints: false,
        tune_wal: false,
        group_columns: false,
        suffix_grids: false,
    }
}

/// `run_pipeline` with `dry_run=true` must succeed without any database connection.
#[tokio::test]
async fn test_pipeline_dry_run_no_db() {
    let config = PipelineConfig {
        dry_run: true,
        ..base_config("users", "users.json")
    };
    let result = run_pipeline(config).await;
    assert!(
        result.is_ok(),
        "dry_run should succeed without a DB: {result:?}"
    );
}

/// Full end-to-end import via `PipelineConfig` (no CLI) — proves the API is usable in tests.
#[tokio::test]
async fn test_pipeline_end_to_end_basic() {
    common::with_schema_url(|client, schema, url| async move {
        let config = PipelineConfig {
            db_url: Some(url),
            pg_schema: schema.clone(),
            ..base_config("users", "users.json")
        };
        let result = run_pipeline(config).await;
        assert!(result.is_ok(), "pipeline should succeed: {result:?}");

        let count = common::row_count(&client, &schema, "users").await;
        assert_eq!(count, 3, "users.json has 3 root objects");
    })
    .await;
}

/// A snapshot reused under another `--table` with `--drop-existing` must fail before any DDL:
/// the tables of the earlier import keep their rows.
#[tokio::test]
async fn test_schema_input_wrong_table_keeps_existing_tables() {
    common::with_schema_url(|client, schema, url| async move {
        let dir = tempfile::tempdir().expect("tempdir");
        let snap = dir.path().join("snap.json");
        let first = PipelineConfig {
            db_url: Some(url.clone()),
            pg_schema: schema.clone(),
            schema_output: Some(snap.clone()),
            ..base_config("users", "users.json")
        };
        run_pipeline(first).await.expect("first import");

        let second = PipelineConfig {
            db_url: Some(url),
            pg_schema: schema.clone(),
            schema_input: Some(snap),
            drop_existing: true,
            ..base_config("users2", "users.json")
        };
        let err = run_pipeline(second)
            .await
            .expect_err("root table users2 is not in the snapshot");
        assert!(
            err.to_string().contains("Root table 'users2' not found"),
            "{err}"
        );
        assert_eq!(
            common::row_count(&client, &schema, "users").await,
            3,
            "users must be untouched"
        );
    })
    .await;
}

/// A GeoJSON `FeatureCollection` streams its `features` into the root table named by `--table`, not `features`, so
/// two GeoJSON files never share a table; the other root keys are left out, a geometry `null` in one row adds no
/// column to the parent, and a polygon reads back as the JSON it was (#83).
#[tokio::test]
async fn test_pipeline_feature_collection_keeps_polygons() {
    common::with_schema_url(|client, schema, url| async move {
        let config = PipelineConfig {
            db_url: Some(url),
            pg_schema: schema.clone(),
            ..base_config("places", "feature_collection.geojson")
        };
        let result = run_pipeline(config).await;
        assert!(result.is_ok(), "pipeline should succeed: {result:?}");
        assert_eq!(common::row_count(&client, &schema, "places").await, 4);

        let parent_columns: Vec<String> = client
            .query(
                "SELECT column_name::text FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = 'places' ORDER BY ordinal_position",
                &[&schema],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        assert_eq!(parent_columns, ["j2s_id", "type"], "no geometry column beside the child table");

        let polygon: String = client
            .query_one(
                &format!(
                    "SELECT to_jsonb(coordinates)::text FROM \"{schema}\".places_geometry WHERE type = 'Polygon'"
                ),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        let polygon: serde_json::Value = serde_json::from_str(&polygon).unwrap();
        assert_eq!(polygon, serde_json::json!([[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]));
    })
    .await;
}
