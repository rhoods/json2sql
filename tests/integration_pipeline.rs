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
        suffix_unpivots: false,
        numbered_unpivots: false,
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
/// The tables of `schema` whose name starts with `prefix`, sorted.
async fn tables_like(client: &tokio_postgres::Client, schema: &str, prefix: &str) -> Vec<String> {
    client
        .query(
            "SELECT table_name::text FROM information_schema.tables \
             WHERE table_schema = $1 AND starts_with(table_name, $2) ORDER BY 1",
            &[&schema, &prefix],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
}

/// #264: `ing1..10` and `qty1..10`, filled from rank 1 on and blank after, leave the root for one table of rows:
/// one row per filled rank (115 over 30 rows), the rank in `j2s_order`, the ingredient and the quantity of the same
/// rank on the same row. With 4 workers the same.
#[tokio::test]
async fn test_pipeline_numbered_list_becomes_a_table_of_rows() {
    for workers in [1, 4] {
        common::with_schema_url(|client, schema, url| async move {
            let config = PipelineConfig {
                db_url: Some(url),
                pg_schema: schema.clone(),
                num_workers: workers,
                numbered_unpivots: true,
                ..base_config("dishes", "numbered_unpivots.jsonl")
            };
            let result = run_pipeline(config).await;
            assert!(result.is_ok(), "pipeline should succeed: {result:?}");
            assert_eq!(tables_like(&client, &schema, "dishes").await, ["dishes", "dishes_ing"]);
            assert_eq!(common::row_count(&client, &schema, "dishes_ing").await, 115);
            let row: (i64, String, i64) = client
                .query_one(
                    &format!(
                        "SELECT i.j2s_order, i.ing, i.qty::bigint FROM \"{schema}\".dishes d \
                         JOIN \"{schema}\".dishes_ing i ON i.j2s_dishes_id = d.j2s_id \
                         WHERE d.id = 3 AND i.j2s_order = 4"
                    ),
                    &[],
                )
                .await
                .map(|r| (r.get(0), r.get(1), r.get(2)))
                .unwrap();
            assert_eq!(row, (4, "item3_4".to_string(), 43));
            let leftover: i64 = client
                .query_one(
                    "SELECT count(*) FROM information_schema.columns \
                     WHERE table_schema = $1 AND table_name = 'dishes' AND column_name ~ '^(ing|qty)[0-9]'",
                    &[&schema],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(leftover, 0, "no member column left on the root");
        })
        .await;
    }
}

/// #264: a numbered list in a child object leaves the child for a table of rows under it.
#[tokio::test]
async fn test_pipeline_numbered_list_in_a_child_object() {
    common::with_schema_url(|client, schema, url| async move {
        let config = PipelineConfig {
            db_url: Some(url),
            pg_schema: schema.clone(),
            numbered_unpivots: true,
            ..base_config("dishes", "numbered_unpivots_child.jsonl")
        };
        let result = run_pipeline(config).await;
        assert!(result.is_ok(), "pipeline should succeed: {result:?}");
        assert_eq!(
            tables_like(&client, &schema, "dishes").await,
            ["dishes", "dishes_recipe", "dishes_recipe_ing"]
        );
        assert_eq!(
            common::row_count(&client, &schema, "dishes_recipe_ing").await,
            115
        );
    })
    .await;
}

/// #264: under a root the split cuts by frequency, the members go to the table of rows, never to the `_wide`
/// companion, which keeps the rare keys only.
#[tokio::test]
async fn test_pipeline_numbered_list_beside_a_wide_companion() {
    common::with_schema_url(|client, schema, url| async move {
        let config = PipelineConfig {
            db_url: Some(url),
            pg_schema: schema.clone(),
            numbered_unpivots: true,
            wide_column_threshold: 15,
            ..base_config("dishes", "numbered_unpivots.jsonl")
        };
        let result = run_pipeline(config).await;
        assert!(result.is_ok(), "pipeline should succeed: {result:?}");
        let tables = tables_like(&client, &schema, "dishes").await;
        let wide = tables.iter().find(|t| t.ends_with("_wide")).expect("a _wide companion");
        let (rows, members): (i64, i64) = client
            .query_one(
                &format!(
                    "SELECT count(*), count(*) FILTER (WHERE key ~ '^(ing|qty)[0-9]') FROM \"{schema}\".\"{wide}\""
                ),
                &[],
            )
            .await
            .map(|r| (r.get(0), r.get(1)))
            .unwrap();
        assert_eq!((rows, members), (30, 0), "the 30 rare notes only");
        assert_eq!(common::row_count(&client, &schema, "dishes_ing").await, 115);
    })
    .await;
}

/// #264: a table that keeps, once its numbered list is out, enough columns for the automatic groups gets both: the
/// members go to the table of rows only, never to a group, and the groups take the rest.
#[tokio::test]
async fn test_pipeline_numbered_list_beside_column_groups() {
    common::with_schema_url(|client, schema, url| async move {
        let config = PipelineConfig {
            db_url: Some(url),
            pg_schema: schema.clone(),
            numbered_unpivots: true,
            group_columns: true,
            ..base_config("dishes", "numbered_unpivots_grouped.jsonl")
        };
        let result = run_pipeline(config).await;
        assert!(result.is_ok(), "pipeline should succeed: {result:?}");
        let tables = tables_like(&client, &schema, "dishes").await;
        assert_eq!(tables, ["dishes", "dishes_ing", "dishes_kiwi", "dishes_zulu"]);
        let members: i64 = client
            .query_one(
                "SELECT count(*) FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name <> 'dishes_ing' AND column_name ~ '^(ing|qty)[0-9]'",
                &[&schema],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(members, 0, "no member is a column anywhere");
        // row i fills its ranks 1 to 1 + i % 10: 6 × (1 + … + 10)
        assert_eq!(common::row_count(&client, &schema, "dishes_ing").await, 330);
        assert_eq!(common::row_count(&client, &schema, "dishes_kiwi").await, 30);
        assert_eq!(common::row_count(&client, &schema, "dishes_zulu").await, 20);
    })
    .await;
}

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
