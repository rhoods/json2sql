#![cfg(feature = "integration-tests")]

mod integration;

use std::collections::HashSet;

use json2sql::anomaly::reporter::AnomalyFormat;
use json2sql::db::ddl::add_constraints;
use json2sql::pipeline::{run_pipeline, PipelineConfig};
use json2sql::schema::table_schema::TableSchema;

fn base_config(url: String, schema: String) -> PipelineConfig {
    PipelineConfig {
        input: Some(integration::fixture("tc_nested_fk.jsonl")),
        root_table: "orders".to_string(),
        db_url: Some(url),
        pg_schema: schema,
        drop_existing: false,
        dry_run: false,
        text_threshold: 256,
        depth_limit: None,
        wide_column_threshold: 100,
        sibling_threshold: 3,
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

/// Nested FK — 3 orders + 6 items, FK ordering must not violate constraints.
#[tokio::test]
async fn test_nested_fk_e2e() {
    integration::with_pg_container(|client, schema, url| async move {
        let result = run_pipeline(base_config(url, schema.clone())).await;
        assert!(result.is_ok(), "nested_fk pipeline failed: {result:?}");

        let orders = integration::row_count(&client, &schema, "orders").await;
        assert_eq!(orders, 3, "expected 3 orders");

        let items = integration::row_count(&client, &schema, "orders_items").await;
        assert_eq!(items, 5, "expected 5 items (2+1+2)");
    })
    .await;
}

/// #65 — parallel flusher (4 connections) + `--tune-wal`: same rows and FK as the default path,
/// `max_wal_size` is back to its previous value and autovacuum is re-enabled on every table.
#[tokio::test]
async fn test_nested_fk_parallel_tune_wal() {
    // Keep the restore marker out of the developer's real ~/.local/state. The other test in this
    // binary never raises max_wal_size, so it is unaffected by where the marker lives.
    let state = tempfile::TempDir::new().expect("tempdir");
    std::env::set_var("XDG_STATE_HOME", state.path());
    integration::with_pg_container(|client, schema, url| async move {
        let wal_before: String = client.query_one("SHOW max_wal_size", &[]).await.expect("SHOW").get(0);
        let cfg = PipelineConfig { parallel: 4, tune_wal: true, drop_existing: true, ..base_config(url, schema.clone()) };
        let result = run_pipeline(cfg).await;
        assert!(result.is_ok(), "parallel tune_wal pipeline failed: {result:?}");

        assert_eq!(integration::row_count(&client, &schema, "orders").await, 3);
        assert_eq!(integration::row_count(&client, &schema, "orders_items").await, 5);

        // pg_reload_conf() is asynchronous: give the session a moment to see the restored value.
        let mut wal_after = String::new();
        for _ in 0..50 {
            wal_after = client.query_one("SHOW max_wal_size", &[]).await.expect("SHOW").get(0);
            if wal_after == wal_before { break; }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(wal_after, wal_before, "max_wal_size must be restored after the import");

        let autovacuum_off: i64 = client.query_one(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relkind = 'r' AND 'autovacuum_enabled=false' = ANY(c.reloptions)",
            &[&schema],
        ).await.expect("query reloptions").get(0);
        assert_eq!(autovacuum_off, 0, "autovacuum must be re-enabled on every table");

        let fks: i64 = client.query_one(
            "SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace \
             WHERE n.nspname = $1 AND c.contype = 'f'",
            &[&schema],
        ).await.expect("query FKs").get(0);
        assert!(fks > 0, "FK constraints must be applied");

        let not_validated: i64 = client.query_one(
            "SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace \
             WHERE n.nspname = $1 AND c.contype = 'f' AND NOT c.convalidated",
            &[&schema],
        ).await.expect("query convalidated").get(0);
        assert_eq!(not_validated, 0, "every FK added NOT VALID must end up validated (#68)");

        // #68: the import VACUUMs every table itself. Table stats are flushed asynchronously by the
        // closing VACUUM connections: retry briefly.
        let mut never_vacuumed = -1_i64;
        for _ in 0..50 {
            never_vacuumed = client.query_one(
                "SELECT count(*) FROM pg_stat_user_tables WHERE schemaname = $1 AND last_vacuum IS NULL",
                &[&schema],
            ).await.expect("query last_vacuum").get(0);
            if never_vacuumed == 0 { break; }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(never_vacuumed, 0, "every imported table must be vacuumed by the import");

        // #68, #77: with no FK before the load, child tables are loaded with COPY FREEZE, the root
        // only under wal_level = minimal. A plain VACUUM never freezes rows this young, so
        // all-frozen pages prove COPY FREEZE.
        client.batch_execute("CREATE EXTENSION IF NOT EXISTS pg_visibility").await.expect("pg_visibility");
        let frozen_pages = |table: &'static str| {
            let (client, schema) = (&client, &schema);
            async move {
                let row = client.query_one(
                    "SELECT v.all_frozen, pg_relation_size(c.oid) / current_setting('block_size')::bigint \
                     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, \
                     LATERAL pg_visibility_map_summary(c.oid) v WHERE n.nspname = $1 AND c.relname = $2",
                    &[schema, &table],
                ).await.expect("visibility map summary");
                (row.get::<_, i64>(0), row.get::<_, i64>(1))
            }
        };
        let wal_level: String = client.query_one("SHOW wal_level", &[]).await.expect("SHOW").get(0);
        for (table, freeze) in [("orders_items", true), ("orders", wal_level == "minimal")] {
            let (frozen, pages) = frozen_pages(table).await;
            assert!(pages > 0 && (frozen == pages) == freeze,
                "{table}: {frozen}/{pages} pages frozen, COPY FREEZE expected: {freeze} (wal_level = {wal_level})");
        }
    })
    .await;
}

/// #68 — an orphan child row: VALIDATE fails → one FK warning, PKs kept, no NOT VALID FK left behind.
#[tokio::test]
async fn test_orphan_row_fk_warning_drops_constraint() {
    integration::with_pg_container(|client, schema, url| async move {
        client.batch_execute(&format!(
            "CREATE TABLE \"{schema}\".parent (j2s_id uuid);
             CREATE TABLE \"{schema}\".child (j2s_id uuid, j2s_parent_id uuid);
             INSERT INTO \"{schema}\".parent VALUES (gen_random_uuid());
             INSERT INTO \"{schema}\".child VALUES (gen_random_uuid(), gen_random_uuid());"
        )).await.expect("setup tables");

        let parent = TableSchema::new("parent".to_string(), vec!["parent".to_string()], 0);
        let mut child = TableSchema::new("child".to_string(), vec!["parent".to_string(), "child".to_string()], 1);
        child.parent_table = Some("parent".to_string());

        let warnings = add_constraints(&url, &[parent, child], &schema, 4, None).await.expect("PKs must succeed");
        assert_eq!(warnings.len(), 1, "one FK warning: {warnings:?}");
        assert_eq!(warnings[0].table, "child");

        let count = |contype: &'static str| {
            let (client, schema) = (&client, &schema);
            async move {
                client.query_one(
                    "SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace \
                     WHERE n.nspname = $1 AND c.contype = $2::text::\"char\"",
                    &[schema, &contype],
                ).await.expect("query constraints").get::<_, i64>(0)
            }
        };
        assert_eq!(count("p").await, 2, "both PKs applied");
        assert_eq!(count("f").await, 0, "failed FK must be dropped, not left NOT VALID");
    })
    .await;
}

/// #146 — a second import without `--drop-existing` appends its rows, keeps the PKs of the first one
/// instead of failing on a second PRIMARY KEY (42P16), and ends with the child FK validated.
#[tokio::test]
async fn test_second_import_keeps_pks_and_restores_fk() {
    integration::with_pg_container(|client, schema, url| async move {
        for run in 1..=2 {
            let cfg = PipelineConfig { parallel: 4, ..base_config(url.clone(), schema.clone()) };
            let result = run_pipeline(cfg).await;
            assert!(result.is_ok(), "import {run} failed: {result:?}");
        }
        assert_eq!(integration::row_count(&client, &schema, "orders").await, 6);
        assert_eq!(integration::row_count(&client, &schema, "orders_items").await, 10);

        let count = |filter: &'static str| {
            let (client, schema) = (&client, &schema);
            async move {
                client.query_one(
                    &format!("SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace \
                              WHERE n.nspname = $1 AND {filter}"),
                    &[schema],
                ).await.expect("query constraints").get::<_, i64>(0)
            }
        };
        assert_eq!(count("c.contype = 'p'").await, 2, "one PK per table");
        assert_eq!(count("c.contype = 'f' AND c.convalidated").await, 1, "the child FK is back, validated");
    })
    .await;
}

/// #146 — a second load whose buffers flush before the final drain (small threshold, many objects)
/// writes children before their parent: the FK of the first import must not be in place meanwhile
/// (it rejected them: 23503), and must be back afterwards.
#[tokio::test]
async fn test_second_import_flushes_parents_before_children() {
    integration::with_pg_container(|client, schema, url| async move {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("orders.jsonl");
        let lines: String = (0..20_000)
            .map(|i| format!("{{\"id\": {i}, \"items\": [{{\"sku\": \"A{i}\"}}, {{\"sku\": \"B{i}\"}}, {{\"sku\": \"C{i}\"}}]}}\n"))
            .collect();
        std::fs::write(&path, lines).expect("write fixture");
        let first = PipelineConfig { input: Some(path.clone()), ..base_config(url.clone(), schema.clone()) };
        run_pipeline(first).await.expect("first import");

        let p1 = json2sql::pass1::runner::run(
            &path,
            &json2sql::pass1::runner::Pass1Config { root_table: "orders".to_string(), registry: Default::default(), num_workers: None },
            None,
        ).expect("pass 1");
        let cfg = json2sql::pass2::Pass2Config {
            root_table: "orders".to_string(),
            pg_schema: schema.clone(),
            parallel: 4,
            anomaly_dir: None,
            limit: None,
            mem_flush_threshold_bytes: Some(4096),
            ram_high_watermark: None,
            ram_low_watermark: None,
            verbose: false,
            hint_format: None,
            skip_constraints: false,
            tune_wal: false,
        };
        let second = json2sql::pass2::runner::run(&path, &p1.schemas, &client, &url, &cfg, None).await;
        assert!(second.is_ok(), "second import failed: {:?}", second.err());
        assert_eq!(integration::row_count(&client, &schema, "orders_items").await, 120_000);
        let fks: i64 = client.query_one(
            "SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace \
             WHERE n.nspname = $1 AND c.contype = 'f' AND c.convalidated",
            &[&schema],
        ).await.expect("query FKs").get(0);
        assert_eq!(fks, 1, "the child FK is back, validated");
    })
    .await;
}
