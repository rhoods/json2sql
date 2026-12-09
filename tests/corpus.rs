#![allow(clippy::disallowed_methods)]
//! Corpus de vrais JSON (#270) : ce que la CLI produit, réglages par défaut, sur OpenFoodFacts, OWID et GH Archive.
//!
//! - DDL : `--dry-run` avec 1 puis 4 workers (même DDL attendu), comparé à `tests/corpus/<jeu>.sql`.
//! - Compteurs : import dans PostgreSQL, puis une ligne par table `table lignes anomalies`, comparée à
//!   `tests/corpus/<jeu>.counts`.
//!
//! Les fichiers sont préparés par `scripts/corpus.sh` ; le test ne tourne que si `J2S_CORPUS_DIR` les désigne.
//! Variable posée et fichier absent : échec, jamais de `[SKIP]` silencieux. `J2S_CORPUS_BLESS=1` réécrit les
//! attendus : leur diff dans une PR montre ce qui change dans le schéma produit.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;

use json2sql::db::connection;

const JEUX: [&str; 3] = ["off", "owid", "gharchive"];

/// Le dossier du corpus, ou `None` (avec un `[SKIP]` visible) quand `J2S_CORPUS_DIR` n'est pas posée.
fn corpus_dir() -> Option<PathBuf> {
    let Ok(dir) = std::env::var("J2S_CORPUS_DIR") else {
        eprintln!("[SKIP] corpus : J2S_CORPUS_DIR non posée (scripts/corpus.sh, puis J2S_CORPUS_DIR=target/corpus)");
        return None;
    };
    Some(PathBuf::from(dir))
}

fn input(dir: &Path, jeu: &str) -> PathBuf {
    let path = dir.join(format!("{jeu}.jsonl"));
    assert!(
        path.is_file(),
        "corpus : {} absent, lancer scripts/corpus.sh",
        path.display()
    );
    path
}

/// Lance la CLI ; échoue avec sa sortie d'erreur si elle échoue. Rend la sortie standard.
fn json2sql(args: &[&std::ffi::OsStr]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_json2sql"))
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "json2sql a échoué :\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// Compare `actual` à l'attendu `tests/corpus/<name>`, ou le réécrit sous `J2S_CORPUS_BLESS=1`.
fn check_or_bless(name: &str, actual: &str) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/corpus")
        .join(name);
    if std::env::var("J2S_CORPUS_BLESS").is_ok_and(|v| v == "1") {
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|e| {
        panic!(
            "{} : {e} (J2S_CORPUS_BLESS=1 pour le créer)",
            path.display()
        )
    });
    if expected == actual {
        return;
    }
    let diff: Vec<String> = diff_lines(&expected, actual).into_iter().take(40).collect();
    panic!(
        "{name} a changé (J2S_CORPUS_BLESS=1 pour accepter, puis relire le diff) :\n{}",
        diff.join("\n")
    );
}

/// Les lignes présentes d'un seul côté, préfixées `-` (attendu) ou `+` (obtenu), dans l'ordre de chaque fichier.
fn diff_lines(expected: &str, actual: &str) -> Vec<String> {
    let exp: std::collections::HashSet<&str> = expected.lines().collect();
    let act: std::collections::HashSet<&str> = actual.lines().collect();
    let removed = expected
        .lines()
        .filter(|l| !act.contains(l))
        .map(|l| format!("- {l}"));
    let added = actual
        .lines()
        .filter(|l| !exp.contains(l))
        .map(|l| format!("+ {l}"));
    removed.chain(added).collect()
}

#[test]
fn corpus_ddl() {
    let Some(dir) = corpus_dir() else { return };
    for jeu in JEUX {
        let input = input(&dir, jeu);
        let ddl = |workers: &str| {
            json2sql(&[
                "--input".as_ref(),
                input.as_os_str(),
                "--table".as_ref(),
                jeu.as_ref(),
                "--dry-run".as_ref(),
                "--workers".as_ref(),
                workers.as_ref(),
            ])
        };
        let one = ddl("1");
        assert!(
            one == ddl("4"),
            "{jeu} : le DDL change entre 1 et 4 workers"
        );
        check_or_bless(&format!("{jeu}.sql"), &one);
    }
}

#[tokio::test]
async fn corpus_counts() {
    let Some(dir) = corpus_dir() else { return };
    // Corpus demandé : une base absente ou injoignable est un échec, pas un [SKIP] (piège de la vague 3).
    let url = common::db_url().expect("corpus : TEST_DATABASE_URL requise avec J2S_CORPUS_DIR");
    connection::connect(&url)
        .await
        .expect("corpus : base injoignable");
    for jeu in JEUX {
        let input = input(&dir, jeu);
        common::with_schema_url(|client, schema, url| async move {
            let anomalies = tempfile::tempdir().unwrap();
            json2sql(&[
                "--input".as_ref(),
                input.as_os_str(),
                "--table".as_ref(),
                jeu.as_ref(),
                "--db-url".as_ref(),
                url.as_ref(),
                "--schema".as_ref(),
                schema.as_ref(),
                "--anomaly-dir".as_ref(),
                anomalies.path().as_os_str(),
            ]);
            let tables = client
                .query(
                    "SELECT table_name::text FROM information_schema.tables WHERE table_schema = $1 ORDER BY 1",
                    &[&schema],
                )
                .await
                .unwrap();
            let mut counts = String::new();
            for row in tables {
                let table: String = row.get(0);
                let rows = common::row_count(&client, &schema, &table).await;
                let anomalies = anomaly_count(anomalies.path(), &table);
                counts.push_str(&format!("{table} {rows} {anomalies}\n"));
            }
            check_or_bless(&format!("{jeu}.counts"), &counts);
        })
        .await;
    }
}

/// Lignes de `<table>_anomalies.ndjson` sous le dossier d'anomalies (un sous-dossier par import).
fn anomaly_count(dir: &Path, table: &str) -> usize {
    let name = format!("{table}_anomalies.ndjson");
    std::fs::read_dir(dir)
        .unwrap()
        .map(|run| run.unwrap().path().join(&name))
        .filter(|f| f.is_file())
        .map(|f| std::fs::read_to_string(f).unwrap().lines().count())
        .sum()
}
