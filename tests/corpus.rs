#![allow(clippy::disallowed_methods)]
//! Corpus de vrais JSON (#270) : ce que la CLI produit, réglages par défaut, sur OpenFoodFacts, OWID et GH Archive.
//!
//! - DDL : `--dry-run` avec 1 puis 4 workers (même DDL attendu), comparé à `tests/corpus/<jeu>.sql`.
//! - Compteurs : import dans PostgreSQL, puis une ligne par table `table lignes anomalies`, comparée à
//!   `tests/corpus/<jeu>.counts`.
//! - Conservation (méthode B) : sur ce même import, chaque valeur du fichier est en base ou couverte par une
//!   anomalie (`common::conservation`) ; les écarts connus sont dans `KNOWN`, avec leur issue.
//!
//! Les fichiers sont préparés par `scripts/corpus.sh` ; le test ne tourne que si `J2S_CORPUS_DIR` les désigne.
//! Variable posée et fichier absent : échec, jamais de `[SKIP]` silencieux. `J2S_CORPUS_BLESS=1` réécrit les
//! attendus : leur diff dans une PR montre ce qui change dans le schéma produit.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;

use common::conservation::{covered_values, db_bag, input_bag, verdict, Known};
use json2sql::db::connection;
use json2sql::pipeline::final_schemas;

const JEUX: [&str; 3] = ["off", "owid", "gharchive"];

const KNOWN: &[Known] = &[Known {
    input: "off",
    lost: 20,
    extra: 0,
    null_keys: 0,
    issue: "#278",
}];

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
    panic!(
        "{name} a changé (J2S_CORPUS_BLESS=1 pour accepter, puis relire le diff) :\n{}",
        first_difference(&expected, actual)
    );
}

/// Où les deux textes divergent : le numéro de la première ligne qui diffère, puis 10 lignes de chaque côté
/// (`-` attendu, `+` obtenu). Ligne à ligne : une colonne déplacée ou un ordre changé se voient aussi.
fn first_difference(expected: &str, actual: &str) -> String {
    let (exp, act): (Vec<&str>, Vec<&str>) = (expected.lines().collect(), actual.lines().collect());
    let i = exp.iter().zip(&act).take_while(|(e, a)| e == a).count();
    let side = |lines: &[&str], sign: char| {
        let shown: Vec<String> = lines
            .iter()
            .skip(i)
            .take(10)
            .map(|l| format!("{sign} {l}"))
            .collect();
        if shown.is_empty() {
            format!("{sign} (fin du fichier)")
        } else {
            shown.join("\n")
        }
    };
    format!(
        "ligne {} :\n{}\n{}",
        i + 1,
        side(&exp, '-'),
        side(&act, '+')
    )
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
            let counts = import_counts(&client, &schema, &url, &input, jeu, anomalies.path()).await;
            check_or_bless(&format!("{jeu}.counts"), &counts);
            // The schema of the import, rebuilt in-process from the same options (Pass 1 only, no second import).
            let schemas = final_schemas(common::cli_config(&[
                "--input",
                input.to_str().unwrap(),
                "--table",
                jeu,
            ]))
            .unwrap();
            let (written, null_keys) = db_bag(&client, &schema, &schemas).await;
            let covered = covered_values(anomalies.path());
            if let Some(failure) =
                verdict(jeu, &input_bag(&input), &written, null_keys, covered, KNOWN)
            {
                panic!("{failure}");
            }
        })
        .await;
    }
}

/// Le compte des anomalies lit vraiment les fichiers du collecteur : sur une fixture qui en produit, il n'est pas
/// nul (le corpus n'en a aucune aujourd'hui, il ne le prouverait pas). Sans base : [SKIP], comme les autres tests.
#[tokio::test]
async fn counts_see_the_anomalies() {
    let input = common::fixture("anomalies.jsonl");
    common::with_schema_url(|client, schema, url| async move {
        let anomalies = tempfile::tempdir().unwrap();
        let counts = import_counts(&client, &schema, &url, &input, "t", anomalies.path()).await;
        let total: usize = counts
            .lines()
            .map(|l| l.rsplit(' ').next().unwrap().parse::<usize>().unwrap())
            .sum();
        assert!(total > 0, "aucune anomalie comptée :\n{counts}");
    })
    .await;
}

/// Importe `input` (table racine `table`) dans `schema` avec la CLI, anomalies sous `anomalies`, puis rend une ligne
/// par table, triée par octets (indépendant de la collation de la base) : `table lignes anomalies`.
async fn import_counts(
    client: &tokio_postgres::Client,
    schema: &str,
    url: &str,
    input: &Path,
    table: &str,
    anomalies: &Path,
) -> String {
    json2sql(&[
        "--input".as_ref(),
        input.as_os_str(),
        "--table".as_ref(),
        table.as_ref(),
        "--db-url".as_ref(),
        url.as_ref(),
        "--schema".as_ref(),
        schema.as_ref(),
        "--anomaly-dir".as_ref(),
        anomalies.as_os_str(),
    ]);
    let tables = client
        .query(
            "SELECT table_name::text FROM information_schema.tables WHERE table_schema = $1 ORDER BY table_name::text COLLATE \"C\"",
            &[&schema],
        )
        .await
        .unwrap();
    let mut counts = String::new();
    for row in tables {
        let name: String = row.get(0);
        let rows = common::row_count(client, schema, &name).await;
        let n = anomaly_count(anomalies, &name);
        counts.push_str(&format!("{name} {rows} {n}\n"));
    }
    counts
}

/// Lignes de `<table>_anomalies.ndjson` sous le dossier d'anomalies (un sous-dossier par import). Le nom du
/// fichier suit `sanitize_table_name` (`src/anomaly/collector.rs`) : tout caractère hors `[A-Za-z0-9_]` devient `_`.
fn anomaly_count(dir: &Path, table: &str) -> usize {
    let safe: String = table
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let name = format!("{safe}_anomalies.ndjson");
    std::fs::read_dir(dir)
        .unwrap()
        .map(|run| run.unwrap().path().join(&name))
        .filter(|f| f.is_file())
        .map(|f| std::fs::read_to_string(f).unwrap().lines().count())
        .sum()
}
