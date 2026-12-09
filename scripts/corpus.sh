#!/usr/bin/env bash
# Prépare le corpus de vrais JSON de tests/corpus.rs (#270) dans un dossier (par défaut target/corpus) :
#   off.jsonl        1 000 produits OpenFoodFacts tirés au hasard (graine 270), extrait commité : tests/corpus/off.jsonl.xz
#   owid.jsonl       OWID COVID, une ligne sur 100 du CSV figé sur le commit dc00e72 du dépôt archivé, en JSONL
#   gharchive.jsonl  les 2 000 premiers événements de l'heure 2025-01-15-15 de GH Archive (données personnelles : jamais commitées)
# Chaque fichier produit est vérifié contre tests/corpus/SHA256SUMS : une source qui a bougé fait échouer le script.
# Puis : J2S_CORPUS_DIR=target/corpus cargo test --test corpus
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
dir=${1:-$root/target/corpus}
mkdir -p "$dir"
cd "$dir"

OWID_URL=https://raw.githubusercontent.com/owid/covid-19-data/dc00e7296b17ab5548092c9e388b6fac6751f095/public/data/owid-covid-data.csv
GHARCHIVE_URL=https://data.gharchive.org/2025-01-15-15.json.gz
# macOS n'a pas sha256sum, mais shasum.
sha=(sha256sum)
command -v sha256sum >/dev/null || sha=(shasum -a 256)

if ! "${sha[@]}" --quiet -c "$root/tests/corpus/SHA256SUMS" >/dev/null 2>&1; then
  xz -dc "$root/tests/corpus/off.jsonl.xz" > off.jsonl

  # CSV → JSONL : nombres lus comme nombres, cellule vide → clé absente, une ligne sur 100 (tous les pays y sont).
  # UTF-8 imposé (python -I ignore PYTHONUTF8) ; une valeur non finie (nan, inf) fait échouer json.dumps.
  curl -fsSL --retry 3 --retry-all-errors "$OWID_URL" | python3 -I -c '
import csv, io, json, sys
src = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", newline="")
dst = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", newline="\n")
for i, row in enumerate(csv.DictReader(src)):
    if i % 100:
        continue
    out = {}
    for k, v in row.items():
        if v == "":
            continue
        try:
            out[k] = int(v)
        except ValueError:
            try:
                out[k] = float(v)
            except ValueError:
                out[k] = v
    dst.write(json.dumps(out, ensure_ascii=False, allow_nan=False) + "\n")
dst.flush()
' > owid.jsonl

  # Seul le début de l'archive est lu : head ferme le tuyau, curl et gzip s'arrêtent sur SIGPIPE (attendu).
  (curl -fsSL --retry 3 --retry-all-errors "$GHARCHIVE_URL" 2>/dev/null | gzip -dc 2>/dev/null |
    head -n 2000 > gharchive.jsonl) || true
  lines=$(wc -l < gharchive.jsonl)
  [ "$lines" -eq 2000 ] || { echo "corpus : GH Archive, $lines lignes reçues sur 2000 (téléchargement raté)" >&2; exit 1; }

  "${sha[@]}" --quiet -c "$root/tests/corpus/SHA256SUMS" ||
    { echo "corpus : somme fausse, source changée ou téléchargement raté" >&2; exit 1; }
fi
echo "corpus prêt : $dir"
