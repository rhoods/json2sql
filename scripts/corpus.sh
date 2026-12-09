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

if ! sha256sum --quiet -c "$root/tests/corpus/SHA256SUMS" >/dev/null 2>&1; then
  xz -dc "$root/tests/corpus/off.jsonl.xz" > off.jsonl

  # CSV → JSONL : nombres lus comme nombres, cellule vide → clé absente, une ligne sur 100 (tous les pays y sont).
  curl -fsSL "$OWID_URL" | python3 -I -c '
import csv, json, sys
for i, row in enumerate(csv.DictReader(sys.stdin)):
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
    print(json.dumps(out, ensure_ascii=False))
' > owid.jsonl

  # Seul le début de l'archive est lu : head ferme le tuyau, curl et gzip s'arrêtent sur SIGPIPE (attendu).
  (curl -fsSL "$GHARCHIVE_URL" 2>/dev/null | gzip -dc 2>/dev/null | head -n 2000 > gharchive.jsonl) || true

  sha256sum --quiet -c "$root/tests/corpus/SHA256SUMS" ||
    { echo "corpus : somme fausse, source changée ou téléchargement raté" >&2; exit 1; }
fi
echo "corpus prêt : $dir"
