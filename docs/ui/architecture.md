# Architecture IHM — json2sql-ui

Framework : **Dioxus** (Rust, rendu webkit2gtk).  
Binaire : `json2sql-ui/src/main.rs` — injecte le CSS via `theme::design_css()`, monte le composant racine `App`.

Cette page décrit les fichiers et les écrans. Pour modifier l'IHM (où intervenir, pièges, points d'extension), voir
[../guides/ihm.md](../guides/ihm.md) ; pour le worker d'import et son protocole, [../guides/worker-ipc.md](../guides/worker-ipc.md).

---

## Structure des fichiers

```
json2sql-ui/src/
├── main.rs                        # Point d'entrée, injection CSS/JS, routage racine, chargement config, détection d'un worker actif
├── config.rs                      # Persistance TOML ~/.config/json2sql/last_project.toml (password exclu)
├── theme.rs                       # design_css() : charge assets/styles.css
├── worker_client.rs               # Client du worker d'import : lancement, socket, événements, reprise (find_active_socket)
├── state/
│   ├── mod.rs                     # AppState (ProjectState, SchemaState, ImportState, UiState) + seuils Pass 1 + derive
│   ├── selection.rs               # Sélection de tables (clic, Ctrl, Shift, enfants visibles)
│   └── project_toml.rs            # Le TOML du projet : choix de stratégie, groupes, Save, snapshot du projet
└── screens/
    ├── mod.rs                     # Déclare les écrans, réexporte screens/common
    ├── common/                    # Utilitaires partagés : overrides.rs (derive, schéma importé), table_rows.rs,
    │                              #   strategy_badges.rs, progress.rs, timer.rs, file_picker.rs
    ├── setup.rs                   # Écran 1 — Configuration (wizard accordion + PgConnectionForm)
    ├── analysis.rs                # Écran 2 — Analyse (Pass 1)
    ├── strategy.rs                # Écran 3 — Éditeur de stratégies (liste, colonnes, choix de stratégie)
    ├── preview.rs                 # Écran 4 — Aperçu SQL
    ├── import.rs                  # Écran 5 — Import (Pass 2, par le worker)
    ├── resume.rs                  # Au démarrage, si un worker tourne encore : reprendre ou abandonner
    └── table_list.rs              # Composant partagé : TableListPanel (liste tables + sélection)

json2sql-ui/assets/
└── styles.css                     # Design system CSS (1046 lignes) — chargé via theme::design_css()
```

---

## AppState (`state/mod.rs`)

`AppState` est un **conteneur de données pur**. Il ne contient pas de logique métier — uniquement :
- L'état de navigation (`screen: AppScreen`)
- La config PostgreSQL (`pg: PgConfig`)
- Les résultats de Pass 1 (`schemas`, `pass1_progress`, métadonnées)
- Le TOML du projet (`ProjectState.toml_doc`), où l'écran Strategy écrit les choix de l'utilisateur (#217) ; plus de `strategy_overrides`
- L'état de Pass 2 (`import.pass2_progress`)
- Le handle d'annulation de la Pass 1 (`abort_handle: Option<tokio::task::AbortHandle>`)
- Le worker d'import : `worker_kill` (le processus, pour SIGTERM / SIGKILL) et `resume_socket` (son socket, pour se reconnecter)

Seuils de la Pass 1 : ceux de la CLI, `RegistryConfig::standard` dans `pass1_registry_config` (#112).
`PASS1_WIDE_COLUMN_THRESHOLD` (le seuil du split) marque une table « large » à l'écran.

Méthodes de lifecycle :
- `cancel()` — avorte la tâche en cours, remet à zéro l'état transitoire, retourne à Setup
- `apply_progress_event(ProgressEvent)` — applique un événement de progression Pass 1 ou Pass 2
- `apply_worker_result(WorkerResult)` — le résultat lu sur disque quand le socket s'est fermé avant `Pass2Done` (succès, erreur ou annulé)
- `load_snapshot()` / `clear_snapshot()` — charge/efface un schéma sauvegardé

Fonctions du TOML (#217, `state/mod.rs`) :
- `read_toml_doc(path)` — lit le TOML du projet (`ProjectState.schema_config`, gardé dans `last_project.toml`) en document, gardé dans `ProjectState.toml_doc` ; refusé s'il n'est pas du TOML ou pas une config de schéma
- `project_snapshot(toml_path, doc)` — le snapshot que nomme la clé `snapshot` du TOML, s'il existe : charger un TOML dans Setup ouvre ce projet (sa Pass 1 sans la relire) ; sans lui, la Pass 1 se lance par « Start Analysis » (#217 U4)
- `AppState::check_source` / `AppState::source_changed` — l'empreinte du fichier source (taille, date) : un snapshot fait sur un autre fichier, ou une source choisie après la Pass 1, donnent `SchemaState.source_warning`, affiché dans Setup et Strategy ; un projet ouvert sans source reprend celle de son snapshot. Le TOML du projet reste
- `derive(pass1_schemas, pass1_stats, toml, registry)` — le schéma montré : une copie de la Pass 1 (ou du snapshot), puis le TOML, puis le split des tables larges ; le split a lieu même si le TOML échoue. La Pass 1 (`SchemaState.pass1_schemas`, `pass1_stats`, partagés en `Arc<[…]>` : `rederive` ne les copie pas sur le fil de l'interface) n'est jamais modifiée
- `rederive(state)` (`screens/common/overrides.rs`) — lance `derive` hors du rendu après une Pass 1, un Load ou un changement de TOML, et pose le résultat (`SchemaState::set_derived`). Les avertissements vont dans `SchemaState.config_warnings` (bannière de Strategy)

Méthodes de sélection (sur `SchemaState`, champ `schema: SchemaState`, dans `state/selection.rs`) :
- `apply_click(name, ctrl)` — clic simple ou Ctrl+clic : sélectionne la table seule, ou l'ajoute / la retire de la sélection (par nom, #217)
- `apply_shift_click(name, anchor, visible)` — Shift+clic : remplace la sélection par les tables visibles entre `anchor` et `name`, dans l'ordre affiché
- `selected_positions(list)` / `last_position(list)` — positions de la sélection dans la liste qu'un écran affiche, au rendu

Fonctions libres :
- `select_children_visible(schemas, parent_idx, visible_indices) -> HashSet<usize>` — retourne les indices des tables dont `parent_table` correspond au nom de la table `parent_idx`, filtrés aux visibles
- `compute_jaccard_display(schemas, indices) -> JaccardDisplay` (`screens/strategy.rs`) — score Jaccard min pairwise + ratio colonnes communes/union + `same_parent` pour le panneau Strategy multi-select

La logique de construction du schéma importé (`build_effective_schemas`) vit dans `screens/common/overrides.rs`.

---

## Persistance config (`config.rs`)

Sauvegarde et rechargement du formulaire Setup entre les sessions.

- Fichier : `~/.config/json2sql/last_project.toml` (créé via `directories-next`)
- **Password exclu** : jamais écrit sur disque
- Chargé au montage dans `App` via `config::load()` → `ProjectConfig::apply_to(&mut state.project)`
- Écrit automatiquement à chaque modification de champ dans `SetupScreen`

---

## Chargement CSS (`main.rs`)

Deux couches injectées dans le `<head>` du webview au démarrage :

1. **Google Fonts** — Inter (UI) + JetBrains Mono (code/data) via `<link>`
2. **Design system** — `theme::design_css()` retourne `include_str!("../assets/styles.css")` — variables, classes layout, tables, badges, logs, etc.

Un patch JS est également injecté : force `focus()` sur `INPUT`/`TEXTAREA` au `mousedown` (contourne un bug webkit2gtk où la navigation clavier n'est pas routée automatiquement).

---

## Utilitaires partagés (`screens/common/`)

### `use_elapsed_timer<F>(is_done: F) -> Signal<u32>`
Hook partagé : incrémente un compteur de secondes chaque seconde jusqu'à ce que `is_done()` retourne `true`.  
Utilisé par `analysis.rs` (fin de Pass 1) et `import.rs` (fin de Pass 2).  
Contrainte : `F: Fn() -> bool + Clone + 'static` (pas `Send` — `Signal` utilise `UnsyncStorage`).

### `build_effective_schemas(schemas) -> Vec<TableSchema>` (`overrides.rs`)
Le schéma importé : une copie du schéma dérivé (`derive`), où les choix et les groupes de colonnes du TOML sont déjà appliqués (#217), sans tables en double. Appelé par `import.rs` pour construire la `WorkerConfig`.

### Groupes de colonnes (#91, #217)
- La case « Column groups » de Setup (`ProjectState.group_columns`, sauvée dans `last_project.toml`) est un réglage global, cochée par défaut depuis #238 comme la CLI (décochée : `--no-group-columns`) : `derive` donne les groupes automatiques à toute table sans clé `column_groups` dans le TOML, avant le split (`split_with_groups`, #217, #238). Un `last_project.toml` sans ce réglage la coche. La case « Suffix unpivots » (`ProjectState.suffix_unpivots`, #243) fait de même pour les grilles de suffixes que l'échantillon confirme : cochée par défaut, décochée elle vaut `--no-suffix-unpivots` ; la case « Numbered unpivots » (`ProjectState.numbered_unpivots`, #264) pour les listes numérotées, décochée elle vaut `--no-numbered-unpivots`. `derive` reçoit les deux par `state::auto_steps` et les passe à `split_with_groups` (`AutoSteps`). L'écran Stratégie montre la table de lignes d'une liste en lecture seule (`Locked::Numbered`), avec le moyen de garder les colonnes.
- Les cases de l'écran Strategy écrivent dans le TOML du projet (`set_table_groups`) : `column_groups = "auto"` pour cocher, la clé retirée pour décocher ; avec la case de Setup, décocher écrit `column_groups = {}` (le refus), et retire aussi des groupes écrits à la main.
- `display_schemas(schemas, pass1)` : la liste de l'écran Strategy ; le schéma dérivé, où chaque table de groupe suit sa table mère, puis les tables de la Pass 1 que le TOML retire. `grouped_tables(schemas)` : les tables découpées (badge `groups`).
- `group_preview(schemas, samples, table)` : les tables de groupe d'une table déjà découpée, ou celles que ses noms donneraient (`PreviewGroup` : colonnes, candidats à confirmer, fusion confirmée par les données ; `names_only` : pourquoi les signaux de données sont éteints, affiché sous l'aperçu, #155), ou la raison de leur absence.
- `samples` est `SchemaState.pass1_samples` : les échantillons du Pass 1, remplis par l'écran Analysis ou par le chargement d'un snapshot, écrits dans `pass1.json` au premier « Save » du projet.
- Un ancien snapshot de l'IHM garde les tables cochées (`SchemaSnapshot.group_columns`) et ses choix (`strategy_overrides`) : `load_snapshot` les écrit dans le TOML (`"auto"`, `strategy`) et marque le projet modifié (`ProjectState.toml_dirty`).

### `compute_last_child(order, schemas) -> Vec<bool>` (`table_rows.rs`)
Pour chaque table, indique si aucune table ultérieure ne partage le même parent.  
Utilisé pour choisir les connecteurs d'arbre (`└─` vs `├─`).

### `build_table_rows(schemas, ctx: &TableRowsCtx) -> Vec<TableRowViewModel>` (`table_rows.rs`)
Construit la liste de lignes prête à l'affichage pour `TableListPanel`. Chaque `TableRowViewModel` contient :
- `index`, `name`, `visible`, `indent_px`, `connector` — position et arbre
- `is_selected`, `row_cls` — état sélection
- `badge_cls`, `badge_lbl`, `has_warn`, `is_wide` — indicateurs de stratégie
- `col_count` — nombre de colonnes
- `has_children` — `true` si au moins une table référence cette table comme parent (pré-calculé par `build_table_rows`)

Appelé par `strategy.rs` et `preview.rs`. Doit être appelé **avant** `rsx!` quand des closures capturent `visible_indices`.

### `strategy_label` / `strategy_badge` / `user_override_badge` (`strategy_badges.rs`)
Mappings `InferredStrategy → texte`, `InferredStrategy → (css_suffix, short_label)` et `UserOverride → (css_suffix, short_label)` : la stratégie détectée et le choix de l'utilisateur (Unpivot, Jsonb, Skip, lu dans le TOML du projet). Source unique pour Strategy et Preview.

### Helpers file picker (`rfd`, `file_picker.rs`)
`pick_file`, `pick_folder`, `pick_save_file` — dialogues natifs via `rfd::AsyncFileDialog`. Cross-platform, pas de dépendance zenity/GTK externe.

### `progress_pct(done: u64, total: u64) -> u32` (`progress.rs`)
Calcule un pourcentage de progression (0–100). Retourne 0 si `total == 0`, plafonne à 100 si `done >= total`. Partagé entre `analysis.rs` et `import.rs`.

### `ProgressBar` (composant partagé)
Barre de progression labellisée, utilisée par `AnalysisScreen` et `ImportScreen`.

```rust
ProgressBar {
    pct: u32,       // 0–100
    done: bool,     // si true : barre pleine sans animation
    label: String,  // légende sous la barre (bytes, lignes, ETA…)
    phase: String,  // préfixe affiché au-dessus (ex : "A · Streaming")
}
```

---

## Composants partagés

### `PgConnectionForm` (`setup.rs`, composant privé)

Extrait de `SetupScreen` (~145 lignes). Contient tous les champs de connexion PostgreSQL (host, port, database, user, password, réglages TLS de `TlsSettings` — SSL mode, fichier de CA des modes verify, case channel binding —, schema ; les options TLS sont ajoutées à l'URL par `json2sql::ipc::tls_query`, depuis `PgConfig::to_url` et le `build_pg_url` du worker, qui les reçoit par `WorkerConfig::pg_ssl_mode` / `pg_ssl_root_cert` / `pg_channel_binding`, #247, #259) + bouton "Test connexion" + affichage du résultat.

```rust
PgConnectionForm { state: Signal<AppState> }
```

Utilisé à l'étape 3 du wizard de `SetupScreen`. Gère ses propres lectures de `state` en local — `SetupScreen` conserve uniquement les signaux utilisés dans les en-têtes d'accordion (`pg_ok`, `pg_testing`, `pg_host`, `pg_db`, `pg_schema`, `schema_invalid`).

### `TableListPanel` (`table_list.rs`)

Composant partagé de liste de tables avec sélection. Utilisé par `strategy.rs` (mode interactif) et `preview.rs` (mode lecture seule).

```rust
TableListPanel {
    rows: Vec<TableRowViewModel>,          // construit par build_table_rows
    show_checkboxes: bool,                 // true = interactif, false = lecture seule
    on_select: EventHandler<(usize, Modifiers)>,
    on_select_children: EventHandler<usize>,
}
```

Deux modes selon `show_checkboxes` :
- **`true` — interactif (Strategy)** : 4 colonnes — checkbox + nom | nb colonnes | badge stratégie | avertissement.  
  Au survol d'une ligne parente (`has_children`), affiche le bouton inline **"⊕ children"** (avec `stop_propagation`).
- **`false` — lecture seule (Preview)** : 2 colonnes — connecteur + nom | badge + avertissement.

Le composant maintient un signal local `hovered: Signal<Option<usize>>` pour l'état de survol.  
Les clics transmettent les `Modifiers` du `MouseEvent` pour permettre Ctrl+clic et Shift+clic au niveau du parent.

---

## Les écrans

### Écran 1 — Setup (`setup.rs`)
Wizard 4 étapes accordion (`.step-card`). Étape 3 délègue à `PgConnectionForm`. Étape 4 (Advanced) est toujours optionnelle.
Sauvegarde la config TOML à chaque modification. Supporte le chargement d'un snapshot JSON sauvegardé.

**Étape 4 — Advanced** :
- **Pass 1 / Pass 2 parallelism** : deux cartes côte à côte avec un champ `Workers`. Pass 1 = workers d'inférence de schéma ; Pass 2 = connexions PG parallèles pour le COPY et les contraintes.
- **Table handling** : toggle "Drop existing tables (CASCADE)" avec avertissement destructif ; toggle `max_wal_size` (`tune_wal`, comme `--tune-wal`).
- **Column groups** (`group_columns`, cochée par défaut comme la CLI ; décochée : `--no-group-columns`, #238), **Suffix unpivots** (`suffix_unpivots`, cochée par défaut ; décochée : `--no-suffix-unpivots`, #243), **Numbered unpivots** (`numbered_unpivots`, cochée par défaut ; décochée : `--no-numbered-unpivots`, #264), **Limit to** (n'importe que les N premiers objets racine), **Verbose logs**, **Skip constraints** (comme `--no-constraints`).

Il n'y a pas de réglage du dossier temporaire : la Pass 2 n'écrit pas de fichier temporaire.

### Écran 2 — Analysis (`analysis.rs`)
Split 60/40. Panneau gauche : log temps réel (monospace). Panneau droit : 4 tuiles `.stat-tile` (tables, colonnes, lignes, statut).  
Lance Pass 1 en `use_coroutine` au montage. Utilise `use_elapsed_timer` pour le chrono.  
Progress bar + bouton "Continue to Strategy →" activé quand `pass1_progress.done`.

### Écran 3 — Strategy Editor (`strategy.rs`)
Layout trois panneaux `.split-3` (25/45/30) :
- Gauche : `TableListPanel` en mode interactif (`show_checkboxes: true`).
- Centre : liste des colonnes de la table sélectionnée (`table.t`, 2 colonnes : nom / type).
- Droite : le choix de stratégie, dans `StrategyScreen` : une table → boutons Default, JSONB, Unpivot (« one row per key », le même unpivot que celui du split ; les types mélangés passent en `TEXT`), Skip ; plusieurs tables → les mêmes, appliqués à toute la sélection, avec le score Jaccard (`compute_jaccard_display`). Le choix est écrit dans le TOML du projet (`choose` → `set_table_strategy`), puis le schéma est recalculé (`rederive`). Sous les groupes de colonnes, la section **Suffix grid** (`strategy_grid.rs`, `SuffixGridSection`, #199) montre la grille de la table : son état (`grid_view` : fixée dans le TOML, gardée en colonnes par `suffix_columns = []`, appliquée seule, proposée avec la raison, ou aucune), les colonnes de sa table `_unpivot`, les suffixes écartés, les préfixes d'une grille à l'envers. Elle lit la décision du dernier recalcul (`SchemaState.grids`, que `split_with_groups` renvoie), sans la recalculer à l'affichage. Une case par suffixe candidat (`candidates` : ceux de la grille cochés, puis ceux écartés, marqués « left out », décochés), un champ pour ajouter un suffixe que la détection n'a pas vu (coché), et trois boutons écrivent dans le TOML (`set_table_grid`) : **Apply** (`suffix_columns` = les suffixes cochés), **Keep as columns** (`suffix_columns = []`, le refus, comme `column_groups = {}`) et **Automatic** (la clé retirée : la décision automatique).

Top bar `.subbar` : breadcrumb + stats + boutons « Save » et « Save as… » (rfd, #217) : `save_project_ui` choisit le TOML (celui ouvert ; sans lui, un nouveau dossier projet par `new_project_toml` ; une variante pour Save as…), puis `save_to` → `save_project` écrit le TOML (clé `snapshot` ajoutée si absente) et `pass1.json` (la Pass 1 seule, `AppState::pass1_snapshot`) seulement quand `SchemaState.pass1_file` n'est pas déjà ce fichier ; tant que le TOML est modifié (`toml_dirty`), le bouton est mis en avant et « Start Import » de Preview est désactivé.

**Sélection de tables** (multi-select implicite — actif dès 2 tables sélectionnées) :
- **Clic simple** — sélectionne la table seule, met à jour l'ancre Shift.
- **Ctrl+clic / ⌘+clic** — toggle la table dans la sélection (ne peut pas désélectionner la dernière).
- **Shift+clic** — sélectionne la plage `[ancre..cible]` sur les lignes **visibles uniquement** (les tables filtrées sont ignorées).
- **Bouton "⊕ children"** (au survol d'une table parente) — sélectionne toutes les tables enfants visibles.
- **Bouton "⊕ all"** (dans la barre de filtre) — sélectionne toutes les tables visibles.

L'ancre Shift est un `Signal<usize>` local à `StrategyScreen` (non persisté dans `AppState`).  
`build_table_rows` est appelé avant `rsx!` pour que `visible_indices: Vec<usize>` soit capturable par les trois handlers.

### Écran 4 — SQL Preview (`preview.rs`)
Layout trois panneaux `.split-3` (25/45/30), read-only :
- Gauche : `TableListPanel` en lecture seule (`show_checkboxes: false`), sur les tables qui seront importées.
- Centre : DDL généré (`pre.code`) avec tokenizer SQL (`.kw`/`.ty`/`.pn`).
- Droite : résumé de table (nom, stratégie, nb colonnes, table parente, profondeur).

### Écran 5 — Import (`import.rs`)
Split `.split-60-40`. Au montage, lance le worker d'import (`json2sql-worker`, `spawn_worker`) avec la `WorkerConfig` (le mot de passe passe en variable d'environnement) et suit sa progression sur le socket ; le worker fait connexion PG → DDL → COPY → contraintes. Revenir sur l'écran pendant l'import se reconnecte au même worker.  
Panneau gauche : log `.log` colorisé. Panneau droit : compteur de lignes par table (`table.t`), triées par volume décroissant.  
Utilise `use_elapsed_timer` pour le chrono. Bannière de succès avec total lignes + anomalies. Bouton "New Import" → `AppState::cancel()`. Bouton "Cancel" pendant l'import → `AppState::cancel_import()` : le worker s'arrête, le schéma et les choix restent, retour à Preview (#70).

**Double barre de progression (bottom bar)** :
Deux composants `ProgressBar` côte à côte (`grid-template-columns: 1fr 1fr`) :
- **A · Streaming** : `bytes_read / total_bytes` — lecture et parse du JSON par les workers. Passe à 100 % quand tout le fichier est parsé.
- **B · Inserting** : `tables_done / tables_total` — nombre de tables ayant reçu au moins un COPY du flusher (qui tourne en parallèle du streaming). Incrémente au premier `Pass2Flush` d'une table. Passe à 100 % à `Pass2Done`.

### Écran Resume (`resume.rs`)
Affiché au démarrage quand `find_active_socket` trouve un worker qui tourne encore (l'IHM a été fermée pendant un import). « Reprendre » ouvre l'écran Import sur ce socket ; « Abandonner » envoie la commande d'annulation au worker, supprime son socket et son fichier résultat, et revient à Setup.

---

## Flux de navigation

```
Setup ──► Analysis ──► Strategy ──► Preview ──► Import
  ▲                                              │
  └──────────────── cancel() ◄───────────────────┘

Démarrage avec un worker actif : Resume ──► Import (Reprendre) | Setup (Abandonner)
```

Sauf « Cancel » pendant l'import (`cancel_import()`, retour à Preview, #70), `cancel()` peut être appelé depuis n'importe quel écran : avorte la tâche en cours et remet à zéro tout l'état transitoire (schemas, progress, overrides). Préserve `source_file` et la config `pg`.

---

## Règles d'architecture

1. **`AppState` = données + sélection.** Pas de logique de transformation de schéma dans `AppState` ; le schéma dérivé se calcule dans `derive` (`state/mod.rs`, fonction libre) et se pose par `rederive` (`screens/common/overrides.rs`). La logique de sélection UI (`apply_click`, `apply_shift_click`) vit dans `AppState` car elle opère sur `SchemaState` et est testée unitairement sans Dioxus.
2. **Composants = présentation pure.** Les overrides, la détection routing container, les badges overflow sont résolus dans `strategy.rs`, pas dans les composants.
3. **Les couleurs sont des variables CSS** (`var(--bg)`, `var(--fg-3)`…) définies dans `assets/styles.css` : pas de valeur hex dans les composants (les bannières d'avertissement de `strategy.rs` en ont encore).
4. **`assets/styles.css` = source unique des classes.** Toute nouvelle classe CSS y est définie.
5. **`screens/common/` = utilitaires partagés.** Tout helper utilisé par ≥2 écrans y vit.
