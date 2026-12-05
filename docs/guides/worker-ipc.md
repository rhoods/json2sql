---
type: carte
sujet: Worker de l'IHM et protocole IPC (config, socket, fichier résultat)
verified_at: 90ec6b6
files:
  - json2sql-worker/src/
  - src/ipc.rs
  - src/io/progress_event.rs
  - src/io/progress.rs
  - json2sql-ui/src/worker_client.rs
  - json2sql-ui/src/screens/import.rs
  - json2sql-ui/src/screens/resume.rs
  - json2sql-ui/src/state/mod.rs
  - json2sql-ui/src/main.rs
  - docs/technical/architecture.md
  - docs/technical/modules.md
symbols:
  - WorkerConfig
  - WorkerConfig::into_pass2_config
  - WorkerCommand
  - WorkerCommand::to_line
  - Command
  - WorkerResult
  - WorkerStatus
  - new_socket_path
  - result_path
  - test_worker_config
  - lockfile_path
  - ProgressEvent
  - ProgressTracker
  - LockfileGuard
  - LockfileGuard::try_acquire
  - spawn_signal_cancel
  - bind_socket
  - write_result
  - run_pipeline
  - build_pg_url
  - run_interruptible
  - load_and_constrain
  - serve_connections
  - handle_connection
  - ImportSummary
  - ImportSummary::push
  - spawn_worker
  - connect_with_retry
  - is_lockfile_free
  - find_active_socket
  - WorkerHandle
  - WorkerKillHandle
  - WorkerKillHandle::terminate
  - SocketEventReader
  - SocketEventReader::next_event
  - ImportScreen
  - ResumeScreen
  - AnalysisScreen
  - AppState::apply_progress_event
  - AppState::apply_worker_result
  - create_tables_no_constraints
  - check_root_table
  - add_constraints
  - emit_completion_events
  - Pass2Config
  - Pass1Progress
  - Pass2Progress
---

# Worker et IPC

Carte du processus `json2sql-worker` et du protocole qui le relie à l'IHM, pour savoir où intervenir et ce qui casse
sans erreur de compilation. Présentation courte du protocole : [architecture.md § src/ipc.rs](../technical/architecture.md#srcipcrs) ;
les événements et leurs données : [architecture.md § progress_event.rs](../technical/architecture.md#progress_eventrs) ;
un fichier par ligne : [modules.md § json2sql-worker/src/](../technical/modules.md#json2sql-workersrc).

## Rôle

L'IHM ne lance pas l'import elle-même : elle démarre un processus `json2sql-worker`, lui envoie la config
(`WorkerConfig`, schémas déjà finalisés) et suit l'import sur un socket Unix. Le worker survit à la fermeture de l'IHM :
une IHM relancée retrouve le socket et reprend le suivi. Le worker ne fait **jamais** de Pass 1 (l'IHM la fait
elle-même, voir [pass1.md](pass1.md)) ; son import, de `run_pipeline` à `run_interruptible`, est décrit dans
[pass2.md](pass2.md).

Trois canaux, chacun dans un seul sens :

- **stdin** (IHM → worker) : `WorkerConfig` en JSON, une fois, puis fermé ; le mot de passe PostgreSQL passe à part,
  dans la variable d'environnement `J2S_PG_PASSWORD` ;
- **socket Unix** : du worker vers l'IHM, les `ProgressEvent`, un par ligne JSON ; de l'IHM vers le worker, une
  commande `WorkerCommand` (aujourd'hui seulement `Command::Cancel`, `{"cmd":"cancel"}` sur le fil) ;
- **fichier résultat** (worker → IHM) : `WorkerResult`, écrit à la fin, lu par l'IHM seulement si le socket s'est fermé
  avant `Pass2Done`.

`worker_client.rs` fait partie de l'IHM mais il est décrit ici : c'est le bout IHM du protocole. Ce que l'IHM fait des
événements (écrans, barres) relève de la carte IHM.

## 1. Où intervenir

| Changement | Où | Le compilateur aide ? |
|---|---|---|
| Nouveau réglage de l'import envoyé par l'IHM | `WorkerConfig`, rempli dans `ImportScreen` ; lu dans `run_pipeline` ou `WorkerConfig::into_pass2_config` (§ 4) | oui pour le remplir, **non** pour le lire |
| Nouvel événement de progression | `ProgressEvent`, son émission, `AppState::apply_progress_event` (§ 4) | oui pour l'IHM (un `match` sans cas par défaut) |
| Nouvelle commande de l'IHM vers le worker | `handle_connection` (worker), l'envoi dans `ImportScreen` / `ResumeScreen` (§ 4) | **non** |
| Nouveau statut ou donnée de fin | `WorkerResult`, rempli en fin de `run_pipeline`, lu par `AppState::apply_worker_result` | oui pour `status` (`WorkerStatus`, #119) |
| Étape du worker avant ou après la Pass 2 | `run_pipeline` ; le cœur de l'import est dans [pass2.md](pass2.md) | non |
| Démarrage, verrou, socket | `main.rs` du worker : `LockfileGuard`, `bind_socket` ; côté IHM `spawn_worker`, `connect_with_retry` | non |
| Annulation | `CancellationToken` (tokio-util), `spawn_signal_cancel` (worker) ; `WorkerKillHandle::terminate` (IHM) | non |
| Reprise après redémarrage de l'IHM | `find_active_socket`, `ResumeScreen`, reconnexion dans `ImportScreen` | non |

Les événements et ce qu'ils deviennent dans le protocole (leurs données : architecture.md) :

| `ProgressEvent` | Émis par | Passe par le socket ? | Rôle dans le protocole |
|---|---|---|---|
| `Pass1Log` | Pass 1 (`pass1/runner.rs`) | non : canal direct de `AnalysisScreen` | — |
| `Pass1Progress` | Pass 1 | non | — |
| `Pass1Done` | Pass 1 | non | arrête la boucle de lecture d'`AnalysisScreen` |
| `DdlStart` | `create_tables_no_constraints` | oui | — |
| `DdlProgress` | `create_tables_no_constraints` | oui | — |
| `DdlDone` | `create_tables_no_constraints` | oui | — |
| `ConstraintsStart` | `add_constraints` | oui | l'IHM en déduit que les `COPY` sont finis |
| `ConstraintsProgress` | `add_constraints` | oui | — |
| `ConstraintsDone` | `add_constraints` | oui | — |
| `Pass2Progress` | dispatcher de la Pass 2, toutes les 1 000 lignes | oui | — |
| `Pass2Flush` | flusher, après chaque `COPY` | oui | — |
| `Pass2Error` | flusher, `COPY` en échec | oui | message seulement : la fin vient du fichier résultat |
| `Pass2AnomalyUpdate` | `emit_completion_events` | oui | — |
| `Pass2Log` | Pass 2, réglages PostgreSQL (`pg_tuning.rs`) | oui | — |
| `Pass2Done` | `emit_completion_events`, en fin de `run_interruptible`, après la remise en place des réglages (#120) | oui | **ferme le flux** : le worker ferme chaque connexion, l'IHM cesse de lire (§ 3) |

## 2. Flux

```text
IHM : ImportScreen
  ├─ is_lockfile_free (avertissement seulement)
  ├─ new_socket_path → json2sql-<uuid>.sock ; fichier résultat = result_path (même nom en .json)
  └─ spawn_worker : lance json2sql-worker (à côté de l'exécutable de l'IHM),
       écrit WorkerConfig sur stdin puis le ferme, J2S_PG_PASSWORD en variable d'environnement,
       connect_with_retry (20 essais, 100 ms) → WorkerHandle (lecture / écriture du socket)

worker : main
  ├─ lit WorkerConfig sur stdin (illisible → sortie code 2)
  ├─ LockfileGuard::try_acquire (verrou dans temp_dir : un seul worker à la fois)
  ├─ bind_socket ; spawn_signal_cancel (SIGTERM / SIGINT / SIGHUP → CancellationToken)
  ├─ serve_connections (tâche à part) ──► handle_connection par client :
  │      historique complet d'ImportSummary, puis les suivants à chaque réveil ;
  │      lit les commandes du client ; ferme après Pass2Done ou à l'annulation
  ├─ run_pipeline : check_root_table → connexion PG (10 s) → create_tables_no_constraints → run_interruptible (voir pass2.md)
  │      les ProgressEvent passent par un canal → ImportSummary::push
  ├─ write_result (fichier .tmp puis renommage)
  └─ CancellationToken annulé : fin de serve_connections, suppression du socket, sortie

IHM : boucle d'ImportScreen
  ├─ SocketEventReader::next_event → lot appliqué toutes les 200 ms par AppState::apply_progress_event
  ├─ EOF ou erreur sans Pass2Done → reconnexion (10 fois au plus), les `seen` premiers événements rejoués sont sautés
  ├─ socket parti sans Pass2Done → lit le fichier résultat → AppState::apply_worker_result
  └─ worker sorti (10 s d'attente au plus) → suppression du fichier résultat

Annulation (bouton Cancel) : Command::Cancel sur le socket ET WorkerKillHandle::terminate
  (SIGTERM, puis SIGKILL 2 min après) ; l'IHM revient tout de suite à l'écran de départ.
Reprise : main.rs de l'IHM → find_active_socket → ResumeScreen → « Reprendre » (ImportScreen sur ce socket)
  ou « Abandonner » (Command::Cancel, puis suppression du socket et du fichier résultat).
  find_active_socket supprime aussi les fichiers résultat restés d'un autre worker.
```

## 3. Invariants et pièges

- **`Pass2Done` ferme le flux.** `ImportSummary::push` marque l'import fini à `Pass2Done`, `handle_connection` ferme
  alors la connexion, et l'IHM arrête de lire. Tout événement émis après `Pass2Done` est perdu pour l'IHM. C'est
  pourquoi `run_interruptible` l'envoie en dernier, après la remise en place des réglages PostgreSQL (autovacuum,
  `max_wal_size`) et leurs messages `Pass2Log` (#120).
- **`ImportSummary::push` réveille toutes les connexions** (`notify_waiters`, #121). Ce réveil ne laisse pas de trace
  pour une attente créée plus tard : `handle_connection` crée son `Notified` **avant** de relire l'historique.
- **Un import en échec n'envoie pas de `Pass2Done`.** L'IHM l'apprend par le fichier résultat. D'où l'ordre dans
  `main.rs` du worker : `write_result` **avant** l'annulation qui ferme les connexions. Dans l'autre ordre, l'IHM lit un fichier
  absent et affiche « Worker disparu avant la fin de l'import ».
- **Commande et statut sont des enums** (`Command`, `WorkerStatus`, #119), sérialisés sous les noms d'avant
  (`{"cmd":"cancel"}`, `"success"`, `"error"`, `"cancelled"`) : une IHM et un worker de versions voisines se
  comprennent. L'IHM envoie la commande par `WorkerCommand::to_line`. `handle_connection` écrit sur stderr une ligne
  qu'il ne comprend pas, au lieu de l'ignorer en silence.
- **Annulé n'est pas une erreur.** `run_pipeline` rend `WorkerStatus::Cancelled` quand le `CancellationToken` est
  annulé à la fin (commande `cancel` ou signal) : `main.rs` ne l'annule qu'**après** `run_pipeline`. L'annuler plus tôt
  ferait passer toute erreur pour une annulation. L'IHM l'affiche à part (« Import annulé »).
- **Socket et fichier résultat sont liés par leur nom.** Le worker reçoit les deux chemins dans `WorkerConfig` ; l'IHM
  déduit le résultat du socket par `result_path`, seule fonction qui relie les deux (#122). `find_active_socket`
  cherche `json2sql-*.sock` dans le dossier temporaire, la forme que produit `new_socket_path`.
- **Les fichiers temporaires sont supprimés** (#122). Le worker supprime son socket en sortant ; l'IHM supprime le
  fichier résultat une fois le worker sorti (elle attend 10 s au plus). Sans processus attaché (reprise) ou après une
  annulation plus longue, le fichier reste : `find_active_socket` le supprime au démarrage suivant de l'IHM, comme
  tout résultat qui n'est pas celui du worker actif (un seul worker à la fois).
- **`find_active_socket` supprime les sockets qui ne répondent pas**, et ouvre une connexion sur chacun de ceux qui
  répondent : le worker y envoie son historique complet pour rien.
- **La reconnexion compte les lignes.** Chaque connexion reçoit tout l'historique depuis le début ; l'IHM saute les
  `seen` premières lignes. Cela suppose un historique d'`ImportSummary` complet et seulement ajouté : en retirer ou en
  regrouper des événements décale le compte, et l'IHM saute ou rejoue des événements sans le savoir.
- **Un événement illisible est sauté.** `SocketEventReader::next_event` rend une erreur `InvalidData`, que la boucle
  d'`ImportScreen` signale sur stderr puis ignore. Côté worker, un événement qui ne se sérialise pas n'est pas envoyé.
  Un écart de format de `ProgressEvent` entre les deux binaires perd des événements sans rien afficher.
- **Le binaire du worker peut être ancien.** L'IHM lance le `json2sql-worker` posé à côté de son propre exécutable.
  `json2sql-ui` ne dépend pas de `json2sql-worker` dans Cargo : `cargo run -p json2sql-ui` ne reconstruit pas le
  worker. Après un changement de `WorkerConfig` ou de `ProgressEvent`, un worker ancien sort en code 2 (config
  illisible) ou ses événements sont sautés. Construire avec `cargo build --workspace`.
- **Le worker a 2 s pour ouvrir son socket** (`connect_with_retry`, 20 × 100 ms). Une étape lente ajoutée dans `main.rs`
  avant `bind_socket` fait échouer le lancement.
- **Mot de passe absent = mot de passe vide.** `run_pipeline` lit `J2S_PG_PASSWORD` avec une valeur vide par défaut :
  l'erreur affichée est un refus d'authentification PostgreSQL, pas une variable manquante.
- **En reprise, l'IHM n'a pas de processus attaché.** `WorkerKillHandle` est vide : `WorkerKillHandle::terminate` ne
  fait rien, seule la commande du socket arrête le worker.
- **Un seul worker par dossier temporaire.** Le verrou (`lockfile_path`) est global ; `is_lockfile_free` n'est qu'un
  avertissement, c'est le worker qui refuse (code 1). Il est rendu quand le worker sort, juste
  après `Pass2Done` (fichier résultat écrit, connexions fermées).
- **Le worker n'affiche rien sur stdout** (redirigé vers rien) ; ses messages `eprintln!` vont sur le stderr du
  terminal qui a lancé l'IHM. `ProgressTracker` (barres de la CLI) n'est pas utilisé par le worker.

## 4. Points d'extension

Les endroits prévus sont listés au § 1. Trois changements demandent des étapes que le compilateur ne rappelle pas.

**Nouvel événement de progression.**

- [ ] la variante dans `ProgressEvent`, et une ligne dans le tableau du § 1 (le test `guides_consistency` le vérifie) ;
- [ ] son émission ; s'il est émis par la Pass 2 ou le DDL, il passe par le socket sans autre étape ;
- [ ] son effet dans `AppState::apply_progress_event` (le compilateur le signale) ;
- [ ] s'il est émis après `Pass2Done`, il n'atteindra pas l'IHM (§ 3) ;
- [ ] s'il doit terminer le suivi comme `Pass2Done`, le traiter aussi dans `ImportSummary::push` et dans la boucle
  d'`ImportScreen`, qui testent cette variante chacun de leur côté ;
- [ ] reconstruire le worker et l'IHM ensemble.

**Nouveau réglage dans `WorkerConfig`.**

- [ ] le champ ; le compilateur signale le littéral d'`ImportScreen` et celui des tests, `test_worker_config`
  (`ipc.rs`, feature `test-support`, #123) ;
- [ ] le lire : dans `WorkerConfig::into_pass2_config` s'il va à `Pass2Config` (voir [pass2.md](pass2.md) § 4), sinon
  dans `run_pipeline`. Rien ne signale un champ jamais lu ;
- [ ] aucun secret dans `WorkerConfig` : elle passe en clair sur stdin ; un secret passe en variable d'environnement,
  comme `J2S_PG_PASSWORD` dans `spawn_worker`.

**Nouvelle commande de l'IHM vers le worker.**

- [ ] la variante dans `Command` ; le compilateur signale `handle_connection` ;
- [ ] l'envoyer par `WorkerCommand::to_line` ;
- [ ] l'envoi n'est possible que tant que la connexion est ouverte : pas après `Pass2Done` ;
- [ ] un test dans `serve.rs`, sur le modèle de celui de l'annulation.

## 5. Vérifier

```bash
cargo test -p json2sql-worker
cargo test -p json2sql-ui worker_client
cargo test --lib ipc
cargo test --lib progress_event
cargo test --test guides_consistency
cargo build --workspace
```

`cargo test --lib --bins` à la racine ne lance ni les tests du worker ni ceux de l'IHM : le workspace n'a pas de
`default-members`, il faut `-p`. Aucun de ces tests ne demande PostgreSQL. Le vrai binaire du worker est lancé de
bout en bout par `cargo test -p json2sql-worker --features integration-tests --test tc_worker_e2e` (Docker) ; l'IHM
elle-même se vérifie à la main.

## 6. Odeurs constatées

Vues en écrivant la fiche, pas tranchées. Voir aussi #80 (annulation lente) et #72 (test du socket instable).

1. ~~**Protocole en chaînes**~~ Réglé par #119 : `Command` et `WorkerStatus`.
2. ~~**Messages perdus après `Pass2Done`**~~ Réglé par #120 : `Pass2Done` part après la remise en place des réglages.
3. ~~**Deux usages de `Notify` à vérifier**~~ Réglé par #121 : `CancellationToken` de tokio-util remplace `CancelToken`,
   et `ImportSummary::push` réveille toutes les connexions.
4. ~~**Fichiers temporaires**~~ Réglé par #122 : `result_path`, socket et résultat supprimés.
5. ~~**Tests recopiés**~~ Réglé par #123 : `test_worker_config`, un seul test d'`into_pass2_config`.
