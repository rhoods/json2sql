//! Screen 5 — Import (Pass 2)
//!
//! Layout:
//!   subbar  — breadcrumb + pulse + elapsed
//!   split-60-40 (left: real-time log · right: per-table row counts)
//!   bottom  — overall progress bar + caption + action buttons
//!
//! Fonctions :
//! - fn `ImportScreen` — composant Dioxus unique : lance/reprend le worker via socket, applique les `ProgressEvent` reçus (throttlés ~5 Hz ; ligne illisible ignorée, reconnexion au socket sur EOF/erreur tant que le worker écoute, en sautant l'historique déjà reçu), calcule les 4 barres de progression (tables/streaming/insertion/contraintes) et affiche logs + tableau par table
#![allow(clippy::disallowed_methods, clippy::derive_partial_eq_without_eq)]

use dioxus::prelude::*;

use json2sql::io::progress_event::ProgressEvent;
use json2sql::ipc::{new_socket_path, result_path, Command, WorkerCommand, WorkerConfig};

use crate::screens::{progress_pct, ProgressBar};
use crate::state::{format_bytes, AppScreen, AppState};
use crate::worker_client::{connect_with_retry, spawn_worker, SocketEventReader, WorkerKillHandle};

// ---------------------------------------------------------------------------
// Component
// ---------------------------------------------------------------------------

#[allow(clippy::derive_partial_eq_without_eq)]
#[component]
pub fn ImportScreen(mut state: Signal<AppState>) -> Element {
    #[allow(dead_code)]
    #[derive(PartialEq)]
    enum ImportMsg {
        Cancel,
    }

    // ── Elapsed timer ─────────────────────────────────────────────────────
    let elapsed_secs =
        crate::screens::use_elapsed_timer(move || state.read().import.pass2_progress.done);

    // ── Pass 2 runner — subprocess worker ────────────────────────────────
    let mut once = use_signal(|| false);
    let import_task = use_coroutine(move |mut rx: UnboundedReceiver<ImportMsg>| async move {
        if *once.peek() {
            eprintln!("json2sql-ui: import coroutine already started for this mount, skipping");
            return;
        }
        once.set(true);
        // Remount with a live worker: reconnect through `resume_socket` (set at spawn).
        let remount = state.read().worker_kill.is_some();
        if remount && state.read().resume_socket.is_none() {
            eprintln!("json2sql-ui: worker running but its socket is unknown, not following it");
            return;
        }
        {
            // The socket replays the full history, so restart from empty progress.
            let mut s = state.write();
            let skipped = remount && s.import.pass2_progress.constraints_skipped;
            s.import.pass2_progress = crate::state::Pass2Progress::default();
            s.import.pass2_progress.constraints_skipped = skipped;
        }

        // Resume mode: connect to an existing worker socket found at startup or on remount.
        let resume_path = state.read().resume_socket.clone();

        let (mut reader, mut write_half_opt, socket_path) = if let Some(ref path) = resume_path {
            // Reconnect to the already-running worker.
            let stream =
                match connect_with_retry(path, 3, std::time::Duration::from_millis(100)).await {
                    Ok(s) => s,
                    Err(e) => {
                        state
                            .write()
                            .import
                            .pass2_progress
                            .push_log(format!("Cannot reconnect to worker: {e}"));
                        return;
                    }
                };
            let (rh, wh) = stream.into_split();
            (SocketEventReader::new(rh), Some(wh), path.clone())
        } else {
            // Normal mode: spawn a new worker subprocess.

            // Extract all fields needed to build WorkerConfig (one locked read).
            let (
                source_file,
                root_table,
                pg_password,
                pg_host,
                pg_port,
                pg_database,
                pg_user,
                (pg_ssl_mode, pg_ssl_root_cert, pg_channel_binding),
                schemas,
                drop_existing,
                anomaly_dir,
                pg_schema,
                pass2_parallel,
                import_limit,
                verbose_logs,
                hint_format,
                skip_constraints_flag,
                tune_wal,
            ) = {
                let source_file_opt = state.read().project.source_file.clone();
                let Some(path) = source_file_opt else {
                    state.write().cancel();
                    return;
                };
                let s = state.read();
                let root = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("root")
                    .to_string();
                (
                    path,
                    root,
                    s.project.pg.password.clone(),
                    s.project.pg.host.clone(),
                    s.project.pg.port,
                    s.project.pg.database.clone(),
                    s.project.pg.username.clone(),
                    (
                        s.project.pg.ssl_mode.clone(),
                        s.project.pg.ssl_root_cert.clone(),
                        s.project.pg.channel_binding,
                    ),
                    crate::screens::build_effective_schemas(&s.schema.schemas),
                    s.project.drop_existing,
                    s.project.anomaly_dir.clone(),
                    s.project.pg_schema.clone(),
                    s.project.pass2_parallel,
                    s.project.import_limit,
                    s.project.verbose_logs,
                    s.schema.detected_format.clone(),
                    s.project.skip_constraints,
                    s.project.tune_wal,
                )
            };

            if skip_constraints_flag {
                state.write().import.pass2_progress.constraints_skipped = true;
            }

            // Locate the worker binary (colocated with the UI executable).
            let worker_bin = match std::env::current_exe() {
                Ok(exe) => exe.parent().map_or_else(
                    || std::path::PathBuf::from("json2sql-worker"),
                    |d| d.join("json2sql-worker"),
                ),
                Err(e) => {
                    state
                        .write()
                        .import
                        .pass2_progress
                        .push_log(format!("Cannot locate worker binary: {e}"));
                    return;
                }
            };

            // Build the WorkerConfig (password excluded — passed as env var).
            let socket_path = new_socket_path();
            let result_file = result_path(&socket_path);
            let worker_cfg = WorkerConfig {
                source_file,
                root_table,
                pg_host,
                pg_port,
                pg_database,
                pg_user,
                pg_ssl_mode,
                pg_ssl_root_cert,
                pg_channel_binding,
                pg_schema,
                schemas,
                drop_existing,
                anomaly_dir,
                pass2_parallel,
                import_limit,
                verbose_logs,
                hint_format,
                skip_constraints: skip_constraints_flag,
                tune_wal,
                socket_path,
                result_file,
            };

            // Lockfile check: refuse to spawn if another worker is already running
            // (e.g. a second UI instance). The worker enforces this too, but checking
            // here gives a clear error message rather than a connection-refused failure.
            if !crate::worker_client::is_lockfile_free() {
                state
                    .write()
                    .import
                    .pass2_progress
                    .push_log("Un import est déjà en cours dans une autre instance".to_string());
                state.write().worker_kill = WorkerKillHandle::default();
                return;
            }

            let handle = match spawn_worker(&worker_bin, &worker_cfg, &pg_password).await {
                Ok(h) => h,
                Err(e) => {
                    state
                        .write()
                        .import
                        .pass2_progress
                        .push_log(format!("Failed to start worker: {e}"));
                    return;
                }
            };

            {
                let mut s = state.write();
                s.worker_kill = WorkerKillHandle::new(handle.child);
                s.resume_socket = Some(worker_cfg.socket_path.clone());
            }
            (
                SocketEventReader::new(handle.read_half),
                Some(handle.write_half),
                worker_cfg.socket_path,
            )
        };
        let result_file = result_path(&socket_path);

        // Throttle UI updates to ~5 Hz — reduces DOM patch frequency on large files.
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(200));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut pending: Vec<ProgressEvent> = Vec::new();
        let mut finished = false;
        // Lines consumed on the current socket history: skipped after a reconnect (full replay).
        let mut seen: usize = 0;
        let mut skip: usize = 0;
        let mut reconnects_left: u32 = 10;
        // A closed channel returns Err on every poll, which would starve the socket under `biased;`.
        let mut rx_open = true;

        loop {
            tokio::select! {
                biased;
                msg = rx.recv(), if rx_open => {
                    if msg.is_err() { rx_open = false; }
                    if msg == Ok(ImportMsg::Cancel) {
                        // Send cancel command to the worker (graceful stop).
                        if let Some(ref mut wh) = write_half_opt {
                            let line = WorkerCommand { cmd: Command::Cancel }.to_line();
                            let _ = tokio::io::AsyncWriteExt::write_all(wh, &line).await;
                        }
                        break;
                    }
                }
                result = reader.next_event() => match result {
                    Ok(Some(_)) if skip > 0 => skip -= 1,
                    Err(ref e) if skip > 0 && e.kind() == std::io::ErrorKind::InvalidData => skip -= 1,
                    Ok(Some(event)) => {
                        seen += 1;
                        if matches!(event, ProgressEvent::Pass2Done { .. }) {
                            finished = true;
                        }
                        pending.push(event);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                        seen += 1;
                        eprintln!("json2sql-ui: skipping unreadable worker event: {e}");
                    }
                    // EOF or socket error: the worker replays its history on each connection,
                    // so reconnect while it still listens; otherwise fall back to the result file.
                    Ok(None) | Err(_) => {
                        match &result {
                            Ok(_) => eprintln!("json2sql-ui: worker socket EOF after {seen} events"),
                            Err(e) => eprintln!("json2sql-ui: worker socket error after {seen} events: {:?}: {e}", e.kind()),
                        }
                        if finished || reconnects_left == 0 { break; }
                        reconnects_left -= 1;
                        match connect_with_retry(&socket_path, 3, std::time::Duration::from_millis(100)).await {
                            Ok(stream) => {
                                eprintln!("json2sql-ui: reconnected to worker socket, skipping {seen} replayed events");
                                let (rh, wh) = stream.into_split();
                                reader = SocketEventReader::new(rh);
                                write_half_opt = Some(wh);
                                skip = seen;
                            }
                            Err(e) => {
                                eprintln!("json2sql-ui: worker socket gone ({e}), stop following");
                                break;
                            }
                        }
                    }
                },
                _ = interval.tick() => {
                    if !pending.is_empty() {
                        let batch = std::mem::take(&mut pending);
                        let mut s = state.write();
                        for e in batch { s.apply_progress_event(e); }
                    }
                    if finished { break; }
                }
            }
        }
        // Flush residual events buffered between the last tick and socket close.
        if !pending.is_empty() {
            let mut s = state.write();
            for e in pending {
                s.apply_progress_event(e);
            }
        }

        // If the socket closed without Pass2Done, read the result file to get the
        // final status (worker may have finished while not connected, or died mid-import).
        if !finished {
            match std::fs::read_to_string(&result_file)
                .ok()
                .and_then(|s| serde_json::from_str::<json2sql::ipc::WorkerResult>(&s).ok())
            {
                Some(result) => {
                    state.write().apply_worker_result(result);
                }
                None => {
                    state
                        .write()
                        .import
                        .pass2_progress
                        .push_log("Worker disparu avant la fin de l'import".to_string());
                }
            }
        }

        // The worker writes its result file last: once it is gone, the file is read or no longer needed (#122).
        // shortcut: gives up after 10 s (a cancel that restores PostgreSQL settings can take longer); the next
        // start of the IHM sweeps the file (`find_active_socket`).
        for _ in 0..50 {
            if state.read().worker_kill.has_exited() {
                let _ = std::fs::remove_file(&result_file);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }

        // Keep the kill handle while the process lives, so Cancel still reaches it.
        if state.read().worker_kill.has_exited() {
            state.write().worker_exited();
        }
    });

    // ── Derived values ────────────────────────────────────────────────────
    let import_limit_display = state.read().project.import_limit;
    let progress = state.read().import.pass2_progress.clone();
    let done = progress.done;
    let elapsed = *elapsed_secs.read();
    // the tables the worker created (overrides and column groups applied), not the tables of Pass 1
    let tables_total = progress.ddl_table_count as u64;

    // Phase 0 — DDL (tables created / total)
    let pct_0: u32 = if progress.ddl_complete {
        100
    } else {
        progress_pct(
            progress.ddl_done as u64,
            progress.ddl_table_count.max(1) as u64,
        )
    };
    let label_0 = if progress.ddl_complete {
        format!("{} tables · done", progress.ddl_table_count)
    } else if progress.ddl_table_count == 0 {
        "Waiting…".to_string()
    } else {
        format!(
            "{} / {} tables",
            progress.ddl_done, progress.ddl_table_count
        )
    };

    // Phase A — streaming (bytes_read / total_bytes)
    // copy_complete is the authoritative signal: all workers done, regardless of file size.
    let pct_a: u32 = if progress.copy_complete || done {
        100
    } else {
        progress_pct(progress.bytes_read, progress.total_bytes)
    };
    let streaming_done = pct_a == 100;

    // Phase B — COPY (tables flushed / tables total)
    // Use copy_complete to handle empty tables (they never emit Pass2Flush).
    let tables_done = progress.rows_per_table.len() as u64;
    let pct_b: u32 = if progress.copy_complete || done {
        100
    } else {
        progress_pct(tables_done, tables_total)
    };

    // Phase D — constraints (PK + FK applied)
    let pct_d: u32 = if progress.constraints_complete || progress.constraints_skipped {
        100
    } else {
        progress_pct(
            progress.constraints_done as u64,
            progress.constraints_total.max(1) as u64,
        )
    };
    let label_d = if progress.constraints_skipped {
        "Skipped".to_string()
    } else if progress.constraints_complete {
        "done".to_string()
    } else if progress.constraints_total == 0 {
        "Waiting…".to_string()
    } else {
        format!(
            "{} / {} ops",
            progress.constraints_done, progress.constraints_total
        )
    };

    let elapsed_str = format!("{:02}:{:02}", elapsed / 60, elapsed % 60);
    let status_label = if done {
        "Import complete"
    } else if progress.ddl_table_count > 0 && !progress.ddl_complete {
        "Creating tables…"
    } else if progress.constraints_done > 0 && !progress.constraints_complete {
        "Applying constraints…"
    } else {
        "Importing data…"
    };

    let label_a = if streaming_done {
        format!("{} · done", format_bytes(progress.total_bytes))
    } else {
        format!(
            "{} / {} · {}",
            format_bytes(progress.bytes_read),
            format_bytes(progress.total_bytes),
            elapsed_str
        )
    };

    let label_b = if done {
        format!("{tables_total} tables · {}", progress.rows_processed)
    } else {
        format!(
            "{tables_done} / {tables_total} tables · {} rows so far",
            progress.rows_processed
        )
    };

    let mut table_rows: Vec<(String, u64)> = progress
        .rows_per_table
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    table_rows.sort_by_key(|r| std::cmp::Reverse(r.1));
    // Totaux calculés sur le jeu complet avant le cap — le success banner et label_b
    // doivent refléter le total réel, pas seulement les 100 premières tables.
    let total_rows: u64 = table_rows.iter().map(|(_, n)| n).sum();
    let table_count = table_rows.len();
    let hidden_tables = table_count.saturating_sub(100);
    table_rows.truncate(100);
    // The run's own subfolder (#71); the project folder only when the worker's result file stood in for `Pass2Done`.
    let anomaly_dir_label = progress
        .anomaly_dir
        .clone()
        .or_else(|| state.read().project.anomaly_dir.clone())
        .map(|p| p.display().to_string());

    rsx! {
        div { style: "display:flex;flex-direction:column;height:100vh;background:var(--bg);overflow:hidden;",

            // ── Subbar ────────────────────────────────────────────────────
            div { class: "subbar",
                div { class: "crumb",
                    button {
                        class: "step",
                        onclick: move |_| { state.write().cancel(); },
                        "Setup"
                    }
                    span { class: "sep", "›" }
                    button { class: "step fg-4", "Analysis" }
                    span { class: "sep", "›" }
                    button {
                        class: "step",
                        onclick: move |_| { state.write().screen = AppScreen::Preview; },
                        "Preview"
                    }
                    span { class: "sep", "›" }
                    button { class: "step active", "Import" }
                }
                span { class: "grow" }
                div { class: "row gap-md",
                    if !done {
                        span { class: "pulse-dot" }
                    }
                    span { style: "color:var(--acc);font-weight:600;font-size:var(--fs-xs);",
                        "{status_label}"
                    }
                    if !done {
                        span { style: "font-size:var(--fs-xs);color:var(--fg-3);font-family:'JetBrains Mono',monospace;",
                            "{elapsed_str}"
                        }
                    }
                    span { class: "badge muted sq", "PASS 2 / 2" }
                    if let Some(n) = import_limit_display {
                        span { class: "badge warn", "⚠ SAMPLE MODE — first {n} rows only" }
                    }
                }
            }

            // ── Success banner ────────────────────────────────────────────
            if done {
                div { class: "alert success", style: "border-radius:0;border-left:none;border-right:none;border-top:none;",
                    span { style: "font-weight:600;", "✓ Import complete" }
                    span { " — " }
                    span { "{total_rows} rows across {table_count} tables" }
                    if progress.total_anomalies > 0 {
                        span { style: "margin-left:8px;", "· " }
                        span { class: "badge warn", "{progress.total_anomalies} anomalies" }
                        if let Some(ref dir) = anomaly_dir_label {
                            span { style: "margin-left:6px;font-family:'JetBrains Mono',monospace;font-size:var(--fs-xs);color:inherit;",
                                "→ {dir}"
                            }
                        }
                    }
                    if progress.constraint_warning_count > 0 {
                        span { style: "margin-left:8px;", "· " }
                        span { class: "badge warn", "⚠ {progress.constraint_warning_count} FK warnings" }
                    }
                }
            }

            // ── Split 60 / 40 ─────────────────────────────────────────────
            div { class: "split-60-40 grow",

                // ── Left pane — import log ────────────────────────────────
                div { class: "pane",

                    div { class: "pane-head",
                        span { class: "ttl",
                            span { style: "font-size:var(--fs-xs);font-weight:600;color:var(--fg-3);text-transform:uppercase;letter-spacing:.06em;",
                                "Import log"
                            }
                            span { class: "meta", "{progress.log_lines.len()} lines" }
                        }
                    }

                    div { class: "pane-body no-pad",
                        div {
                            class: "log",
                            style: "border:none;border-radius:0;padding:10px 14px;height:100%;overflow-y:auto;line-height:1.5;",
                            for line in progress.log_lines.iter().skip(progress.log_lines.len().saturating_sub(50)) {
                                {
                                    let is_err  = line.to_lowercase().contains("error");
                                    let is_warn = !is_err && (line.contains("Anomaly") || line.contains("WARNING") || line.contains("Warning") || line.contains('⚠'));
                                    let is_ok   = !is_err && !is_warn && (line.contains("complete") || line.contains("Done") || line.contains("flushed"));
                                    let cls = if is_err { "err" } else if is_warn { "warn" } else if is_ok { "ok" } else { "" };
                                    let l = line.clone();
                                    rsx! { div { key: "{l}", class: "{cls}", "{l}" } }
                                }
                            }
                            if !done {
                                div { style: "color:var(--success);", "▌" }
                            }
                        }
                    }
                }

                // ── Right pane — per-table rows ───────────────────────────
                div { class: "pane",

                    div { class: "pane-head",
                        span { class: "ttl",
                            span { style: "font-size:var(--fs-xs);font-weight:600;color:var(--fg-3);text-transform:uppercase;letter-spacing:.06em;",
                                "Per-table rows"
                            }
                            if total_rows > 0 {
                                span { class: "meta", "{total_rows} total" }
                            }
                        }
                    }

                    div { class: "pane-body no-pad",
                        if table_rows.is_empty() {
                            div { style: "padding:16px;",
                                span { style: "font-size:var(--fs-xs);color:var(--fg-4);", "Waiting for first flush…" }
                            }
                        } else {
                            table { class: "t", style: "width:100%;",
                                tbody {
                                    for (tname, count) in table_rows.iter() {
                                        tr {
                                            key: "{tname}",
                                            td { style: "font-family:'JetBrains Mono',monospace;font-size:var(--fs-xs);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:0;width:100%;",
                                                "{tname}"
                                            }
                                            td { style: "font-family:'JetBrains Mono',monospace;font-size:var(--fs-xs);color:var(--acc);font-weight:600;white-space:nowrap;text-align:right;",
                                                "{count}"
                                            }
                                        }
                                    }
                                    if hidden_tables > 0 {
                                        tr {
                                            td { colspan: "2", style: "font-size:var(--fs-xs);color:var(--fg-4);padding:4px 0;",
                                                "+ {hidden_tables} autres tables…"
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // ── Bottom bar — double progress + actions ────────────────────
            div { style: "padding:10px 20px 14px;background:var(--bg-1);border-top:1px solid var(--bd);flex-shrink:0;",

                div { style: "display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:10px;",
                    ProgressBar {
                        pct: pct_0,
                        done: progress.ddl_complete,
                        label: label_0,
                        phase: "0 · Tables".to_string(),
                    }
                    ProgressBar {
                        pct: pct_a,
                        done: streaming_done,
                        label: label_a,
                        phase: "A · Streaming".to_string(),
                    }
                    ProgressBar {
                        pct: pct_b,
                        done,
                        label: label_b,
                        phase: "B · Inserting".to_string(),
                    }
                    ProgressBar {
                        pct: pct_d,
                        done: progress.constraints_complete,
                        label: label_d,
                        phase: "D · Constraints".to_string(),
                    }
                }

                // Actions row
                div { class: "row", style: "justify-content:flex-end;",
                    div { class: "row gap-md",
                        if done {
                            button {
                                class: "btn primary",
                                onclick: move |_| { state.write().cancel(); },
                                "New Import"
                            }
                        } else {
                            button {
                                class: "btn ghost",
                                onclick: move |_| {
                                    // Graceful stop: send cancel command to the worker subprocess,
                                    // then hard-kill it and reset state.
                                    import_task.send(ImportMsg::Cancel);
                                    state.write().cancel_import();
                                },
                                "Cancel"
                            }
                        }
                    }
                }
            }
        }
    }
}
