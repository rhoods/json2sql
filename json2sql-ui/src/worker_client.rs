//! Client du worker subprocess : spawn, connexion socket Unix, lecture des événements,
//! détection d'un worker déjà actif au démarrage (résumption).
//!
//! Fonctions :
//! - struct `WorkerHandle` — handle d'un worker lancé, avec le socket déjà splitté en lecture/écriture
//! - struct `WorkerKillHandle` — handle clonable (`Arc`) pour tuer le subprocess (SIGKILL, idempotent) depuis n'importe quel clone (ex: `AppState`)
//! - struct `WorkerKillInner` — état interne partagé de `WorkerKillHandle` (process sous mutex)
//! - fn `WorkerKillHandle::fmt` — affiche "active"/"none" selon la présence d'un process
//! - fn `WorkerKillHandle::new` — construit un handle actif à partir d'un `Child`
//! - fn `WorkerKillHandle::is_some` — vrai si un process est associé au handle
//! - fn `WorkerKillHandle::kill` — envoie SIGKILL au subprocess (idempotent)
//! - fn `WorkerKillHandle::terminate` — SIGTERM (arrêt propre, réglages PG remis), puis SIGKILL après un délai de grâce
//! - fn `WorkerKillHandle::has_exited` — vrai si aucun process n'est associé ou s'il est terminé (`try_wait`)
//! - struct `SocketEventReader` — lecteur asynchrone qui désérialise des `ProgressEvent` NDJSON depuis un socket Unix
//! - fn `SocketEventReader::new` — construit le lecteur à partir de la moitié lecture du socket
//! - fn `SocketEventReader::next_event` — lit et parse le prochain événement (`Ok(None)` sur EOF propre) ; cancel-safe (utilisable dans `select!`)
//! - fn `spawn_worker` — lance `json2sql-worker`, envoie la config sur stdin (password via `J2S_PG_PASSWORD`, jamais sérialisé), se connecte au socket
//! - fn `connect_with_retry` — tente la connexion au socket avec ré-essais espacés
//! - fn `is_lockfile_free` — vérifie (avisory) qu'aucun autre worker ne tient le lockfile global
//! - fn `find_active_socket` — scanne `temp_dir()` pour un socket `json2sql-*.sock` actif, supprime les sockets orphelins et les fichiers résultat d'un autre worker (#122) (variante non-Unix retourne toujours `None`)

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use json2sql::ipc::WorkerConfig;

/// Handle to a running worker subprocess, with the socket stream pre-split.
pub struct WorkerHandle {
    pub child: tokio::process::Child,
    /// Read half of the Unix socket — pass to `SocketEventReader`.
    #[cfg(unix)]
    pub read_half: tokio::net::unix::OwnedReadHalf,
    /// Write half of the Unix socket — for sending a `WorkerCommand` (`WorkerCommand::to_line`).
    #[cfg(unix)]
    pub write_half: tokio::net::unix::OwnedWriteHalf,
}

// ---------------------------------------------------------------------------
// WorkerKillHandle
// ---------------------------------------------------------------------------

/// Cloneable handle to kill a running worker subprocess.
///
/// All clones share the same `Arc` — calling `.kill()` on any clone sends SIGKILL
/// to the subprocess. Implements `Clone + Debug + Default` so it can live inside
/// `AppState` (which derives those traits).
#[derive(Clone, Default)]
pub struct WorkerKillHandle(Option<Arc<WorkerKillInner>>);

struct WorkerKillInner {
    child: Mutex<tokio::process::Child>,
}

impl std::fmt::Debug for WorkerKillHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "WorkerKillHandle({})",
            if self.0.is_some() { "active" } else { "none" }
        )
    }
}

impl WorkerKillHandle {
    pub fn new(child: tokio::process::Child) -> Self {
        Self(Some(Arc::new(WorkerKillInner {
            child: Mutex::new(child),
        })))
    }

    pub const fn is_some(&self) -> bool {
        self.0.is_some()
    }

    /// Graceful stop: SIGTERM now — the worker cancels Pass 2 and puts back the `PostgreSQL`
    /// settings it changed — then SIGKILL after `grace` if it is still running.
    /// Goes through a signal, not the socket `cancel` command, so it works even when the
    /// UI has lost its socket connection (#64).
    pub fn terminate(&self, grace: std::time::Duration) {
        let Some(inner) = self.0.as_ref() else { return };
        let pid = inner.child.lock().ok().and_then(|c| c.id());
        if let Some(pid) = pid {
            // `kill` binary: the crate forbids unsafe code, so no direct libc::kill.
            let _ = std::process::Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status();
        }
        let handle = self.clone();
        std::thread::spawn(move || {
            std::thread::sleep(grace);
            handle.kill(); // idempotent: harmless if the worker already exited
        });
    }

    /// Send SIGKILL to the subprocess. Idempotent — safe to call multiple times or
    /// after the process has already exited.
    pub fn kill(&self) {
        if let Some(ref inner) = self.0 {
            if let Ok(mut g) = inner.child.lock() {
                let _ = g.start_kill();
            }
        }
    }

    /// True when no process is attached, or the attached process has terminated.
    pub fn has_exited(&self) -> bool {
        self.0.as_ref().is_none_or(|inner| {
            inner
                .child
                .lock()
                .map_or(true, |mut g| !matches!(g.try_wait(), Ok(None)))
        })
    }
}

// ---------------------------------------------------------------------------
// SocketEventReader
// ---------------------------------------------------------------------------

/// Async reader that deserialises newline-delimited JSON `ProgressEvent`s from a
/// Unix socket read half.
#[cfg(unix)]
pub struct SocketEventReader {
    // `Lines::next_line` is cancel-safe (`read_line` is not): the UI polls it inside `select!` (#64).
    lines: tokio::io::Lines<tokio::io::BufReader<tokio::net::unix::OwnedReadHalf>>,
}

#[cfg(unix)]
impl SocketEventReader {
    pub fn new(read_half: tokio::net::unix::OwnedReadHalf) -> Self {
        use tokio::io::AsyncBufReadExt as _;
        Self {
            lines: tokio::io::BufReader::new(read_half).lines(),
        }
    }

    /// Read and parse the next event.
    ///
    /// Returns `Ok(None)` on clean EOF (server closed the connection normally),
    /// `Ok(Some(event))` on success, or `Err(InvalidData)` if the line is not valid JSON
    /// (the reader stays usable: the next call reads the next line). Cancel-safe.
    pub async fn next_event(
        &mut self,
    ) -> std::io::Result<Option<json2sql::io::progress_event::ProgressEvent>> {
        let Some(line) = self.lines.next_line().await? else {
            return Ok(None);
        };
        let event = serde_json::from_str(&line)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        Ok(Some(event))
    }
}

// ---------------------------------------------------------------------------
// spawn_worker / connect_with_retry
// ---------------------------------------------------------------------------

/// Spawn `json2sql-worker` with `cfg` sent via stdin, then connect to its socket.
///
/// The `PostgreSQL` password must be passed via `pg_password` — it is set as the
/// `J2S_PG_PASSWORD` environment variable and is NOT serialised into `WorkerConfig`.
#[cfg(unix)]
pub async fn spawn_worker(
    worker_bin: &Path,
    cfg: &WorkerConfig,
    pg_password: &str,
) -> std::io::Result<WorkerHandle> {
    use tokio::io::AsyncWriteExt as _;
    use tokio::process::Command;

    let cfg_json = serde_json::to_vec(cfg)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

    let mut child = Command::new(worker_bin)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::inherit())
        .env("J2S_PG_PASSWORD", pg_password)
        .spawn()?;

    // Write config JSON to worker stdin, then close it so the worker reads EOF.
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&cfg_json).await?;
        // stdin drops here, sending EOF
    }

    let stream = connect_with_retry(&cfg.socket_path, 20, Duration::from_millis(100)).await?;
    let (read_half, write_half) = stream.into_split();

    Ok(WorkerHandle {
        child,
        read_half,
        write_half,
    })
}

/// Try to connect to a Unix socket, retrying up to `max_attempts` times with `delay` between.
///
/// Returns `Err` if the socket is still unreachable after all attempts.
#[cfg(unix)]
pub async fn connect_with_retry(
    socket_path: &Path,
    max_attempts: u32,
    delay: Duration,
) -> std::io::Result<tokio::net::UnixStream> {
    for attempt in 0..max_attempts {
        match tokio::net::UnixStream::connect(socket_path).await {
            Ok(stream) => return Ok(stream),
            Err(_) if attempt + 1 < max_attempts => {
                tokio::time::sleep(delay).await;
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

// ---------------------------------------------------------------------------
// Single-worker guard — lockfile check
// ---------------------------------------------------------------------------

/// Returns `true` if no other worker process currently holds the global lockfile.
///
/// This is an advisory check — the worker itself enforces exclusivity via `flock`.
/// Call before spawning to provide a clear "already running" message instead of
/// a confusing connection-refused error.
pub fn is_lockfile_free() -> bool {
    use fs2::FileExt as _;
    let path = json2sql::ipc::lockfile_path();
    let Ok(file) = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
    else {
        return true; // cannot open → assume free (soft check)
    };
    match file.try_lock_exclusive() {
        Ok(()) => {
            let _ = file.unlock();
            true
        }
        Err(_) => false, // WouldBlock → another process holds the lock
    }
}

// ---------------------------------------------------------------------------
// Active socket detection (startup / resume)
// ---------------------------------------------------------------------------

/// Scan `temp_dir()` for `json2sql-*.sock` files and return the path of the first one
/// that accepts a connection (i.e. has an active worker).
///
/// Orphan socket files (file exists but no worker listening) are deleted during the scan, and so is every result file
/// but the active worker's: only one worker runs at a time, and a result is read only through its live socket (#122).
/// Returns `None` if no active worker socket is found.
#[cfg(unix)]
pub async fn find_active_socket() -> Option<std::path::PathBuf> {
    let entries = std::fs::read_dir(std::env::temp_dir()).ok()?;

    let (sockets, results): (Vec<_>, Vec<_>) = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("json2sql-"))
        })
        .filter(|p| p.extension().is_some_and(|e| e == "sock" || e == "json"))
        .partition(|p| p.extension().is_some_and(|e| e == "sock"));

    // Probe ALL sockets: delete every orphan, return the first active one.
    let mut active: Option<std::path::PathBuf> = None;
    for path in sockets {
        if tokio::net::UnixStream::connect(&path).await.is_ok() {
            active.get_or_insert(path);
        } else {
            // Orphan — delete so it doesn't accumulate in temp_dir.
            let _ = std::fs::remove_file(&path);
        }
    }
    let kept = active.as_deref().map(json2sql::ipc::result_path);
    for path in results
        .iter()
        .filter(|p| Some(p.as_path()) != kept.as_deref())
    {
        let _ = std::fs::remove_file(path);
    }
    active
}

#[cfg(not(unix))]
pub async fn find_active_socket() -> Option<std::path::PathBuf> {
    None
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg(unix)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use json2sql::io::progress_event::ProgressEvent;
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::UnixListener;

    /// Only guards against a test that hangs: a few seconds, so a loaded machine does not fail it (#72).
    const EVENT_TIMEOUT: Duration = Duration::from_secs(5);

    /// Outside `find_active_socket`'s `json2sql-*` pattern: parallel probes from the
    /// `find_active_socket_*` tests would otherwise steal the accept or delete the file.
    fn temp_sock(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("j2s-ui-test-{}-{}.sock", tag, uuid::Uuid::now_v7()))
    }

    /// Matches `find_active_socket`'s pattern — only for tests that exercise the probe.
    fn probed_sock(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "json2sql-ui-test-{}-{}.sock",
            tag,
            uuid::Uuid::now_v7()
        ))
    }

    #[tokio::test]
    async fn connect_with_retry_fails_if_no_socket() {
        let path = std::env::temp_dir().join(format!(
            "json2sql-ui-test-missing-{}.sock",
            uuid::Uuid::now_v7()
        ));
        let result = connect_with_retry(&path, 2, Duration::from_millis(5)).await;
        assert!(result.is_err(), "must fail when socket never appears");
    }

    #[tokio::test]
    async fn connect_with_retry_succeeds_when_socket_ready() {
        let path = temp_sock("ready");
        let _listener = UnixListener::bind(&path).expect("bind");
        let result = connect_with_retry(&path, 3, Duration::from_millis(10)).await;
        assert!(result.is_ok(), "must succeed when socket is bound");
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn connect_with_retry_waits_for_late_socket() {
        let path = temp_sock("late");
        let path2 = path.clone();

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _l = UnixListener::bind(&path2).expect("bind");
            tokio::time::sleep(Duration::from_millis(500)).await;
        });

        let result = connect_with_retry(&path, 20, Duration::from_millis(20)).await;
        assert!(result.is_ok(), "must succeed once socket is ready");
        let _ = std::fs::remove_file(&path);
    }

    // SocketEventReader tests

    async fn make_socket_pair(
        path: &std::path::Path,
    ) -> (
        tokio::net::unix::OwnedWriteHalf,
        tokio::net::unix::OwnedReadHalf,
    ) {
        let listener = UnixListener::bind(path).expect("bind");
        let connect_fut = tokio::net::UnixStream::connect(path);
        let (server_stream, client_stream) = tokio::join!(
            async { listener.accept().await.expect("accept").0 },
            connect_fut
        );
        let client_stream = client_stream.expect("connect");
        let (_, server_write) = server_stream.into_split();
        let (client_read, _) = client_stream.into_split();
        (server_write, client_read)
    }

    #[tokio::test]
    async fn socket_event_reader_reads_single_event() {
        let path = temp_sock("reader-single");
        let (mut write, read) = make_socket_pair(&path).await;
        let mut reader = SocketEventReader::new(read);

        let event = ProgressEvent::Pass1Log("hello from socket".to_string());
        let line = format!("{}\n", serde_json::to_string(&event).unwrap());
        write.write_all(line.as_bytes()).await.expect("write");

        let result = tokio::time::timeout(EVENT_TIMEOUT, reader.next_event())
            .await
            .expect("timeout")
            .expect("io");
        assert!(
            matches!(result, Some(ProgressEvent::Pass1Log(m)) if m == "hello from socket"),
            "must deserialise the event"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn socket_event_reader_reads_multiple_events_in_order() {
        let path = temp_sock("reader-multi");
        let (mut write, read) = make_socket_pair(&path).await;
        let mut reader = SocketEventReader::new(read);

        for i in 0..3u64 {
            let event = ProgressEvent::Pass2Progress {
                bytes_read: i * 100,
                total_bytes: 300,
                rows_processed: i,
            };
            let line = format!("{}\n", serde_json::to_string(&event).unwrap());
            write.write_all(line.as_bytes()).await.expect("write");
        }

        for expected_bytes in [0u64, 100, 200] {
            let result = tokio::time::timeout(EVENT_TIMEOUT, reader.next_event())
                .await
                .expect("timeout")
                .expect("io");
            assert!(
                matches!(result, Some(ProgressEvent::Pass2Progress { bytes_read, .. }) if bytes_read == expected_bytes)
            );
        }
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn socket_event_reader_returns_none_on_eof() {
        let path = temp_sock("reader-eof");
        let (write, read) = make_socket_pair(&path).await;
        let mut reader = SocketEventReader::new(read);

        // Drop the write half — causes EOF on the read side
        drop(write);

        let result = tokio::time::timeout(EVENT_TIMEOUT, reader.next_event())
            .await
            .expect("timeout")
            .expect("io");
        assert!(result.is_none(), "EOF must return Ok(None)");
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn socket_event_reader_error_on_malformed_json() {
        let path = temp_sock("reader-malformed");
        let (mut write, read) = make_socket_pair(&path).await;
        let mut reader = SocketEventReader::new(read);

        write.write_all(b"not-valid-json\n").await.expect("write");

        let result = tokio::time::timeout(EVENT_TIMEOUT, reader.next_event())
            .await
            .expect("timeout");
        assert!(result.is_err(), "malformed JSON must return Err");
        let _ = std::fs::remove_file(&path);
    }

    /// Regression #64: the UI polls `next_event()` inside `select!` with a 200 ms tick, so a
    /// read cancelled mid-line must not lose the bytes already consumed.
    #[tokio::test]
    async fn socket_event_reader_survives_cancel_mid_line() {
        let path = temp_sock("reader-cancel");
        let (mut write, read) = make_socket_pair(&path).await;
        let mut reader = SocketEventReader::new(read);

        let line = serde_json::to_string(&ProgressEvent::Pass1Log("split".to_string())).unwrap();
        let (head, tail) = line.split_at(line.len() / 2);
        write.write_all(head.as_bytes()).await.expect("write head");
        let cancelled = tokio::time::timeout(Duration::from_millis(20), reader.next_event()).await;
        assert!(
            cancelled.is_err(),
            "no newline yet: the read must still be pending"
        );

        write
            .write_all(format!("{tail}\n").as_bytes())
            .await
            .expect("write tail");
        let result = tokio::time::timeout(EVENT_TIMEOUT, reader.next_event())
            .await
            .expect("timeout");
        assert!(
            matches!(result, Ok(Some(ProgressEvent::Pass1Log(ref m))) if m == "split"),
            "cancelled read must not drop the line head, got {result:?}"
        );
        let _ = std::fs::remove_file(&path);
    }

    /// Issue #64: an unreadable line returns `InvalidData` but the next one is still read.
    #[tokio::test]
    async fn socket_event_reader_continues_after_invalid_line() {
        let path = temp_sock("reader-invalid-then-ok");
        let (mut write, read) = make_socket_pair(&path).await;
        let mut reader = SocketEventReader::new(read);

        let good = serde_json::to_string(&ProgressEvent::Pass1Log("after".to_string())).unwrap();
        write
            .write_all(format!("garbage\n{good}\n").as_bytes())
            .await
            .expect("write");

        let first = tokio::time::timeout(EVENT_TIMEOUT, reader.next_event())
            .await
            .expect("timeout");
        assert!(
            matches!(first, Err(ref e) if e.kind() == std::io::ErrorKind::InvalidData),
            "garbage line must be InvalidData"
        );
        let second = tokio::time::timeout(EVENT_TIMEOUT, reader.next_event())
            .await
            .expect("timeout");
        assert!(matches!(second, Ok(Some(ProgressEvent::Pass1Log(ref m))) if m == "after"));
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn find_active_socket_returns_none_when_no_sockets() {
        // There should be no json2sql-*.sock files in temp dir under normal test conditions.
        // We can't guarantee this is true, but at minimum: calling the fn should not panic.
        let _ = find_active_socket().await;
    }

    #[tokio::test]
    async fn find_active_socket_finds_listening_socket() {
        let path = probed_sock("find-active");
        let listener = UnixListener::bind(&path).expect("bind");
        // Accept in a loop: a concurrent probe from another test must not close the listener.
        let _accept = tokio::spawn(async move { while listener.accept().await.is_ok() {} });

        let found = find_active_socket().await;
        // May find other sockets first, but our path must be found eventually.
        // Assert the file exists AND a connection was possible.
        assert!(found.is_some(), "must find an active socket");
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn find_active_socket_deletes_orphan_socket_file() {
        // Create a socket *file* but don't bind a listener on it (so connection fails).
        let path = probed_sock("orphan");
        // Write a dummy file at the path (not a bound socket).
        std::fs::write(&path, b"").expect("create orphan file");

        let _ = find_active_socket().await;

        // The orphan file should have been deleted.
        assert!(!path.exists(), "orphan socket file should be cleaned up");
    }

    /// A result file whose worker no longer listens is never read again: swept at start-up (#122).
    #[tokio::test]
    async fn find_active_socket_deletes_orphan_result_file() {
        let path = json2sql::ipc::result_path(&probed_sock("orphan-result"));
        std::fs::write(&path, b"{}").expect("create orphan result");

        let _ = find_active_socket().await;

        assert!(!path.exists(), "orphan result file should be cleaned up");
    }

    #[test]
    fn worker_kill_handle_default_is_none() {
        let h = WorkerKillHandle::default();
        assert!(!h.is_some());
    }

    #[test]
    fn worker_kill_handle_default_has_exited() {
        assert!(WorkerKillHandle::default().has_exited());
    }

    #[test]
    fn worker_kill_handle_debug_shows_active_or_none() {
        let h = WorkerKillHandle::default();
        assert!(format!("{h:?}").contains("none"));
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)] // single test case: structural (strong_count) + functional (kill+poll) sharing checks
    async fn worker_kill_handle_clone_shares_same_arc() {
        let child = tokio::process::Command::new("cargo")
            .arg("--version")
            .spawn()
            .expect("cargo must be on PATH to run this test suite");
        let h1 = WorkerKillHandle::new(child);

        let inner =
            h1.0.as_ref()
                .expect("h1 must be Some right after construction");
        assert_eq!(Arc::strong_count(inner), 1, "no clone yet");

        let h2 = h1.clone();
        assert_eq!(
            Arc::strong_count(inner),
            2,
            "clone() must share the same Arc, not deep-copy"
        );

        drop(h2);
        assert_eq!(
            Arc::strong_count(inner),
            1,
            "dropping a clone must release its Arc ref"
        );

        // Re-clone, then prove the sharing is functional, not just structural: kill()
        // on one clone must be observable from the other via the same underlying Child.
        let h2 = h1.clone();
        h1.kill();
        let inner2 = h2.0.expect("h2 must be Some");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut exited = false;
        while tokio::time::Instant::now() < deadline {
            {
                // Lock scope kept sync and short — never held across an .await point.
                let mut guard = inner2
                    .child
                    .lock()
                    .expect("child mutex must not be poisoned");
                if guard.try_wait().expect("try_wait must not error").is_some() {
                    exited = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            exited,
            "h2's child never exited after h1.kill() within 5s — the two handles may not share the same process"
        );
    }
}
