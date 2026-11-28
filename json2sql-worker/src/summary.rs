//! État en mémoire d'un import en cours — historique d'événements + notification des connexions.
//!
//! Une nouvelle connexion socket reçoit l'historique complet (snapshot) puis attend les
//! événements incrémentaux via `Notify`, évitant les races snapshot/delta d'un broadcast channel.
//!
//! Fonctions :
//! - struct `ImportSummary` — état en mémoire d'un import (historique + notification des connexions).
//! - fn `ImportSummary::new` — crée un résumé vide.
//! - fn `ImportSummary::push` — ajoute un événement, marque `done` sur `Pass2Done`, réveille toutes les connexions (#121).
//! - fn `ImportSummary::snapshot` — tous les événements accumulés.
//! - fn `ImportSummary::len` — nombre d'événements accumulés.
//! - fn `ImportSummary::is_done` — statut de complétion.
//! - fn `ImportSummary::notifier` — clone du handle `Notify` pour qu'un connection handler attende.

use std::sync::Arc;

use json2sql::io::progress_event::ProgressEvent;

/// Shared in-memory state of an in-progress import.
///
/// New socket connections receive the full event history (snapshot), then wait
/// for incremental events via a `tokio::sync::Notify`. This avoids broadcast
/// channels and eliminates snapshot/delta race conditions.
pub struct ImportSummary {
    events: Vec<ProgressEvent>,
    done: bool,
    notify: Arc<tokio::sync::Notify>,
}

impl ImportSummary {
    pub fn new() -> Self {
        Self {
            events: Vec::new(),
            done: false,
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Append an event and wake any waiting connection handlers.
    pub fn push(&mut self, event: ProgressEvent) {
        if matches!(event, ProgressEvent::Pass2Done { .. }) {
            self.done = true;
        }
        self.events.push(event);
        // Every connection: each one created its `Notified` before reading again (#121).
        self.notify.notify_waiters();
    }

    /// All events accumulated since the worker started.
    pub fn snapshot(&self) -> &[ProgressEvent] {
        &self.events
    }

    /// Total events accumulated so far.
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// True once `Pass2Done` has been pushed.
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Returns a clone of the notify handle so connection handlers can await new events.
    pub fn notifier(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.notify)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn make_log(msg: &str) -> ProgressEvent {
        ProgressEvent::Pass1Log(msg.to_string())
    }

    #[test]
    fn new_summary_is_empty_and_not_done() {
        let s = ImportSummary::new();
        assert_eq!(s.len(), 0);
        assert!(s.snapshot().is_empty());
        assert!(!s.is_done());
    }

    #[test]
    fn push_appends_event_to_snapshot() {
        let mut s = ImportSummary::new();
        s.push(make_log("hello"));
        assert_eq!(s.len(), 1);
        assert!(matches!(&s.snapshot()[0], ProgressEvent::Pass1Log(m) if m == "hello"));
    }

    #[test]
    fn push_multiple_events_in_order() {
        let mut s = ImportSummary::new();
        s.push(make_log("first"));
        s.push(make_log("second"));
        s.push(ProgressEvent::DdlStart { table_count: 3 });
        assert_eq!(s.len(), 3);
        assert!(matches!(
            &s.snapshot()[2],
            ProgressEvent::DdlStart { table_count: 3 }
        ));
    }

    #[test]
    fn pass2done_marks_done() {
        let mut s = ImportSummary::new();
        s.push(make_log("before"));
        assert!(!s.is_done());
        s.push(ProgressEvent::Pass2Done {
            total_rows: 100,
            anomaly_count: 0,
            constraint_warning_count: 0,
            anomaly_dir: None,
        });
        assert!(s.is_done());
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn snapshot_after_done_contains_all_events() {
        let mut s = ImportSummary::new();
        for i in 0..5 {
            s.push(make_log(&format!("msg{i}")));
        }
        s.push(ProgressEvent::Pass2Done {
            total_rows: 5,
            anomaly_count: 0,
            constraint_warning_count: 0,
            anomaly_dir: None,
        });
        assert_eq!(s.snapshot().len(), 6);
        assert!(s.is_done());
    }

    /// Each connection waiting on the notifier is woken by one push, not only one of them (#121).
    #[tokio::test]
    async fn every_waiting_connection_is_woken_by_a_push() {
        let mut s = ImportSummary::new();
        let (n1, n2) = (s.notifier(), s.notifier());
        // As in `handle_connection`: each `Notified` is created before the push it waits for.
        let (w1, w2) = (n1.notified(), n2.notified());
        s.push(make_log("trigger"));
        tokio::time::timeout(std::time::Duration::from_millis(100), async {
            tokio::join!(w1, w2);
        })
        .await
        .expect("timeout — a waiting connection was not woken");
    }

    #[test]
    fn notifier_is_shared_clone() {
        let s = ImportSummary::new();
        let n1 = s.notifier();
        let n2 = s.notifier();
        // Both point to the same underlying Notify (same Arc target)
        assert!(Arc::ptr_eq(&n1, &n2));
    }
}
