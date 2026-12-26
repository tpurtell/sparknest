//! nest-raft logs heartbeat failure and recovery per peer. Suppress only
//! the duplicate per-attempt warning from OpenRaft 0.10.0-alpha.35.
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

pub(super) struct Transitions;

struct Duplicate(bool);

impl Visit for Duplicate {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let message = format!("{value:?}");
            self.0 = message.starts_with("HeartbeatWorker(id=")
                && message.contains(") failed to send a heartbeat: ");
        }
    }
}

impl<S: Subscriber> Layer<S> for Transitions {
    fn event_enabled(&self, event: &Event<'_>, _: Context<'_, S>) -> bool {
        let meta = event.metadata();
        if meta.target() != "openraft::core::heartbeat::worker" || *meta.level() != Level::WARN {
            return true;
        }
        let mut duplicate = Duplicate(false);
        event.record(&mut duplicate);
        !duplicate.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::prelude::*;

    #[test]
    fn other_raft_warnings_still_reach_the_log() {
        const TARGET: &str = "openraft::core::heartbeat::worker";
        let log = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::registry()
            .with(Transitions)
            .with(tracing_subscriber::fmt::layer().with_writer(log.reopen().unwrap()));
        tracing::subscriber::with_default(subscriber, || {
            let worker = "HeartbeatWorker(id=1, target=3)";
            tracing::warn!(target: TARGET, "{} failed to send a heartbeat: {:?}", worker, "timeout");
            tracing::warn!(target: TARGET, "{} heartbeat stream returned no response", worker);
            tracing::warn!(target: "openraft::other", "{} failed to send a heartbeat: different", worker);
        });
        let text = std::fs::read_to_string(log.path()).unwrap();
        assert_eq!(text.lines().count(), 2, "{text}");
        assert!(text.contains("no response") && text.contains("different"));
    }
}
