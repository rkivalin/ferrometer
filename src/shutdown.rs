//! Process-wide shutdown request. systemd stops a service with SIGTERM (the
//! default `KillSignal`) and a foreground run ends with Ctrl-C (SIGINT);
//! both ask for the same graceful stop.

use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

/// Receiving half of the shutdown request, one clone per task that has to
/// stop. The request is latched: a task that only starts waiting after the
/// signal arrived still sees it, which a signal listener per task would not
/// guarantee.
#[derive(Clone)]
pub struct Shutdown(watch::Receiver<bool>);

/// Sending half: requests shutdown on every [`Shutdown`] of the same channel.
pub struct Trigger(watch::Sender<bool>);

pub fn channel() -> (Trigger, Shutdown) {
    let (tx, rx) = watch::channel(false);
    (Trigger(tx), Shutdown(rx))
}

impl Trigger {
    pub fn trigger(&self) {
        self.0.send_replace(true);
    }
}

impl Shutdown {
    /// Request shutdown on the first SIGINT or SIGTERM. The handlers are in
    /// place when this returns, so from then on neither signal kills the
    /// process outright. Must be called from within the runtime.
    pub fn on_signals() -> std::io::Result<Self> {
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let (trigger, shutdown) = channel();
        tokio::spawn(async move {
            let name = tokio::select! {
                _ = interrupt.recv() => "SIGINT",
                _ = terminate.recv() => "SIGTERM",
            };
            tracing::info!(signal = name, "received shutdown signal");
            trigger.trigger();
        });
        Ok(shutdown)
    }

    /// Resolves once shutdown has been requested, at once if it already was.
    pub async fn requested(mut self) {
        if self.0.wait_for(|requested| *requested).await.is_err() {
            // The trigger is gone without having fired, so the request can
            // never come.
            std::future::pending::<()>().await;
        }
    }
}

/// Asserts that what `run` makes ends on a request to stop that another task
/// of the same thread makes. It runs on a thread of its own, so that one that
/// never gives way to the other tasks fails the test rather than hanging it.
#[cfg(test)]
pub fn assert_leaves_room_to_stop<F>(run: impl FnOnce(Shutdown) -> F + Send + 'static)
where
    F: Future<Output = crate::error::Result<()>>,
{
    use std::time::Duration;

    let (done, ended) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let (trigger, shutdown) = channel();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                trigger.trigger();
            });
            run(shutdown).await.unwrap();
        });
        done.send(()).unwrap();
    });
    ended
        .recv_timeout(Duration::from_secs(10))
        .expect("it doesn't stop: it starves the task that asks it to");
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn is_pending(shutdown: Shutdown) -> bool {
        tokio::time::timeout(Duration::from_millis(20), shutdown.requested())
            .await
            .is_err()
    }

    #[tokio::test]
    async fn request_reaches_every_clone_including_late_waiters() {
        let (trigger, shutdown) = channel();
        assert!(is_pending(shutdown.clone()).await);

        let waiting = tokio::spawn(shutdown.clone().requested());
        tokio::task::yield_now().await;
        trigger.trigger();
        waiting.await.unwrap();

        // Latched: still visible to a clone that starts waiting only now,
        // even with the trigger gone.
        drop(trigger);
        shutdown.clone().requested().await;
        shutdown.requested().await;
    }

    #[tokio::test]
    async fn dropped_trigger_is_not_a_request() {
        let (trigger, shutdown) = channel();
        drop(trigger);
        assert!(is_pending(shutdown).await);
    }
}
