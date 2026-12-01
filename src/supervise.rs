//! Supervision of the background tasks: a panic in a job or a loop is logged and the task is
//! started again (with a backoff), instead of silently ending it while `/actuator/health`
//! keeps answering UP.
//!
//! Unlike payment-service-rs's `forever`, a supervised task that returns normally is done and
//! not started again: the stock ledger import ends once the ledger is ready. Scheduled jobs
//! (`every` in the crate root) keep their fixed delay after a panic, as a failed Spring
//! `@Scheduled` run does.

use std::any::Any;
use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

pub const FIRST_BACKOFF: Duration = Duration::from_secs(1);
pub const MAX_BACKOFF: Duration = Duration::from_mins(1);
/// A task that ran this long before it failed starts again from [`FIRST_BACKOFF`].
const HEALTHY_RUN: Duration = Duration::from_mins(1);

/// Doubling backoff for consecutive failures.
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
    next: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            next: FIRST_BACKOFF,
        }
    }
}

impl Backoff {
    /// The delay before the next restart; each call doubles the following one up to the cap.
    pub fn next_delay(&mut self) -> Duration {
        let delay = self.next;
        self.next = self.next.saturating_mul(2).min(MAX_BACKOFF);
        delay
    }

    pub fn reset(&mut self) {
        self.next = FIRST_BACKOFF;
    }
}

/// The message of a panic payload (`panic!("...")` and `panic!("{x}")` both carry one).
#[must_use]
pub fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// Runs `future` as a task of its own; `false` (logged) when it panicked.
pub async fn catch<Fut>(name: &str, future: Fut) -> bool
where
    Fut: Future<Output = ()> + Send + 'static,
{
    match tokio::spawn(future).await {
        Ok(()) => true,
        Err(error) if error.is_panic() => {
            let payload = error.into_panic();
            tracing::error!(
                "Background task {name} panicked: {}",
                panic_message(payload.as_ref())
            );
            false
        }
        Err(_) => {
            tracing::debug!("Background task {name} was cancelled");
            true
        }
    }
}

/// Spawns the task `start` makes and starts it again whenever it panics, waiting 1 s, doubling
/// up to 1 min, and back to 1 s after a run of at least 1 min. A task that returns normally is
/// done.
pub fn supervise<F, Fut>(name: &'static str, start: F)
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let mut backoff = Backoff::default();
        loop {
            let started = Instant::now();
            if catch(name, start()).await {
                return;
            }
            if started.elapsed() >= HEALTHY_RUN {
                backoff.reset();
            }
            let delay = backoff.next_delay();
            tracing::warn!("Restarting background task {name} in {} s", delay.as_secs());
            tokio::time::sleep(delay).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test(start_paused = true)]
    async fn a_panicking_task_is_started_again() {
        let starts = Arc::new(AtomicUsize::new(0));
        let counter = starts.clone();
        supervise("test", move || {
            let counter = counter.clone();
            async move {
                assert!(counter.fetch_add(1, Ordering::SeqCst) >= 2, "boom");
            }
        });
        // First start, a panic, 1 s, second start, a panic, 2 s, third start.
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        assert_eq!(starts.load(Ordering::SeqCst), 2);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(starts.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn the_backoff_doubles_up_to_the_cap_and_resets() {
        let mut backoff = Backoff::default();
        let delays: Vec<u64> = (0..8).map(|_| backoff.next_delay().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
        backoff.reset();
        assert_eq!(backoff.next_delay(), FIRST_BACKOFF);
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_that_ran_healthily_for_a_minute_restarts_after_one_second() {
        let starts = Arc::new(AtomicUsize::new(0));
        let counter = starts.clone();
        supervise("test", move || {
            let counter = counter.clone();
            async move {
                // Fails fast four times (1 + 2 + 4 + 8 s of backoff), then runs for a minute
                // before failing, then fails fast again.
                let start = counter.fetch_add(1, Ordering::SeqCst);
                if start == 4 {
                    tokio::time::sleep(HEALTHY_RUN).await;
                }
                panic!("start {start}");
            }
        });
        // Starts at 0, 1, 3, 7 and 15 s; the fifth runs until 75 s and fails.
        tokio::time::sleep(Duration::from_millis(75_500)).await;
        assert_eq!(starts.load(Ordering::SeqCst), 5);
        // Back to a 1 s backoff (not 16 s): the sixth start comes at 76 s.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(starts.load(Ordering::SeqCst), 6);
    }

    #[tokio::test]
    async fn a_panic_is_reported_with_its_message() {
        assert!(!catch("test", async { panic!("broken {}", 42) }).await);
        assert!(catch("test", async {}).await);
        let payload: Box<dyn Any + Send> = Box::new(String::from("text"));
        assert_eq!(panic_message(payload.as_ref()), "text");
    }

    #[test]
    fn panic_messages_come_from_str_and_string_payloads() {
        let text: Box<dyn Any + Send> = Box::new("static");
        assert_eq!(panic_message(text.as_ref()), "static");
        let owned: Box<dyn Any + Send> = Box::new(String::from("formatted 7"));
        assert_eq!(panic_message(owned.as_ref()), "formatted 7");
        let other: Box<dyn Any + Send> = Box::new(42_u8);
        assert_eq!(panic_message(other.as_ref()), "non-string panic payload");
    }

    #[test]
    fn the_first_delays_are_one_two_four_seconds() {
        let mut backoff = Backoff::default();
        let delays: Vec<u64> = (0..8).map(|_| backoff.next_delay().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
    }
}
