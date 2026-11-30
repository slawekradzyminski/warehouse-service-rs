//! Supervision of the background tasks: a panic in a job or a loop is logged and the task is
//! started again (with a backoff), instead of silently ending it while `/actuator/health`
//! keeps answering UP.

use std::any::Any;
use std::future::Future;
use std::time::{Duration, Instant};

const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_mins(1);
/// A task that ran this long before it failed starts again from the first backoff.
const HEALTHY_RUN: Duration = Duration::from_mins(5);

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
/// up to 1 min. A task that returns normally is done.
pub fn supervise<F, Fut>(name: &'static str, start: F)
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let mut backoff = FIRST_BACKOFF;
        loop {
            let started = Instant::now();
            if catch(name, start()).await {
                return;
            }
            if started.elapsed() >= HEALTHY_RUN {
                backoff = FIRST_BACKOFF;
            }
            tracing::warn!(
                "Restarting background task {name} in {} s",
                backoff.as_secs()
            );
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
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

    #[tokio::test]
    async fn a_panic_is_reported_with_its_message() {
        assert!(!catch("test", async { panic!("broken {}", 42) }).await);
        assert!(catch("test", async {}).await);
        let payload: Box<dyn Any + Send> = Box::new(String::from("text"));
        assert_eq!(panic_message(payload.as_ref()), "text");
    }
}
