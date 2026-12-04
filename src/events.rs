//! Commerce events from the backend's feed (`GET /internal/v1/events`), polled every five
//! seconds.
//!
//! `order.cancelled` cancels the order's `AWAITING_PICK` and PICKED parcels;
//! `stock.restore-requested` restores a cancelled order's stock (once per order).
//!
//! Each event is handled in its own transaction that locks this consumer's cursor row, skips
//! ids already in `processed_events`, applies the change, records the id and advances the
//! cursor. A poison event (one whose own content cannot be handled) is parked: written to
//! `parked_events` with the reason, recorded as processed and passed. Any other failure
//! (database, backend, or a bug) stops the run with the cursor unchanged, so the event is
//! retried on the next poll and nothing behind it is lost.

use opentelemetry::KeyValue;
use serde_json::Value;
use sqlx::PgConnection;

use crate::AppState;
use crate::backend::FeedEvent;
use crate::correlation;
use crate::dto::finish;
use crate::error::{ApiError, ApiResult, TxResult};
use crate::fulfilment::deferred::OrderGuard;
use crate::fulfilment::service as shipments;
use crate::stock::jobs::{self as stock, STOCK_RESTORE_REQUESTED};

/// This service's cursor row in `event_cursors`.
pub const CONSUMER: &str = "warehouse-service";
const ORDER_CANCELLED: &str = "order.cancelled";
const TYPES: [&str; 2] = [ORDER_CANCELLED, STOCK_RESTORE_REQUESTED];
const PAGE_SIZE: i32 = 100;
const MAX_PAGES_PER_RUN: usize = 10;

/// How a failure is treated (`EventFailures`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The event's own content cannot be handled: park it.
    Poison,
    /// Database, transaction or backend failure: keep the cursor and retry next run.
    Infrastructure,
    /// Neither (most likely a bug): keep the cursor and retry.
    Unexpected,
}

#[must_use]
pub fn classify(error: &ApiError) -> FailureKind {
    match error {
        ApiError::Integrity(_) | ApiError::IllegalArgument(_) => FailureKind::Poison,
        ApiError::Message { status, .. } | ApiError::Stock { status, .. }
            if status.is_client_error() =>
        {
            FailureKind::Poison
        }
        ApiError::Message { status, .. } | ApiError::Stock { status, .. }
            if status.is_server_error() =>
        {
            FailureKind::Infrastructure
        }
        ApiError::DatabaseUnavailable(_) | ApiError::Database(_) => FailureKind::Infrastructure,
        _ => FailureKind::Unexpected,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Handled,
    Seen,
    Parked,
    Stopped,
}

fn attributes(event: &FeedEvent) -> Vec<KeyValue> {
    vec![
        KeyValue::new("event.id", event.id_text()),
        KeyValue::new("event.type", event.kind().to_owned()),
        KeyValue::new("event.sequence", event.sequence.to_string()),
    ]
}

fn order_id(event: &FeedEvent) -> ApiResult<i64> {
    if let Some(order_id) = event.order_id {
        return Ok(order_id);
    }
    match event.data.get("orderId") {
        Some(Value::Number(number)) => number
            .as_i64()
            .or_else(|| {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "a fractional id is truncated towards zero"
                )]
                number.as_f64().map(|f| f as i64)
            })
            .ok_or_else(|| {
                ApiError::IllegalArgument(format!("Event {} has no orderId", event.id_text()))
            }),
        _ => Err(ApiError::IllegalArgument(format!(
            "Event {} has no orderId",
            event.id_text()
        ))),
    }
}

async fn handle(state: &AppState, conn: &mut PgConnection, event: &FeedEvent) -> ApiResult<()> {
    match event.kind() {
        ORDER_CANCELLED => {
            shipments::follow_order_cancellation(state, conn, order_id(event)?).await?;
        }
        STOCK_RESTORE_REQUESTED => {
            tracing::debug!(
                "Restore event {} applied by the stock ledger",
                event.id_text()
            );
        }
        other => tracing::debug!("Ignoring event {} of type {other}", event.id_text()),
    }
    Ok(())
}

/// The guard of the order an `order.cancelled` event changes, taken before its transaction so
/// it waits for a write of that order still calling the backend.
async fn guard_for(state: &AppState, event: &FeedEvent) -> Option<OrderGuard> {
    if event.kind() != ORDER_CANCELLED {
        return None;
    }
    let order_id = order_id(event).ok()?;
    Some(state.order_guards.lock(order_id).await)
}

async fn processed(conn: &mut PgConnection, event: &FeedEvent) -> ApiResult<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)")
            .bind(event.id)
            .fetch_one(conn)
            .await?,
    )
}

async fn mark_processed(
    state: &AppState,
    conn: &mut PgConnection,
    event: &FeedEvent,
) -> ApiResult<()> {
    sqlx::query("INSERT INTO processed_events (event_id, processed_at) VALUES ($1, $2)")
        .bind(event.id)
        .bind(state.clock.now())
        .execute(conn)
        .await?;
    Ok(())
}

/// Locks this consumer's cursor row and returns its sequence.
async fn lock_cursor(conn: &mut PgConnection) -> ApiResult<i64> {
    Ok(
        sqlx::query_scalar(
            "SELECT last_sequence FROM event_cursors WHERE consumer = $1 FOR UPDATE",
        )
        .bind(CONSUMER)
        .fetch_one(conn)
        .await?,
    )
}

/// Moves the locked cursor forward (never backwards).
async fn move_cursor(
    state: &AppState,
    conn: &mut PgConnection,
    current: i64,
    sequence: i64,
) -> ApiResult<()> {
    if sequence > current {
        sqlx::query(
            "UPDATE event_cursors SET last_sequence = $2, updated_at = $3 WHERE consumer = $1",
        )
        .bind(CONSUMER)
        .bind(sequence)
        .bind(state.clock.now())
        .execute(conn)
        .await?;
    }
    Ok(())
}

/// The stored cursor; 0 before the first event.
///
/// # Errors
/// Database failures.
pub async fn cursor(state: &AppState) -> ApiResult<i64> {
    Ok(
        sqlx::query_scalar::<_, i64>("SELECT last_sequence FROM event_cursors WHERE consumer = $1")
            .bind(CONSUMER)
            .fetch_optional(&state.pool)
            .await?
            .unwrap_or(0),
    )
}

/// Reads the feed from the stored cursor until it is drained (at most ten pages) or the
/// backend cannot be reached. Returns the number of events handled.
///
/// # Errors
/// Database failures outside the handling of an event.
pub async fn poll(state: &AppState) -> ApiResult<usize> {
    if !state.readiness.is_ready() {
        tracing::debug!("Event feed not read: the stock ledger is not initialised yet");
        return Ok(0);
    }
    let _running = state.poll_lock.lock().await;
    sqlx::query(
        "INSERT INTO event_cursors (consumer, last_sequence, updated_at) VALUES ($1, 0, $2) ON CONFLICT (consumer) DO NOTHING",
    )
    .bind(CONSUMER)
    .bind(state.clock.now())
    .execute(&state.pool)
    .await?;
    let mut handled = 0;
    for _ in 0..MAX_PAGES_PER_RUN {
        let after = cursor(state).await?;
        let page = match state.backend.events(after, PAGE_SIZE, &TYPES).await {
            Ok(page) => page,
            Err(error) => {
                tracing::warn!(
                    "Event feed not read after sequence {after}: {}; retrying on the next run",
                    error.message()
                );
                return Ok(handled);
            }
        };
        for event in &page.events {
            let outcome = correlation::consume(
                format!("process {}", event.kind()),
                event.request_id.as_deref(),
                event.trace_id.as_deref(),
                event.span_id.as_deref(),
                attributes(event),
                async { Ok::<_, ApiError>(restore_then_process(state, event).await) },
            )
            .await
            .unwrap_or(Outcome::Stopped);
            match outcome {
                Outcome::Stopped => return Ok(handled),
                Outcome::Handled => handled += 1,
                Outcome::Seen | Outcome::Parked => {}
            }
        }
        // The backend may have scanned past events of other types; nextCursor skips them too.
        let mut tx = state.pool.begin().await?;
        let current = lock_cursor(&mut tx).await?;
        move_cursor(state, &mut tx, current, page.next_cursor).await?;
        tx.commit().await?;
        if !page.has_more {
            break;
        }
    }
    Ok(handled)
}

async fn restore_then_process(state: &AppState, event: &FeedEvent) -> Outcome {
    if event.kind() == STOCK_RESTORE_REQUESTED
        && let Err(error) = stock::restore(state, event).await
    {
        match classify(&error) {
            FailureKind::Poison => {
                tracing::error!(
                    "Restore event {} is invalid; its stock is not restored and the event is parked: {}",
                    event.id_text(),
                    error.message()
                );
                return park(state, event, &error.message()).await;
            }
            FailureKind::Infrastructure => {
                tracing::warn!(
                    "Stock restore of event {} failed; the run stops and retries it next time: {}",
                    event.id_text(),
                    error.message()
                );
                return Outcome::Stopped;
            }
            FailureKind::Unexpected => {
                tracing::error!(
                    "Stock restore of event {} failed unexpectedly; the run stops and retries it next time: {error:?}",
                    event.id_text()
                );
                return Outcome::Stopped;
            }
        }
    }
    process(state, event).await
}

async fn process(state: &AppState, event: &FeedEvent) -> Outcome {
    if event.id.is_none() {
        // Without an id the event can be neither deduplicated nor recorded; move past it.
        tracing::error!(
            "Event #{} ({}) has no id and is parked",
            event.sequence,
            event.kind()
        );
        return park(state, event, "Event has no id").await;
    }
    let guard = guard_for(state, event).await;
    let result = async {
        let mut tx = state.pool.begin().await?;
        let result: TxResult<Outcome> = async {
            let current = lock_cursor(&mut tx).await?;
            if processed(&mut tx, event).await? {
                move_cursor(state, &mut tx, current, event.sequence).await?;
                return Ok(Outcome::Seen);
            }
            handle(state, &mut tx, event).await?;
            mark_processed(state, &mut tx, event).await?;
            move_cursor(state, &mut tx, current, event.sequence).await?;
            Ok(Outcome::Handled)
        }
        .await;
        finish(tx, result).await
    }
    .await;
    drop(guard);
    state.trigger_notifications();
    match result {
        Ok(outcome) => {
            if outcome == Outcome::Handled {
                tracing::info!(
                    "Handled event {} ({} #{})",
                    event.id_text(),
                    event.kind(),
                    event.sequence
                );
            }
            outcome
        }
        Err(error) => match classify(&error) {
            FailureKind::Poison => {
                tracing::error!(
                    "Event {} ({} #{}) cannot be handled and is parked: {}",
                    event.id_text(),
                    event.kind(),
                    event.sequence,
                    error.message()
                );
                park(state, event, &error.message()).await
            }
            FailureKind::Infrastructure => {
                tracing::warn!(
                    "Event {} ({} #{}) failed for a reason outside the event (database, transaction or backend); \
                     the run stops and retries it next time: {}",
                    event.id_text(),
                    event.kind(),
                    event.sequence,
                    error.message()
                );
                Outcome::Stopped
            }
            FailureKind::Unexpected => {
                tracing::error!(
                    "Event {} ({} #{}) failed unexpectedly; the run stops and retries it next time: {error:?}",
                    event.id_text(),
                    event.kind(),
                    event.sequence
                );
                Outcome::Stopped
            }
        },
    }
}

/// Writes a poison event to `parked_events` with the reason, records it as processed and moves
/// the cursor past it. Re-handle a parked event (after a fix) by deleting its
/// `processed_events` row and moving the cursor back before its sequence; already processed
/// events in between are skipped.
async fn park(state: &AppState, event: &FeedEvent, reason: &str) -> Outcome {
    let result = async {
        let mut tx = state.pool.begin().await?;
        let result: TxResult<()> = async {
            let current = lock_cursor(&mut tx).await?;
            if event.id.is_some() && processed(&mut tx, event).await? {
                move_cursor(state, &mut tx, current, event.sequence).await?;
                return Ok(());
            }
            sqlx::query(
                "INSERT INTO parked_events (event_id, sequence, type, order_id, data, reason, parked_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(event.id)
            .bind(event.sequence)
            .bind(event.kind())
            .bind(event.order_id)
            .bind(Value::Object(event.data.clone()).to_string())
            .bind(reason)
            .bind(state.clock.now())
            .execute(&mut *tx)
            .await?;
            if event.id.is_some() {
                mark_processed(state, &mut tx, event).await?;
            }
            move_cursor(state, &mut tx, current, event.sequence).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }
    .await;
    match result {
        Ok(()) => Outcome::Parked,
        Err(error) => {
            tracing::error!(
                "Could not park event {}; the run stops and retries it next time: {}",
                event.id_text(),
                error.message()
            );
            Outcome::Stopped
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[test]
    fn failures_are_classified_as_poison_or_infrastructure() {
        assert_eq!(
            classify(&ApiError::IllegalArgument("x".into())),
            FailureKind::Poison
        );
        assert_eq!(
            classify(&ApiError::Integrity("dup".into())),
            FailureKind::Poison
        );
        assert_eq!(classify(&ApiError::not_found("x")), FailureKind::Poison);
        assert_eq!(
            classify(&ApiError::backend_unavailable()),
            FailureKind::Infrastructure
        );
        assert_eq!(
            classify(&ApiError::DatabaseUnavailable("down".into())),
            FailureKind::Infrastructure
        );
        assert_eq!(
            classify(&ApiError::Database("timeout".into())),
            FailureKind::Infrastructure
        );
        assert_eq!(
            classify(&ApiError::Internal("bug".into())),
            FailureKind::Unexpected
        );
        assert_eq!(
            classify(&ApiError::new(StatusCode::CONFLICT, "x")),
            FailureKind::Poison
        );
    }

    #[test]
    fn the_order_id_falls_back_to_the_event_data() {
        let event: FeedEvent = serde_json::from_str(
            r#"{"id":"7c9e6679-7425-40de-944b-e07fc1f90ae7","data":{"orderId":5}}"#,
        )
        .unwrap();
        assert_eq!(order_id(&event).unwrap(), 5);
        let without: FeedEvent = serde_json::from_str(r#"{"data":{}}"#).unwrap();
        assert!(matches!(
            order_id(&without),
            Err(ApiError::IllegalArgument(_))
        ));
    }

    #[test]
    fn stock_errors_validation_and_boot_pages_are_classified_too() {
        let stock = |status| ApiError::Stock {
            status,
            message: String::new(),
            product_id: Some(1),
        };
        assert_eq!(classify(&stock(StatusCode::CONFLICT)), FailureKind::Poison);
        assert_eq!(
            classify(&stock(StatusCode::SERVICE_UNAVAILABLE)),
            FailureKind::Infrastructure
        );
        assert_eq!(
            classify(&ApiError::validation("a", "b")),
            FailureKind::Unexpected
        );
        assert_eq!(
            classify(&ApiError::Boot(StatusCode::BAD_REQUEST)),
            FailureKind::Unexpected
        );
        assert_eq!(
            classify(&ApiError::new(StatusCode::MOVED_PERMANENTLY, "x")),
            FailureKind::Unexpected
        );
    }

    #[test]
    fn order_ids_in_the_data_are_truncated_and_non_numbers_rejected() {
        let event = |data: &str| -> FeedEvent {
            serde_json::from_str(&format!(
                r#"{{"id":"7c9e6679-7425-40de-944b-e07fc1f90ae7","data":{data}}}"#
            ))
            .unwrap()
        };
        assert_eq!(order_id(&event(r#"{"orderId":5.9}"#)).unwrap(), 5);
        let error = order_id(&event(r#"{"orderId":"5"}"#)).unwrap_err();
        assert_eq!(
            error.message(),
            "Event 7c9e6679-7425-40de-944b-e07fc1f90ae7 has no orderId"
        );
        let top_level: FeedEvent =
            serde_json::from_str(r#"{"orderId":3,"data":{"orderId":4}}"#).unwrap();
        assert_eq!(order_id(&top_level).unwrap(), 3, "the event's own id wins");
    }

    #[test]
    fn span_attributes_name_the_event() {
        let event: FeedEvent = serde_json::from_str(r#"{"sequence":3}"#).unwrap();
        let attributes: Vec<String> = attributes(&event)
            .iter()
            .map(|kv| format!("{}={}", kv.key, kv.value))
            .collect();
        assert_eq!(
            attributes,
            ["event.id=null", "event.type=null", "event.sequence=3"]
        );
    }
}
