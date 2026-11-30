//! Commerce events from the backend: the feed poller (`EventFeedPoller`) and the broker
//! listener (`EventBrokerListener`), which run the same handlers.
//!
//! `order.cancelled` cancels the order's `AWAITING_PICK` and PICKED parcels;
//! `stock.restore-requested` restores a cancelled order's stock (once per order).
//!
//! Feed: each event is handled in its own transaction that locks this consumer's cursor row,
//! skips ids already in `processed_events`, applies the change, records the id and advances
//! the cursor. A poison event (one whose own content cannot be handled) is logged and recorded
//! as processed; any other failure stops the run with the cursor unchanged.
//!
//! Broker: every failure is reported to the broker, which redelivers and finally dead-letters
//! the message; the cursor is left alone.

use std::time::Duration;

use fe2o3_amqp::link::receiver::CreditMode;
use fe2o3_amqp::sasl_profile::SaslProfile;
use fe2o3_amqp::types::definitions::SenderSettleMode;
use fe2o3_amqp::types::messaging::{Body, Modified};
use fe2o3_amqp::types::primitives::{SimpleValue, Value as AmqpValue};
use fe2o3_amqp::{Connection, Receiver, Session};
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

/// This service's cursor row in `event_cursors` and its queue suffix.
pub const CONSUMER: &str = "warehouse-service";
const ORDER_CANCELLED: &str = "order.cancelled";
const TYPES: [&str; 2] = [ORDER_CANCELLED, STOCK_RESTORE_REQUESTED];
const PAGE_SIZE: i32 = 100;
const MAX_PAGES_PER_RUN: usize = 10;
const RECONNECT: Duration = Duration::from_secs(5);

/// How a failure is treated (`EventFailures`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The event's own content cannot be handled: skip it.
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
    Skipped,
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
                #[allow(clippy::cast_possible_truncation)] // Number.longValue() truncates too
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
                Outcome::Seen | Outcome::Skipped => {}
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
            FailureKind::Poison => tracing::error!(
                "Restore event {} is invalid; its stock is not restored: {}",
                event.id_text(),
                error.message()
            ),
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
            "Event #{} ({}) has no id and is skipped",
            event.sequence,
            event.kind()
        );
        return skip(state, event).await;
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
                    "Event {} ({} #{}) cannot be handled and is skipped: {}",
                    event.id_text(),
                    event.kind(),
                    event.sequence,
                    error.message()
                );
                skip(state, event).await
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

/// Records a poison event as processed so the feed moves on.
async fn skip(state: &AppState, event: &FeedEvent) -> Outcome {
    let result = async {
        let mut tx = state.pool.begin().await?;
        let result: TxResult<()> = async {
            let current = lock_cursor(&mut tx).await?;
            if event.id.is_some() && !processed(&mut tx, event).await? {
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
        Ok(()) => Outcome::Skipped,
        Err(error) => {
            tracing::error!(
                "Could not record skipped event {}; the run stops and retries it next time: {}",
                event.id_text(),
                error.message()
            );
            Outcome::Stopped
        }
    }
}

/// Handles one event delivered by the broker: a stock restore first (at most once per
/// order), then the event's other effect and its `processed_events` row in one transaction.
/// Every failure is returned, so the broker redelivers the message. Returns false for a
/// duplicate.
///
/// # Errors
/// Any failure, a malformed restore included.
pub async fn process_delivered(state: &AppState, event: &FeedEvent) -> ApiResult<bool> {
    let span_id = event.span_id.clone();
    correlation::consume(
        format!("process {}", event.kind()),
        event.request_id.as_deref(),
        event.trace_id.as_deref(),
        span_id.as_deref(),
        attributes(event),
        async {
            let result = async {
                if event.kind() == STOCK_RESTORE_REQUESTED {
                    stock::restore(state, event).await?;
                }
                let _guard = guard_for(state, event).await;
                let mut tx = state.pool.begin().await?;
                let result: TxResult<bool> = async {
                    if processed(&mut tx, event).await? {
                        tracing::info!(
                            "Event {} ({} #{}) was already processed; duplicate delivery acknowledged",
                            event.id_text(),
                            event.kind(),
                            event.sequence
                        );
                        return Ok(false);
                    }
                    handle(state, &mut tx, event).await?;
                    mark_processed(state, &mut tx, event).await?;
                    Ok(true)
                }
                .await;
                finish(tx, result).await
            }
            .await;
            state.trigger_notifications();
            match &result {
                Ok(true) => tracing::info!(
                    "Handled event {} ({} #{}) from the broker",
                    event.id_text(),
                    event.kind(),
                    event.sequence
                ),
                Ok(false) => {}
                Err(error) => tracing::warn!(
                    "Event {} ({} #{}) failed; the broker will redeliver it: {}",
                    event.id_text(),
                    event.kind(),
                    event.sequence,
                    error.message()
                ),
            }
            result
        },
    )
    .await
}

/// `<address>::<address>.warehouse-service`: this service's queue by its fully qualified name.
#[must_use]
pub fn queue_of(address: &str) -> String {
    format!("{address}::{address}.{CONSUMER}")
}

/// Parses a message body into a feed event with id and type.
///
/// # Errors
/// An `IllegalArgument` for a body that is not a feed event.
pub fn parse_message(body: &str, traceparent: Option<&str>) -> ApiResult<FeedEvent> {
    let mut event: FeedEvent = serde_json::from_str(body).map_err(|e| {
        ApiError::IllegalArgument(format!("Event message is not a feed event: {e}"))
    })?;
    if event.id.is_none() || event.kind.is_none() {
        return Err(ApiError::IllegalArgument(
            "Event message has no id or type".into(),
        ));
    }
    // A valid traceparent (the relay's publish span) becomes the parent of the process span.
    if let Some(parent) = correlation::Traceparent::parse(traceparent) {
        event.trace_id = Some(parent.trace_id);
        event.span_id = Some(parent.span_id);
    }
    Ok(event)
}

fn body_text(body: &Body<AmqpValue>) -> Option<String> {
    match body {
        Body::Value(value) => match &value.0 {
            AmqpValue::String(text) => Some(text.clone()),
            AmqpValue::Binary(bytes) => String::from_utf8(bytes.to_vec()).ok(),
            _ => None,
        },
        Body::Data(batch) => {
            let bytes: Vec<u8> = batch.iter().flat_map(|data| data.0.to_vec()).collect();
            String::from_utf8(bytes).ok()
        }
        _ => None,
    }
}

/// One consumer: connects, attaches to the queue and handles messages until the connection
/// fails; reconnects every 5 seconds.
async fn consume_forever(state: AppState, index: usize) {
    loop {
        if let Err(error) = consume_once(&state, index).await {
            tracing::warn!("Event broker listener disconnected ({error}); reconnecting in 5 s");
        }
        tokio::time::sleep(RECONNECT).await;
    }
}

async fn consume_once(state: &AppState, index: usize) -> Result<(), String> {
    let broker = &state.config.broker;
    let url = format!("amqp://{}:{}", broker.host, broker.port);
    let mut connection = Connection::builder()
        .container_id(format!("{CONSUMER}-{}", uuid::Uuid::new_v4()))
        .sasl_profile(SaslProfile::Plain {
            username: broker.user.clone(),
            password: broker.password.clone(),
        })
        .open(url.as_str())
        .await
        .map_err(|e| format!("connection: {e}"))?;
    let mut session = Session::begin(&mut connection)
        .await
        .map_err(|e| format!("session: {e}"))?;
    let queue = queue_of(&broker.address);
    let mut receiver = Receiver::builder()
        .name(format!("{CONSUMER}-{index}"))
        .source(queue.clone())
        .sender_settle_mode(SenderSettleMode::Unsettled)
        .credit_mode(CreditMode::Auto(1))
        .attach(&mut session)
        .await
        .map_err(|e| format!("attach to {queue}: {e}"))?;
    tracing::info!("Event broker listener {index} attached to {queue}");
    let result = loop {
        let delivery = match receiver.recv::<Body<AmqpValue>>().await {
            Ok(delivery) => delivery,
            Err(error) => break Err(format!("receive: {error}")),
        };
        let traceparent = delivery
            .message()
            .application_properties
            .as_ref()
            .and_then(|properties| properties.0.get("traceparent"))
            .and_then(|value| match value {
                SimpleValue::String(text) => Some(text.clone()),
                _ => None,
            });
        let outcome = match body_text(delivery.body()) {
            None => Err(ApiError::IllegalArgument(
                "Event message is not a text message".into(),
            )),
            Some(text) => match parse_message(&text, traceparent.as_deref()) {
                Ok(event) => process_delivered(state, &event).await.map(|_| ()),
                Err(error) => Err(error),
            },
        };
        let disposition = match outcome {
            Ok(()) => receiver.accept(&delivery).await,
            Err(error) => {
                tracing::warn!(
                    "Event message rolled back for redelivery: {}",
                    error.message()
                );
                receiver
                    .modify(
                        &delivery,
                        Modified {
                            delivery_failed: Some(true),
                            undeliverable_here: None,
                            message_annotations: None,
                        },
                    )
                    .await
            }
        };
        if let Err(error) = disposition {
            break Err(format!("disposition: {error}"));
        }
    };
    let _ = receiver.close().await;
    let _ = session.end().await;
    let _ = connection.close().await;
    result
}

/// Starts the broker consumers once the stock ledger is initialised.
pub fn start_broker(state: &AppState) {
    let state = state.clone();
    tokio::spawn(async move {
        state.readiness.wait().await;
        for index in 0..state.config.broker.concurrency {
            let state = state.clone();
            crate::supervisor::supervise("event broker listener", move || {
                consume_forever(state.clone(), index)
            });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[test]
    fn failures_are_classified_like_the_java_service() {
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
    fn messages_parse_into_events_parented_by_a_valid_traceparent() {
        let body = r#"{"sequence":42,"id":"7c9e6679-7425-40de-944b-e07fc1f90ae7","type":"order.cancelled",
            "occurredAt":"2026-11-15T10:00:00.000Z","orderId":17,"username":"client","data":{"orderId":17},
            "requestId":"r-1","traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"b7ad6b7169203331"}"#;
        let event = parse_message(body, None).unwrap();
        assert_eq!(event.span_id.as_deref(), Some("b7ad6b7169203331"));
        let parented = parse_message(
            body,
            Some("00-1af7651916cd43dd8448eb211c80319c-c7ad6b7169203331-01"),
        )
        .unwrap();
        assert_eq!(
            parented.trace_id.as_deref(),
            Some("1af7651916cd43dd8448eb211c80319c")
        );
        assert_eq!(parented.span_id.as_deref(), Some("c7ad6b7169203331"));
        assert!(parse_message("not json", None).is_err());
        assert!(parse_message(r#"{"sequence":1}"#, None).is_err());
    }

    #[test]
    fn the_queue_is_addressed_by_its_fully_qualified_name() {
        assert_eq!(
            queue_of("awesome.commerce.events"),
            "awesome.commerce.events::awesome.commerce.events.warehouse-service"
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
}
