//! Customer notifications through a transactional outbox (`NotificationOutbox`,
//! `NotificationDispatcher`, `CustomerMessages`).
//!
//! A row is written in the transaction of the shipment or return change, sent to
//! `POST /internal/v1/notifications` right after the commit by one dispatch task, and retried
//! every `WAREHOUSE_NOTIFICATIONS_RETRY_INTERVAL` with exponential backoff while the backend
//! answers 503 (up to 10 attempts). Any other rejection is final.

use std::collections::BTreeMap;
use std::time::Duration;

use axum::http::StatusCode;
use chrono::NaiveDateTime;
use opentelemetry::KeyValue;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::AppState;
use crate::backend::NotificationRequest;
use crate::correlation;
use crate::domain::{Carrier, NotificationTemplate};
use crate::error::{ApiError, ApiResult};

pub const MAX_ATTEMPTS: i32 = 10;
const BATCH_SIZE: i64 = 20;
const FIRST_BACKOFF: Duration = Duration::from_secs(30);
const MAX_BACKOFF: Duration = Duration::from_mins(30);

/// A notification for one customer, before it gets its outbox request id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomerMessage {
    pub username: String,
    pub template: NotificationTemplate,
    pub properties: BTreeMap<String, String>,
}

/// `ORDER_SHIPPED`, `SHIPMENT_OUT_FOR_DELIVERY` and `SHIPMENT_DELIVERY_FAILED`.
#[must_use]
pub fn carrier_update(
    username: &str,
    template: NotificationTemplate,
    order_id: i64,
    carrier: Option<Carrier>,
    tracking_number: Option<&str>,
) -> CustomerMessage {
    CustomerMessage {
        username: username.to_owned(),
        template,
        properties: BTreeMap::from([
            ("orderId".to_owned(), order_id.to_string()),
            (
                "carrier".to_owned(),
                carrier.map_or_else(|| "null".to_owned(), |c| c.as_str().to_owned()),
            ),
            (
                "trackingNumber".to_owned(),
                tracking_number.unwrap_or("null").to_owned(),
            ),
        ]),
    }
}

#[must_use]
pub fn delivered(username: &str, order_id: i64) -> CustomerMessage {
    CustomerMessage {
        username: username.to_owned(),
        template: NotificationTemplate::OrderDelivered,
        properties: BTreeMap::from([("orderId".to_owned(), order_id.to_string())]),
    }
}

/// Writes the notification in the caller's transaction, with the correlation ids of the
/// request, event or job that caused it.
pub async fn enqueue(
    conn: &mut PgConnection,
    message: &CustomerMessage,
    now: NaiveDateTime,
) -> ApiResult<()> {
    let ids = correlation::current_ids();
    let properties = serde_json::to_string(&message.properties)
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    sqlx::query(
        "INSERT INTO notification_outbox (request_id, username, template, properties, attempts, \
         next_attempt_at, created_at, correlation_id, traceparent) VALUES ($1, $2, $3, $4, 0, $5, $5, $6, $7)",
    )
    .bind(Uuid::new_v4())
    .bind(&message.username)
    .bind(message.template)
    .bind(properties)
    .bind(now)
    .bind(ids.as_ref().map(|ids| ids.request_id.clone()))
    .bind(correlation::current_traceparent())
    .execute(conn)
    .await?;
    Ok(())
}

/// `30 s × 2^(attempts − 1)`, at most 30 minutes.
#[must_use]
pub fn backoff(attempts: i32) -> Duration {
    let exponent = u32::try_from((attempts - 1).clamp(0, 10)).unwrap_or(0);
    FIRST_BACKOFF.saturating_mul(1 << exponent).min(MAX_BACKOFF)
}

#[derive(sqlx::FromRow)]
struct Due {
    id: i64,
    request_id: Uuid,
    username: String,
    template: NotificationTemplate,
    properties: String,
    correlation_id: Option<String>,
    traceparent: Option<String>,
}

/// Sends every due notification; one run at a time per process (the caller holds the lock).
///
/// # Errors
/// A database failure while reading the due rows.
pub async fn dispatch_due(state: &AppState) -> ApiResult<usize> {
    let _running = state.notification_lock.lock().await;
    let due: Vec<Due> = sqlx::query_as(
        "SELECT id, request_id, username, template, properties, correlation_id, traceparent \
         FROM notification_outbox WHERE sent_at IS NULL AND attempts < $1 AND next_attempt_at <= $2 \
         ORDER BY id LIMIT $3",
    )
    .bind(MAX_ATTEMPTS)
    .bind(state.clock.now())
    .bind(BATCH_SIZE)
    .fetch_all(&state.pool)
    .await?;
    let mut sent = 0;
    for row in due {
        let name = format!("send {}", row.template);
        let attributes = vec![KeyValue::new(
            "outbox.request_id",
            row.request_id.to_string(),
        )];
        let correlation_id = row.correlation_id.clone();
        let traceparent = row.traceparent.clone();
        let delivered = correlation::deliver(
            name,
            correlation_id.as_deref(),
            traceparent.as_deref(),
            attributes,
            deliver(state, row),
        )
        .await;
        if matches!(delivered, Ok(true)) {
            sent += 1;
        }
    }
    Ok(sent)
}

async fn deliver(state: &AppState, row: Due) -> ApiResult<bool> {
    let properties: BTreeMap<String, String> =
        serde_json::from_str(&row.properties).unwrap_or_default();
    let request = NotificationRequest {
        request_id: row.request_id,
        username: row.username.clone(),
        template: row.template,
        properties,
    };
    match state.backend.send_notification(&request).await {
        Ok(()) => {
            sqlx::query("UPDATE notification_outbox SET sent_at = $2 WHERE id = $1")
                .bind(row.id)
                .bind(state.clock.now())
                .execute(&state.pool)
                .await?;
            Ok(true)
        }
        Err(error) => {
            let retryable = error.is_status(StatusCode::SERVICE_UNAVAILABLE);
            tracing::warn!(
                "Could not send {} notification {} to {} ({}): {}",
                row.template,
                row.request_id,
                row.username,
                if retryable { "will retry" } else { "giving up" },
                error.message()
            );
            let attempts: Option<i32> =
                sqlx::query_scalar("SELECT attempts FROM notification_outbox WHERE id = $1")
                    .bind(row.id)
                    .fetch_optional(&state.pool)
                    .await?;
            let Some(attempts) = attempts else {
                return Ok(false);
            };
            let attempts = if retryable {
                attempts + 1
            } else {
                MAX_ATTEMPTS
            };
            let last_error: String = format!("{} {}", error.status().as_u16(), error.message())
                .chars()
                .take(500)
                .collect();
            let next = state.clock.now() + crate::clock::delta(backoff(attempts));
            sqlx::query(
                "UPDATE notification_outbox SET attempts = $2, last_error = $3, next_attempt_at = $4 WHERE id = $1",
            )
            .bind(row.id)
            .bind(attempts)
            .bind(last_error)
            .bind(next)
            .execute(&state.pool)
            .await?;
            if attempts >= MAX_ATTEMPTS {
                state.metrics.outbox_given_up();
            }
            Ok(false)
        }
    }
}

/// Rows not sent yet and still retried (the `warehouse_outbox_pending` gauge).
///
/// # Errors
/// A database failure.
pub async fn count_pending(state: &AppState) -> ApiResult<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM notification_outbox WHERE sent_at IS NULL AND attempts < $1",
    )
    .bind(MAX_ATTEMPTS)
    .fetch_one(&state.pool)
    .await?)
}

/// The dispatch task: one run after each trigger (triggers while a run is queued coalesce).
pub async fn dispatch_loop(state: AppState) {
    loop {
        state.notify_notifications.notified().await;
        let scope = correlation::for_job(None);
        if let Err(error) = correlation::run(scope, dispatch_due(&state)).await {
            tracing::warn!(
                "Notification dispatch failed; the scheduled retry sends the notifications: {}",
                error.message()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_from_thirty_seconds_up_to_thirty_minutes() {
        assert_eq!(backoff(0), Duration::from_secs(30));
        assert_eq!(backoff(1), Duration::from_secs(30));
        assert_eq!(backoff(2), Duration::from_secs(60));
        assert_eq!(backoff(6), Duration::from_mins(16));
        assert_eq!(backoff(7), Duration::from_mins(30));
        assert_eq!(backoff(10), Duration::from_mins(30));
    }

    #[test]
    fn carrier_updates_carry_order_carrier_and_tracking_number() {
        let message = carrier_update(
            "client",
            NotificationTemplate::OrderShipped,
            42,
            Some(Carrier::Dhl),
            Some("1234567890"),
        );
        assert_eq!(message.properties["orderId"], "42");
        assert_eq!(message.properties["carrier"], "DHL");
        assert_eq!(message.properties["trackingNumber"], "1234567890");
    }

    #[test]
    fn backoff_handles_out_of_range_attempts() {
        assert_eq!(backoff(-5), Duration::from_secs(30));
        assert_eq!(backoff(3), Duration::from_mins(2));
        assert_eq!(backoff(MAX_ATTEMPTS), MAX_BACKOFF);
        assert_eq!(backoff(i32::MAX), MAX_BACKOFF);
    }

    #[test]
    fn missing_carrier_details_are_sent_as_the_text_null() {
        let message = carrier_update(
            "client",
            NotificationTemplate::ShipmentDeliveryFailed,
            7,
            None,
            None,
        );
        assert_eq!(message.username, "client");
        assert_eq!(
            message.template,
            NotificationTemplate::ShipmentDeliveryFailed
        );
        assert_eq!(
            message.properties,
            BTreeMap::from([
                ("carrier".to_owned(), "null".to_owned()),
                ("orderId".to_owned(), "7".to_owned()),
                ("trackingNumber".to_owned(), "null".to_owned()),
            ])
        );
    }

    #[test]
    fn delivery_messages_carry_only_the_order() {
        let message = delivered("client", 42);
        assert_eq!(message.template, NotificationTemplate::OrderDelivered);
        assert_eq!(
            message.properties,
            BTreeMap::from([("orderId".to_owned(), "42".to_owned())])
        );
        assert_eq!(
            serde_json::to_string(&message.properties).unwrap(),
            r#"{"orderId":"42"}"#
        );
    }
}
