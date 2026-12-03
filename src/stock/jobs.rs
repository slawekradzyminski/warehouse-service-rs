//! The ledger's background work: the one-time import (`StockImporter`), the projection push
//! (`StockLevelDispatcher`), the reaper (`ReservationReaper`) and the restores after a
//! cancellation (`StockRestoreConsumer`).

use std::collections::BTreeMap;
use std::time::Duration;

use axum::http::StatusCode;
use opentelemetry::KeyValue;
use serde_json::Value;
use uuid::Uuid;

use crate::AppState;
use crate::backend::{ExportedStockItem, FeedEvent, StockLevel};
use crate::bugs::Bug;
use crate::clock::delta;
use crate::correlation;
use crate::domain::InventoryMovementType;
use crate::dto::finish;
use crate::error::{ApiError, ApiResult, TxResult};
use crate::stock::ledger::{self, Change, StockItem};
use crate::stock::service;

const IMPORT_PAGE_SIZE: i32 = 500;
const PUSH_BATCH: i64 = 100;
const PUSH_BATCHES_PER_RUN: usize = 20;
const REAP_BATCH: i64 = 50;
pub const STOCK_RESTORE_REQUESTED: &str = "stock.restore-requested";
const ORDER_CANCELLATION: &str = "Order cancellation";

/// Imports the backend's ledger when the local one is empty, then marks the ledger ready.
/// Returns the number of items imported.
///
/// # Errors
/// A backend or database failure (the caller retries with backoff).
#[expect(
    clippy::too_many_lines,
    reason = "the ledger import reads best as one sequence of steps"
)]
pub async fn import_ledger(state: &AppState) -> ApiResult<usize> {
    if has_data(&mut *state.pool.acquire().await?).await? {
        tracing::info!("Stock ledger present; no import needed");
        state.readiness.mark_ready();
        return Ok(0);
    }
    let mut exported: Vec<ExportedStockItem> = Vec::new();
    let mut after: Option<i64> = None;
    loop {
        let page = state
            .backend
            .export_inventory(after, IMPORT_PAGE_SIZE)
            .await?;
        exported.extend(page.items);
        let next = page.next_after_product_id;
        if let (Some(next), Some(previous)) = (next, after)
            && next <= previous
        {
            return Err(ApiError::Internal(format!(
                "Inventory export did not advance after product {previous}"
            )));
        }
        after = next;
        if after.is_none() {
            break;
        }
    }
    let mut tx = state.pool.begin().await?;
    let result: TxResult<usize> = async {
        if has_data(&mut tx).await? {
            tracing::info!("Stock ledger was imported concurrently");
            return Ok(0);
        }
        let now = state.clock.now();
        let mut imported = 0;
        for item in &exported {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM stock_items WHERE product_id = $1)")
                    .bind(item.product_id)
                    .fetch_one(&mut *tx)
                    .await?;
            if exists {
                tracing::info!(
                    "Product {} already has a stock item; its export is skipped",
                    item.product_id
                );
                continue;
            }
            sqlx::query(
                "INSERT INTO stock_items (product_id, quantity, ledger_version, created_at, updated_at) VALUES ($1, $2, 1, $3, $3)",
            )
            .bind(item.product_id)
            .bind(item.quantity)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            for movement in &item.movements {
                sqlx::query(
                    "INSERT INTO stock_movements (id, product_id, order_id, type, delta, quantity_after, actor, reason, \
                     request_id, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(movement.id)
                .bind(item.product_id)
                .bind(movement.order_id)
                .bind(movement.kind)
                .bind(movement.delta)
                .bind(movement.quantity_after)
                .bind(&movement.actor)
                .bind(&movement.reason)
                .bind(movement.request_id)
                .bind(movement.created_at)
                .execute(&mut *tx)
                .await?;
            }
            let stored = StockItem {
                product_id: item.product_id,
                quantity: item.quantity,
                ledger_version: 1,
            };
            ledger::enqueue_level(&mut tx, &stored, now).await?;
            imported += 1;
        }
        let max: i64 = sqlx::query_scalar("SELECT coalesce(max(id), 0) FROM stock_movements")
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query("SELECT setval(pg_get_serial_sequence('warehouse.stock_movements', 'id'), $1, $2)")
            .bind(max.max(1))
            .bind(max > 0)
            .execute(&mut *tx)
            .await?;
        Ok(imported)
    }
    .await;
    let imported = finish(tx, result).await?;
    state.readiness.mark_ready();
    state.trigger_levels();
    tracing::info!(
        "Stock ledger imported from the backend: {imported} items, {} movements",
        exported
            .iter()
            .map(|item| item.movements.len())
            .sum::<usize>()
    );
    Ok(imported)
}

async fn has_data(conn: &mut sqlx::PgConnection) -> ApiResult<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM stock_items) OR EXISTS (SELECT 1 FROM stock_movements)",
    )
    .fetch_one(conn)
    .await?)
}

/// Starts the import on its own task; disabled, the ledger is ready at once. A failed import
/// is retried with a backoff of 1 s doubling up to 30 s.
pub fn start_import(state: &AppState) {
    if !state.config.stock_import_enabled {
        tracing::warn!("Stock ledger import disabled; the ledger starts from its local tables");
        state.readiness.mark_ready();
        return;
    }
    let state = state.clone();
    crate::supervise::supervise("stock ledger import", move || {
        let state = state.clone();
        async move { import_until_ready(&state).await }
    });
}

async fn import_until_ready(state: &AppState) {
    let mut delay = Duration::from_secs(1);
    while !state.readiness.is_ready() {
        let scope = correlation::for_job(None);
        match correlation::run(scope, import_ledger(state)).await {
            Ok(_) => break,
            Err(error) => {
                tracing::warn!(
                    "Stock ledger import failed ({}); retrying in {}s",
                    error.message(),
                    delay.as_secs()
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
    }
}

#[derive(sqlx::FromRow)]
struct PendingLevel {
    id: i64,
    product_id: i64,
    quantity: i32,
    ledger_version: i64,
    correlation_id: Option<String>,
    traceparent: Option<String>,
}

/// The newest level (highest ledger version) of each product, in product id order.
fn newest_per_product(batch: &[PendingLevel]) -> Vec<StockLevel> {
    let mut newest: BTreeMap<i64, &PendingLevel> = BTreeMap::new();
    for row in batch {
        newest
            .entry(row.product_id)
            .and_modify(|current| {
                if row.ledger_version > current.ledger_version {
                    *current = row;
                }
            })
            .or_insert(row);
    }
    newest
        .values()
        .map(|row| StockLevel {
            product_id: row.product_id,
            quantity: row.quantity,
            ledger_version: row.ledger_version,
        })
        .collect()
}

/// Pushes pending levels batch by batch until the outbox is empty or the backend refuses one.
/// Returns the number of product levels the backend accepted.
///
/// # Errors
/// Database failures.
pub async fn dispatch_levels(state: &AppState) -> ApiResult<usize> {
    let _running = state.level_lock.lock().await;
    let mut pushed = 0;
    for _ in 0..PUSH_BATCHES_PER_RUN {
        let batch: Vec<PendingLevel> = sqlx::query_as(
            "SELECT id, product_id, quantity, ledger_version, correlation_id, traceparent FROM stock_level_outbox \
             ORDER BY id LIMIT $1",
        )
        .bind(PUSH_BATCH)
        .fetch_all(&state.pool)
        .await?;
        if batch.is_empty() {
            break;
        }
        let levels = newest_per_product(&batch);
        let ids: Vec<i64> = batch.iter().map(|row| row.id).collect();
        let attributes = vec![KeyValue::new("stock.levels", levels.len().to_string())];
        let accepted = correlation::deliver(
            "push stock levels".to_owned(),
            batch[0].correlation_id.as_deref(),
            batch[0].traceparent.as_deref(),
            attributes,
            push(state, &ids, &levels),
        )
        .await?;
        if !accepted {
            break;
        }
        pushed += levels.len();
        if batch.len() < usize::try_from(PUSH_BATCH).unwrap_or(100) {
            break;
        }
    }
    Ok(pushed)
}

async fn push(state: &AppState, ids: &[i64], levels: &[StockLevel]) -> ApiResult<bool> {
    match state.backend.push_stock_levels(levels).await {
        Ok(response) => {
            sqlx::query("DELETE FROM stock_level_outbox WHERE id = ANY($1)")
                .bind(ids)
                .execute(&state.pool)
                .await?;
            tracing::debug!(
                "Pushed {} stock levels ({} applied, {} ignored)",
                levels.len(),
                response.applied,
                response.ignored
            );
            Ok(true)
        }
        Err(error) => {
            let message: String = format!("{} {}", error.status().as_u16(), error.message())
                .chars()
                .take(500)
                .collect();
            sqlx::query(
                "UPDATE stock_level_outbox SET attempts = attempts + 1, last_error = $2 WHERE id = ANY($1)",
            )
            .bind(ids)
            .bind(&message)
            .execute(&state.pool)
            .await?;
            tracing::warn!(
                "Could not push {} stock levels to the backend ({message}); retrying",
                levels.len()
            );
            Ok(false)
        }
    }
}

/// The push task: one run after each trigger.
pub async fn level_loop(state: AppState) {
    loop {
        state.notify_levels.notified().await;
        push_quietly(&state).await;
    }
}

/// One push run under fresh ids, failures logged.
pub async fn push_quietly(state: &AppState) {
    let scope = correlation::for_job(None);
    if let Err(error) = correlation::run(scope, dispatch_levels(state)).await {
        tracing::warn!(
            "Stock level push failed; the scheduled retry pushes the levels: {}",
            error.message()
        );
    }
}

/// Levels not pushed yet (the `stock_outbox_pending` gauge).
///
/// # Errors
/// Database failures.
pub async fn count_pending_levels(state: &AppState) -> ApiResult<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM stock_level_outbox")
            .fetch_one(&state.pool)
            .await?,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReapOutcome {
    Released,
    Confirmed,
    Skipped,
    Stopped,
}

#[derive(sqlx::FromRow)]
struct Expired {
    reservation_id: Uuid,
    correlation_id: Option<String>,
    traceparent: Option<String>,
}

/// Handles one batch of reservations still pending after the confirm timeout, oldest first.
/// Returns the number released.
///
/// # Errors
/// Database failures.
pub async fn reap(state: &AppState) -> ApiResult<usize> {
    if !state.readiness.is_ready() {
        return Ok(0);
    }
    let _running = state.reaper_lock.lock().await;
    let cutoff = state.clock.now() - delta(state.config.reservation_confirm_timeout);
    let expired: Vec<Expired> = sqlx::query_as(
        "SELECT reservation_id, correlation_id, traceparent FROM stock_reservations \
         WHERE status = 'PENDING_CONFIRMATION' AND created_at < $1 ORDER BY created_at LIMIT $2",
    )
    .bind(cutoff)
    .bind(REAP_BATCH)
    .fetch_all(&state.pool)
    .await?;
    let mut released = 0;
    for reservation in expired {
        let id = reservation.reservation_id;
        let outcome = correlation::deliver(
            "reap reservation".to_owned(),
            reservation.correlation_id.as_deref(),
            reservation.traceparent.as_deref(),
            vec![KeyValue::new("reservation.id", id.to_string())],
            reap_one(state, id),
        )
        .await?;
        match outcome {
            ReapOutcome::Stopped => break,
            ReapOutcome::Released => released += 1,
            ReapOutcome::Confirmed | ReapOutcome::Skipped => {}
        }
    }
    Ok(released)
}

async fn reap_one(state: &AppState, id: Uuid) -> ApiResult<ReapOutcome> {
    let order_id = match state.backend.order_id_by_reservation(id).await {
        Ok(order_id) => order_id,
        Err(error) if error.is_status(StatusCode::SERVICE_UNAVAILABLE) => {
            tracing::warn!(
                "Reservation {id} not reaped: the backend could not be asked; retrying next run"
            );
            return Ok(ReapOutcome::Stopped);
        }
        Err(error) => {
            tracing::warn!(
                "Reservation {id} not reaped: the backend answered {} {}",
                error.status().as_u16(),
                error.message()
            );
            return Ok(ReapOutcome::Skipped);
        }
    };
    if let Some(order_id) = order_id {
        if service::confirm_unconfirmed(state, id, order_id).await? {
            tracing::info!("Reservation {id} confirmed for order {order_id} by the reaper");
            return Ok(ReapOutcome::Confirmed);
        }
        return Ok(ReapOutcome::Skipped);
    }
    if service::release_expired(state, id).await? {
        state.metrics.reservation_reaped();
        return Ok(ReapOutcome::Released);
    }
    Ok(ReapOutcome::Skipped)
}

/// A requested restore: the order, who cancelled it and the quantities per product.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockRestore {
    pub order_id: i64,
    pub actor: String,
    pub quantities: BTreeMap<i64, i32>,
}

fn number_as_long(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64().or_else(|| {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a fractional id is truncated towards zero"
            )]
            number.as_f64().map(|f| f as i64)
        }),
        _ => None,
    }
}

/// Reads `{"orderId":123,"actor":"alice","lines":[{"productId":1,"quantity":2}]}`; the
/// event's own `orderId` is used when the data has none. Repeated products are summed.
///
/// # Errors
/// An `IllegalArgument` (a poison event) for malformed data.
pub fn parse_restore(event: &FeedEvent) -> ApiResult<StockRestore> {
    let malformed = |problem: String| {
        ApiError::IllegalArgument(format!("Event {}: {problem}", event.id_text()))
    };
    let order_id = event
        .data
        .get("orderId")
        .and_then(number_as_long)
        .or(event.order_id)
        .ok_or_else(|| malformed("no orderId".into()))?;
    let actor = match event.data.get("actor") {
        Some(Value::String(actor)) if !actor.trim().is_empty() => actor.clone(),
        _ => return Err(malformed("actor is missing".into())),
    };
    let Some(Value::Array(lines)) = event.data.get("lines") else {
        return Err(malformed("lines are missing".into()));
    };
    let mut quantities: BTreeMap<i64, i32> = BTreeMap::new();
    for entry in lines {
        let product_id = entry.get("productId").and_then(number_as_long);
        let quantity = entry.get("quantity").and_then(|q| match q {
            Value::Number(n) => n.as_f64(),
            _ => None,
        });
        let (Some(product_id), Some(quantity)) = (product_id, quantity) else {
            return Err(malformed(format!("invalid line {entry}")));
        };
        if !(1.0..=f64::from(i32::MAX)).contains(&quantity) {
            return Err(malformed(format!("invalid line {entry}")));
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "in range, checked above; a fraction is truncated"
        )]
        let quantity = quantity as i32;
        let total =
            i64::from(quantities.get(&product_id).copied().unwrap_or(0)) + i64::from(quantity);
        let total = i32::try_from(total).map_err(|_| {
            malformed(format!(
                "quantity of product {product_id} exceeds {}",
                i32::MAX
            ))
        })?;
        quantities.insert(product_id, total);
    }
    Ok(StockRestore {
        order_id,
        actor,
        quantities,
    })
}

/// Applies a `stock.restore-requested` event in its own transaction (at most once per order);
/// other types are ignored. Returns whether stock was restored by this call.
///
/// # Errors
/// An `IllegalArgument` for malformed data; 503 before the ledger is ready; database failures.
pub async fn restore(state: &AppState, event: &FeedEvent) -> ApiResult<bool> {
    if event.kind() != STOCK_RESTORE_REQUESTED {
        return Ok(false);
    }
    let restore = parse_restore(event)?;
    state.readiness.require()?;
    let event_id = event.id.unwrap_or_default();
    let mut tx = state.pool.begin().await?;
    let result: TxResult<bool> = async {
        let done: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM stock_restores WHERE order_id = $1)")
                .bind(restore.order_id)
                .fetch_one(&mut *tx)
                .await?;
        if done {
            tracing::info!(
                "Stock of order {} was already restored; event {event_id} ignored",
                restore.order_id
            );
            return Ok(false);
        }
        let mut locked = ledger::lock_in_order(&mut tx, restore.quantities.keys().copied()).await?;
        let now = state.clock.now();
        for (product_id, quantity) in &restore.quantities {
            match locked.get_mut(product_id) {
                None => tracing::warn!(
                    "Order {}: product {product_id} has no stock item; {quantity} units not restored",
                    restore.order_id
                ),
                Some(item) if ledger::resulting(item, *quantity) > i64::from(i32::MAX) => {
                    tracing::error!(
                        "Order {}: restoring {quantity} units of product {product_id} would exceed the supported maximum",
                        restore.order_id
                    );
                }
                Some(item) => {
                    ledger::record(
                        &mut tx,
                        item,
                        &Change {
                            kind: InventoryMovementType::OrderRestored,
                            // Bug mode B29.
                            delta: if crate::bugs::on(Bug::B29) { 1 } else { *quantity },
                            order_id: Some(restore.order_id),
                            reservation_id: None,
                            actor: &restore.actor,
                            reason: ORDER_CANCELLATION,
                            request_id: None,
                        },
                        now,
                    )
                    .await?;
                }
            }
        }
        sqlx::query("INSERT INTO stock_restores (order_id, event_id, restored_at) VALUES ($1, $2, $3)")
            .bind(restore.order_id)
            .bind(event_id)
            .bind(state.clock.now())
            .execute(&mut *tx)
            .await?;
        tracing::info!(
            "Stock of cancelled order {} restored ({} products)",
            restore.order_id,
            restore.quantities.len()
        );
        Ok(true)
    }
    .await;
    let outcome = finish(tx, result).await;
    state.trigger_levels();
    match outcome {
        Err(ApiError::Integrity(_)) => {
            tracing::info!(
                "Stock of order {} was restored concurrently",
                restore.order_id
            );
            Ok(false)
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(data: &str) -> FeedEvent {
        serde_json::from_str(&format!(
            r#"{{"sequence":2,"id":"3c9a1f6e-2b7d-4e8a-9f10-6d5e4c3b2a19","type":"stock.restore-requested",
               "orderId":999,"data":{data}}}"#
        ))
        .unwrap()
    }

    #[test]
    fn restores_are_parsed_with_summed_quantities() {
        let restore = parse_restore(&event(
            r#"{"orderId":17,"actor":"alice","lines":[{"productId":2,"quantity":1},{"productId":1,"quantity":2},{"productId":2,"quantity":3}]}"#,
        ))
        .unwrap();
        assert_eq!(restore.order_id, 17);
        assert_eq!(restore.actor, "alice");
        assert_eq!(restore.quantities, BTreeMap::from([(1, 2), (2, 4)]));
    }

    #[test]
    fn the_event_order_id_is_the_fallback() {
        let restore = parse_restore(&event(r#"{"actor":"a","lines":[]}"#)).unwrap();
        assert_eq!(restore.order_id, 999);
    }

    #[test]
    fn malformed_restores_are_poison() {
        for data in [
            r#"{"lines":[]}"#,
            r#"{"actor":" ","lines":[]}"#,
            r#"{"actor":"a"}"#,
            r#"{"actor":"a","lines":[{"productId":1,"quantity":0}]}"#,
            r#"{"actor":"a","lines":[{"productId":1,"quantity":3000000000}]}"#,
            r#"{"actor":"a","lines":[{"productId":1,"quantity":2147483647},{"productId":1,"quantity":1}]}"#,
            r#"{"actor":"a","lines":["x"]}"#,
        ] {
            assert!(
                matches!(
                    parse_restore(&event(data)),
                    Err(ApiError::IllegalArgument(_))
                ),
                "{data}"
            );
        }
    }

    #[test]
    fn only_the_newest_level_per_product_is_pushed() {
        let row = |id, product_id, ledger_version| PendingLevel {
            id,
            product_id,
            quantity: i32::try_from(ledger_version).unwrap(),
            ledger_version,
            correlation_id: None,
            traceparent: None,
        };
        let levels = newest_per_product(&[row(1, 2, 5), row(2, 1, 3), row(3, 2, 7), row(4, 2, 6)]);
        assert_eq!(
            levels,
            [
                StockLevel {
                    product_id: 1,
                    quantity: 3,
                    ledger_version: 3
                },
                StockLevel {
                    product_id: 2,
                    quantity: 7,
                    ledger_version: 7
                },
            ]
        );
    }

    #[test]
    fn fractional_numbers_are_truncated_like_long_and_int_value() {
        let restore = parse_restore(&event(
            r#"{"orderId":17.9,"actor":"a","lines":[{"productId":2.7,"quantity":2.9}]}"#,
        ))
        .unwrap();
        assert_eq!(restore.order_id, 17);
        assert_eq!(restore.quantities, BTreeMap::from([(2, 2)]));
    }

    #[test]
    fn a_non_numeric_order_id_in_the_data_falls_back_to_the_event() {
        let restore = parse_restore(&event(r#"{"orderId":"17","actor":"a","lines":[]}"#)).unwrap();
        assert_eq!(restore.order_id, 999);
    }

    #[test]
    fn restores_without_any_order_id_are_poison() {
        let without: FeedEvent = serde_json::from_str(
            r#"{"id":"3c9a1f6e-2b7d-4e8a-9f10-6d5e4c3b2a19","data":{"actor":"a","lines":[]}}"#,
        )
        .unwrap();
        let error = parse_restore(&without).unwrap_err();
        assert_eq!(
            error.message(),
            "Event 3c9a1f6e-2b7d-4e8a-9f10-6d5e4c3b2a19: no orderId"
        );
    }

    #[test]
    fn line_problems_name_the_line() {
        for (data, problem) in [
            (
                r#"{"actor":"a","lines":[{"quantity":1}]}"#,
                r#"invalid line {"quantity":1}"#,
            ),
            (
                r#"{"actor":"a","lines":[{"productId":1,"quantity":"2"}]}"#,
                r#"invalid line {"productId":1,"quantity":"2"}"#,
            ),
            (
                r#"{"actor":"a","lines":[{"productId":1,"quantity":-1}]}"#,
                r#"invalid line {"productId":1,"quantity":-1}"#,
            ),
            (r#"{"actor":"a","lines":{}}"#, "lines are missing"),
            (r#"{"actor":7,"lines":[]}"#, "actor is missing"),
        ] {
            let error = parse_restore(&event(data)).unwrap_err();
            assert!(error.message().ends_with(problem), "{}", error.message());
        }
        let overflow = parse_restore(&event(
            r#"{"actor":"a","lines":[{"productId":5,"quantity":2147483647},{"productId":5,"quantity":1}]}"#,
        ))
        .unwrap_err();
        assert!(
            overflow
                .message()
                .ends_with("quantity of product 5 exceeds 2147483647")
        );
    }

    #[test]
    fn the_largest_int_quantity_is_accepted() {
        let restore = parse_restore(&event(
            r#"{"actor":"a","lines":[{"productId":1,"quantity":2147483647}]}"#,
        ))
        .unwrap();
        assert_eq!(restore.quantities[&1], i32::MAX);
    }

    #[test]
    fn newest_levels_of_an_empty_batch_are_empty() {
        assert_eq!(newest_per_product(&[]), Vec::new());
    }
}
