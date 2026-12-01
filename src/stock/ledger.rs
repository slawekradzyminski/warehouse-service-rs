//! The ledger primitives every stock change goes through, inside the caller's transaction
//! (`StockLedger`, `StockLevelOutbox`, `StockReadiness`): items are locked in ascending product
//! id order, each change writes one movement, increments the item's `ledger_version` and queues
//! the new level for the backend projection.

use std::collections::BTreeMap;

use axum::http::StatusCode;
use chrono::NaiveDateTime;
use sqlx::PgConnection;
use tokio::sync::watch;
use uuid::Uuid;

use crate::correlation;
use crate::domain::InventoryMovementType;
use crate::error::{ApiError, ApiResult};

/// Actor of purchase receipts and return restocks, as the backend recorded them.
pub const RECEIPT_ACTOR: &str = "warehouse-service";
pub const MAXIMUM_EXCEEDED: &str = "Inventory quantity exceeds supported maximum";
pub const NOT_INITIALISED: &str = "Stock ledger not initialised";
const INITIAL_STOCK_REASON: &str = "Initial stock";

/// The column list as a literal, so queries can be built with `concat!` as `&'static str`.
macro_rules! movement_columns {
    () => {
        "id, product_id, order_id, reservation_id, type, delta, quantity_after, \
    actor, reason, request_id, ledger_version, created_at"
    };
}
pub(crate) use movement_columns;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct StockItem {
    pub product_id: i64,
    pub quantity: i32,
    pub ledger_version: i64,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Movement {
    pub id: i64,
    pub product_id: i64,
    pub order_id: Option<i64>,
    pub reservation_id: Option<Uuid>,
    #[sqlx(rename = "type")]
    pub kind: InventoryMovementType,
    pub delta: i32,
    pub quantity_after: i32,
    pub actor: String,
    pub reason: String,
    pub request_id: Option<Uuid>,
    pub ledger_version: Option<i64>,
    pub created_at: NaiveDateTime,
}

/// What a ledger change records besides the quantity.
#[derive(Debug, Clone)]
pub struct Change<'a> {
    pub kind: InventoryMovementType,
    pub delta: i32,
    pub order_id: Option<i64>,
    pub reservation_id: Option<Uuid>,
    pub actor: &'a str,
    pub reason: &'a str,
    pub request_id: Option<Uuid>,
}

/// Whether the ledger may be used: false until the startup import has finished.
pub struct Readiness {
    ready: watch::Sender<bool>,
}

impl Default for Readiness {
    fn default() -> Self {
        Readiness {
            ready: watch::Sender::new(false),
        }
    }
}

impl Readiness {
    #[must_use]
    pub fn is_ready(&self) -> bool {
        *self.ready.borrow()
    }

    /// # Errors
    /// 503 "Stock ledger not initialised" until the import has finished.
    pub fn require(&self) -> ApiResult<()> {
        if self.is_ready() {
            Ok(())
        } else {
            Err(ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                NOT_INITIALISED,
            ))
        }
    }

    pub fn mark_ready(&self) {
        self.ready.send_replace(true);
    }

    /// Waits until the ledger is ready.
    pub async fn wait(&self) {
        let mut receiver = self.ready.subscribe();
        let _ = receiver.wait_for(|ready| *ready).await;
    }
}

/// The item's quantity after a change, without overflow.
#[must_use]
pub fn resulting(item: &StockItem, delta: i32) -> i64 {
    i64::from(item.quantity) + i64::from(delta)
}

/// Locks the items of the given products in ascending id order; products without an item are
/// absent.
pub async fn lock_in_order(
    conn: &mut PgConnection,
    product_ids: impl IntoIterator<Item = i64>,
) -> ApiResult<BTreeMap<i64, StockItem>> {
    let ids: std::collections::BTreeSet<i64> = product_ids.into_iter().collect();
    let mut locked = BTreeMap::new();
    for product_id in ids {
        let item: Option<StockItem> = sqlx::query_as(
            "SELECT product_id, quantity, ledger_version FROM stock_items WHERE product_id = $1 FOR UPDATE",
        )
        .bind(product_id)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(item) = item {
            locked.insert(product_id, item);
        }
    }
    Ok(locked)
}

/// Queues the item's level for the backend projection, with the current correlation ids.
pub async fn enqueue_level(
    conn: &mut PgConnection,
    item: &StockItem,
    now: NaiveDateTime,
) -> ApiResult<()> {
    let ids = correlation::current_ids();
    sqlx::query(
        "INSERT INTO stock_level_outbox (product_id, quantity, ledger_version, attempts, created_at, correlation_id, traceparent) \
         VALUES ($1, $2, $3, 0, $4, $5, $6)",
    )
    .bind(item.product_id)
    .bind(item.quantity)
    .bind(item.ledger_version)
    .bind(now)
    .bind(ids.as_ref().map(|ids| ids.request_id.clone()))
    .bind(correlation::current_traceparent())
    .execute(conn)
    .await?;
    Ok(())
}

/// Applies a change to a locked item: one movement, `ledger_version` + 1, one queued level.
///
/// # Errors
/// A change that would leave the item outside `0..=i32::MAX` (callers check first).
pub async fn record(
    conn: &mut PgConnection,
    item: &mut StockItem,
    change: &Change<'_>,
    now: NaiveDateTime,
) -> ApiResult<Movement> {
    let after = resulting(item, change.delta);
    let after = i32::try_from(after)
        .ok()
        .filter(|after| *after >= 0)
        .ok_or_else(|| {
            ApiError::Internal(format!(
                "Ledger change out of bounds for product {}",
                item.product_id
            ))
        })?;
    item.quantity = after;
    item.ledger_version += 1;
    sqlx::query(
        "UPDATE stock_items SET quantity = $2, ledger_version = $3, updated_at = $4 WHERE product_id = $1",
    )
    .bind(item.product_id)
    .bind(item.quantity)
    .bind(item.ledger_version)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    let movement: Movement = sqlx::query_as(concat!("INSERT INTO stock_movements (product_id, order_id, reservation_id, type, delta, quantity_after, actor, \
         reason, request_id, ledger_version, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) \
         RETURNING ", movement_columns!()))
    .bind(item.product_id)
    .bind(change.order_id)
    .bind(change.reservation_id)
    .bind(change.kind)
    .bind(change.delta)
    .bind(after)
    .bind(change.actor)
    .bind(change.reason)
    .bind(change.request_id)
    .bind(item.ledger_version)
    .bind(now)
    .fetch_one(&mut *conn)
    .await?;
    enqueue_level(conn, item, now).await?;
    Ok(movement)
}

/// Creates the item of a new product with `ledger_version` 1 and, for a positive quantity, an
/// `INITIAL_STOCK` movement. A concurrent create of the same product fails here.
///
/// # Errors
/// An integrity violation for an existing item; database failures.
pub async fn create(
    conn: &mut PgConnection,
    product_id: i64,
    quantity: i32,
    actor: &str,
    now: NaiveDateTime,
) -> ApiResult<StockItem> {
    sqlx::query(
        "INSERT INTO stock_items (product_id, quantity, ledger_version, created_at, updated_at) VALUES ($1, $2, 1, $3, $3)",
    )
    .bind(product_id)
    .bind(quantity)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    let item = StockItem {
        product_id,
        quantity,
        ledger_version: 1,
    };
    if quantity > 0 {
        sqlx::query(
            "INSERT INTO stock_movements (product_id, type, delta, quantity_after, actor, reason, ledger_version, created_at) \
             VALUES ($1, 'INITIAL_STOCK', $2, $2, $3, $4, 1, $5)",
        )
        .bind(product_id)
        .bind(quantity)
        .bind(actor)
        .bind(INITIAL_STOCK_REASON)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }
    enqueue_level(conn, &item, now).await?;
    Ok(item)
}

/// Adds received goods (purchase receipts and resellable returns) with actor
/// `warehouse-service`: 404 "Product N not found" without an item, 409 on overflow.
///
/// # Errors
/// See above; 503 before the ledger is initialised.
#[expect(
    clippy::too_many_arguments,
    reason = "one goods receipt: every argument is part of the movement"
)]
pub async fn receive(
    conn: &mut PgConnection,
    readiness: &Readiness,
    quantities: &BTreeMap<i64, i32>,
    kind: InventoryMovementType,
    order_id: Option<i64>,
    reason: &str,
    request_id: Uuid,
    now: NaiveDateTime,
) -> ApiResult<()> {
    readiness.require()?;
    let mut locked = lock_in_order(conn, quantities.keys().copied()).await?;
    for (product_id, quantity) in quantities {
        if *quantity <= 0 {
            return Err(ApiError::bad_request("Received quantity must be positive"));
        }
        let item = locked
            .get(product_id)
            .ok_or_else(|| ApiError::not_found(format!("Product {product_id} not found")))?;
        if resulting(item, *quantity) > i64::from(i32::MAX) {
            return Err(ApiError::conflict(MAXIMUM_EXCEEDED));
        }
    }
    for (product_id, quantity) in quantities {
        if let Some(item) = locked.get_mut(product_id) {
            record(
                conn,
                item,
                &Change {
                    kind,
                    delta: *quantity,
                    order_id,
                    reservation_id: None,
                    actor: RECEIPT_ACTOR,
                    reason,
                    request_id: Some(request_id),
                },
                now,
            )
            .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_ledger_answers_503_until_the_import_has_finished() {
        let readiness = Readiness::default();
        assert!(!readiness.is_ready());
        let error = readiness.require().unwrap_err();
        assert!(error.is_status(StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(error.message(), NOT_INITIALISED);
        readiness.mark_ready();
        assert!(readiness.is_ready());
        assert!(readiness.require().is_ok());
        readiness.wait().await;
        readiness.mark_ready();
        assert!(readiness.is_ready(), "marking twice is harmless");
    }

    #[tokio::test]
    async fn waiters_wake_up_when_the_ledger_becomes_ready() {
        let readiness = std::sync::Arc::new(Readiness::default());
        let waiter = tokio::spawn({
            let readiness = readiness.clone();
            async move { readiness.wait().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        readiness.mark_ready();
        waiter.await.unwrap();
    }

    #[test]
    fn resulting_quantities_never_overflow() {
        let item = |quantity| StockItem {
            product_id: 1,
            quantity,
            ledger_version: 1,
        };
        assert_eq!(resulting(&item(5), -7), -2);
        assert_eq!(
            resulting(&item(i32::MAX), i32::MAX),
            2 * i64::from(i32::MAX)
        );
        assert_eq!(resulting(&item(0), i32::MIN), i64::from(i32::MIN));
    }
}
