//! The parcel state machine (`ShipmentService`, `LegacyShipmentLines`).
//!
//! An order released to the warehouse becomes one parcel per location its lines were allocated
//! to. Every write to an order's parcels first locks the order's `order_locks` row, then the
//! parcel row. Each transition validates locally, mirrors the order's forward-only aggregate to
//! the backend, then persists, so a failed backend call leaves no local change. No backend call
//! is made while a transaction or a pooled connection is held: writes that move the backend run
//! through [`deferred::run`], which makes the call between two short transactions, and every
//! write to an order's parcels holds the order's in-process guard for its whole duration.

use std::collections::HashSet;

use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::PgConnection;

use crate::AppState;
use crate::backend::{Address, Order};
use crate::clock::delta;
use crate::domain::{Carrier, FulfilmentState, NotificationTemplate, OrderStatus, ShipmentStatus};
use crate::dto::{self, OrderDto, PageDto, finish};
use crate::error::{ApiError, ApiResult, TxError, TxResult};
use crate::fulfilment::aggregate;
use crate::fulfilment::allocator::{self, Line};
use crate::fulfilment::deferred::{self, PendingCall};
use crate::fulfilment::store::{self, OrderLock, Shipment, ShipmentDto};
use crate::notifications;

/// `lastActor` of a parcel that follows a cancellation made on the backend.
pub const SYSTEM_ACTOR: &str = "system";
pub const CANCELLED_BY_CUSTOMER: &str = "Order was cancelled by the customer";
const RECONCILE_BATCH: i64 = 100;
const ADOPT_AFTER_MINUTES: i64 = 2;
const CANCELLABLE: [ShipmentStatus; 2] = [ShipmentStatus::AwaitingPick, ShipmentStatus::Picked];

/// The order's lock row, the locked parcel and all parcels of the order (oldest first).
pub struct LockedOrder {
    pub lock: OrderLock,
    pub parcel_id: i64,
    pub parcels: Vec<Shipment>,
}

impl LockedOrder {
    #[must_use]
    pub fn parcel(&self) -> &Shipment {
        self.parcels
            .iter()
            .find(|p| p.id == self.parcel_id)
            .expect("the locked parcel is one of the order's parcels")
    }

    pub fn parcel_mut(&mut self) -> &mut Shipment {
        let id = self.parcel_id;
        self.parcels
            .iter_mut()
            .find(|p| p.id == id)
            .expect("the locked parcel is one of the order's parcels")
    }
}

#[must_use]
pub fn shipment_not_found() -> ApiError {
    ApiError::not_found("Shipment not found")
}

fn order_not_found() -> ApiError {
    ApiError::not_found("Order not found")
}

fn already_released() -> ApiError {
    ApiError::conflict("Order already has a shipment")
}

/// 409 `Cannot <action> a shipment in status <status>` unless the status is allowed.
///
/// # Errors
/// See above.
pub fn require(shipment: &Shipment, action: &str, allowed: &[ShipmentStatus]) -> ApiResult<()> {
    if allowed.contains(&shipment.status) {
        Ok(())
    } else {
        Err(ApiError::conflict(format!(
            "Cannot {action} a shipment in status {}",
            shipment.status
        )))
    }
}

/// Locks the parcel for a write: the order's lock first, then the parcel row.
///
/// # Errors
/// 404 for an unknown parcel; database failures.
pub async fn lock_order_of(conn: &mut PgConnection, id: i64) -> ApiResult<LockedOrder> {
    let order_id = store::order_id_of(conn, id)
        .await?
        .ok_or_else(shipment_not_found)?;
    let lock = store::lock_order(conn, order_id).await?;
    store::find_for_update(conn, id)
        .await?
        .ok_or_else(shipment_not_found)?;
    let parcels = store::by_order(conn, order_id).await?;
    if !parcels.iter().any(|p| p.id == id) {
        return Err(shipment_not_found());
    }
    Ok(LockedOrder {
        lock,
        parcel_id: id,
        parcels,
    })
}

/// # Errors
/// Backend failures.
pub async fn queue(state: &AppState, page: i32, size: i32) -> ApiResult<PageDto<OrderDto>> {
    Ok(dto::order_page(
        &state.backend.fulfilment_queue(page, size).await?,
    ))
}

/// Every location with its stocking, and the allocation of the order's merged lines.
async fn allocate(conn: &mut PgConnection, order: &Order) -> ApiResult<Vec<(String, Vec<Line>)>> {
    let locations = store::locations(conn).await?;
    let plan = allocator::allocate(&allocator::lines(order), &locations)?;
    if plan.is_empty() {
        return Err(ApiError::conflict("No active warehouse location"));
    }
    Ok(plan)
}

async fn create_parcels(
    state: &AppState,
    conn: &mut PgConnection,
    order: &Order,
    plan: &[(String, Vec<Line>)],
    actor: &str,
) -> ApiResult<Vec<Shipment>> {
    let mut parcels = Vec::new();
    for (location, lines) in plan {
        let units = lines.iter().map(|l| l.quantity).sum();
        let parcel = store::insert(
            conn,
            order.id,
            order.username(),
            location,
            units,
            actor,
            state.clock.now(),
        )
        .await?;
        for line in lines {
            store::insert_line(conn, parcel.id, line).await?;
        }
        parcels.push(parcel);
    }
    Ok(parcels)
}

/// Releases a PAID order: the backend moves to `AWAITING_PICK`, then one `AWAITING_PICK` parcel
/// per allocated location is created; a refusal creates no parcel. A release whose backend call
/// failed with 503 but reached the backend creates its parcels.
///
/// # Errors
/// 404/409/503 as described in README.md.
pub async fn create(state: &AppState, order_id: i64, actor: &str) -> ApiResult<ShipmentDto> {
    let order = state.backend.get_order(order_id).await?;
    if order.status != Some(OrderStatus::Paid) {
        return Err(ApiError::conflict(
            "Only PAID orders can be released to the warehouse",
        ));
    }
    let releasable = matches!(
        order.fulfilment_state,
        Some(FulfilmentState::None | FulfilmentState::AwaitingPick)
    );
    let _guard = state.order_guards.lock(order_id).await;
    {
        let mut conn = state.pool.acquire().await?;
        if !releasable || store::exists_for_order(&mut conn, order_id).await? {
            return Err(already_released());
        }
        allocate(&mut conn, &order).await?;
    }
    store::ensure_lock(&state.pool, order_id).await?;
    let order = &order;
    deferred::run(state, |mut tx| async move {
        let result = release(state, &mut tx, order, actor).await;
        (tx, result)
    })
    .await
}

async fn release(
    state: &AppState,
    conn: &mut PgConnection,
    order: &Order,
    actor: &str,
) -> TxResult<ShipmentDto> {
    let mut lock = store::lock_order(conn, order.id).await?;
    if store::exists_for_order(conn, order.id).await? {
        return Err(already_released().into());
    }
    let plan = allocate(conn, order).await?;
    if lock.mirrored_state != Some(FulfilmentState::AwaitingPick) {
        return Err(PendingCall::Release { order_id: order.id }.into());
    }
    let parcels = create_parcels(state, conn, order, &plan, actor).await?;
    store::set_mirrored(conn, &mut lock, FulfilmentState::AwaitingPick).await?;
    Ok(store::view_of(conn, &parcels[0]).await?)
}

/// The parcel follows a cancellation made on the backend.
pub(crate) async fn follow_cancellation(
    state: &AppState,
    conn: &mut PgConnection,
    parcel: &mut Shipment,
) -> ApiResult<()> {
    parcel.status = ShipmentStatus::Cancelled;
    parcel.cancelled_at = Some(state.clock.now());
    SYSTEM_ACTOR.clone_into(&mut parcel.last_actor);
    store::save(conn, parcel, state.clock.now()).await
}

/// Cancels every `AWAITING_PICK` or PICKED parcel of an order cancelled on the backend, under
/// the order lock. Returns the number of parcels cancelled.
async fn follow_cancellation_locked(
    state: &AppState,
    conn: &mut PgConnection,
    order_id: i64,
) -> ApiResult<usize> {
    let mut lock = store::lock_order(conn, order_id).await?;
    let mut cancelled = 0;
    for mut parcel in store::by_order(conn, order_id).await? {
        match parcel.status {
            ShipmentStatus::AwaitingPick | ShipmentStatus::Picked => {
                follow_cancellation(state, conn, &mut parcel).await?;
                tracing::info!(
                    "Shipment {} cancelled because order {order_id} was cancelled",
                    parcel.id
                );
                cancelled += 1;
            }
            ShipmentStatus::Packed | ShipmentStatus::Shipped => tracing::warn!(
                "Order {order_id} was cancelled but shipment {} is already {}; left unchanged",
                parcel.id,
                parcel.status
            ),
            _ => tracing::debug!(
                "Order {order_id} was cancelled; shipment {} is already {}",
                parcel.id,
                parcel.status
            ),
        }
    }
    if cancelled > 0 {
        store::set_mirrored(conn, &mut lock, FulfilmentState::Cancelled).await?;
    }
    Ok(cancelled)
}

/// Follows an `order.cancelled` event in the caller's transaction.
///
/// # Errors
/// Database failures.
pub async fn follow_order_cancellation(
    state: &AppState,
    conn: &mut PgConnection,
    order_id: i64,
) -> ApiResult<bool> {
    if !store::exists_for_order(conn, order_id).await? {
        tracing::debug!("Order {order_id} was cancelled before it reached the warehouse");
        return Ok(false);
    }
    Ok(follow_cancellation_locked(state, conn, order_id).await? > 0)
}

/// Safety net behind the event feed: cancels the unpacked parcels of orders the backend
/// reports as CANCELLED.
///
/// # Errors
/// Backend or database failures.
pub async fn reconcile_cancellations(state: &AppState) -> ApiResult<usize> {
    let awaiting: Vec<i64> = sqlx::query_scalar(
        "SELECT order_id FROM shipments WHERE status = 'AWAITING_PICK' ORDER BY id LIMIT $1",
    )
    .bind(RECONCILE_BATCH)
    .fetch_all(&state.pool)
    .await?;
    if awaiting.is_empty() {
        return Ok(0);
    }
    let mut order_ids = Vec::new();
    for id in awaiting {
        if !order_ids.contains(&id) {
            order_ids.push(id);
        }
    }
    let mut cancelled = 0;
    for order in state.backend.get_orders(&order_ids).await? {
        if order.fulfilment_state == Some(FulfilmentState::Cancelled) {
            let _guard = state.order_guards.lock(order.id).await;
            let mut tx = state.pool.begin().await?;
            let result = follow_cancellation_locked(state, &mut tx, order.id)
                .await
                .map_err(TxError::from);
            cancelled += finish(tx, result).await?;
        }
    }
    Ok(cancelled)
}

/// Creates the missing parcels of orders the backend reports as `AWAITING_PICK` without a
/// shipment (older than two minutes). The backend is not called.
///
/// # Errors
/// Backend or database failures.
pub async fn adopt_released_orders(state: &AppState) -> ApiResult<usize> {
    let cutoff = state.clock.now() - chrono::TimeDelta::minutes(ADOPT_AFTER_MINUTES);
    let mut adopted = 0;
    for order in state
        .backend
        .orders_awaiting_pick(0, i32::try_from(RECONCILE_BATCH).unwrap_or(100))
        .await?
        .content
    {
        let Some(updated_at) = order.updated_at else {
            continue;
        };
        let _guard = state.order_guards.lock(order.id).await;
        {
            let mut conn = state.pool.acquire().await?;
            if updated_at > cutoff || store::exists_for_order(&mut conn, order.id).await? {
                continue;
            }
        }
        store::ensure_lock(&state.pool, order.id).await?;
        let mut tx = state.pool.begin().await?;
        let result = adopt(state, &mut tx, &order).await.map_err(TxError::from);
        match finish(tx, result).await {
            Ok(true) => {
                tracing::warn!(
                    "Adopted order {}: it was released to the warehouse without a shipment",
                    order.id
                );
                adopted += 1;
            }
            Ok(false) => {}
            Err(ApiError::Integrity(_)) => {
                tracing::debug!("Order {} got its shipment concurrently", order.id);
            }
            Err(error @ (ApiError::Message { .. } | ApiError::Stock { .. })) => {
                tracing::warn!("Order {} cannot be adopted: {}", order.id, error.message());
            }
            Err(error) => return Err(error),
        }
    }
    Ok(adopted)
}

async fn adopt(state: &AppState, conn: &mut PgConnection, order: &Order) -> ApiResult<bool> {
    let mut lock = store::lock_order(conn, order.id).await?;
    if store::exists_for_order(conn, order.id).await? {
        return Ok(false);
    }
    let plan = allocate(conn, order).await?;
    create_parcels(state, conn, order, &plan, SYSTEM_ACTOR).await?;
    let target = aggregate::target(lock.mirrored_state, FulfilmentState::AwaitingPick);
    store::set_mirrored(conn, &mut lock, target).await?;
    Ok(true)
}

/// Parcels oldest first, optionally by status; pre-1.5.0 lines are filled first.
///
/// # Errors
/// Database failures.
pub async fn list(
    state: &AppState,
    status: Option<ShipmentStatus>,
    page: i64,
    size: i64,
) -> ApiResult<PageDto<ShipmentDto>> {
    let (parcels, total) = {
        let mut conn = state.pool.acquire().await?;
        let parcels = sqlx::query_as::<_, Shipment>(concat!(
            "SELECT ",
            crate::fulfilment::store::shipment_columns!(),
            " FROM shipments WHERE ($3::text IS NULL OR status = $3) \
             ORDER BY created_at, id LIMIT $1 OFFSET $2"
        ))
        .bind(size)
        .bind(page * size)
        .bind(status)
        .fetch_all(&mut *conn)
        .await?;
        let total = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM shipments WHERE ($1::text IS NULL OR status = $1)",
        )
        .bind(status)
        .fetch_one(&mut *conn)
        .await?;
        (parcels, total)
    };
    fill_legacy_lines(state, &parcels).await?;
    let mut conn = state.pool.acquire().await?;
    let views = store::views(&mut conn, &parcels).await?;
    Ok(PageDto::new(views, page, size, total))
}

async fn find(state: &AppState, id: i64) -> ApiResult<Shipment> {
    let mut conn = state.pool.acquire().await?;
    store::find(&mut conn, id)
        .await?
        .ok_or_else(shipment_not_found)
}

/// One parcel as stored; reads never change a parcel's state.
///
/// # Errors
/// 404 for an unknown parcel.
pub async fn get(state: &AppState, id: i64) -> ApiResult<ShipmentDto> {
    let parcel = find(state, id).await?;
    fill_legacy_lines(state, std::slice::from_ref(&parcel)).await?;
    let mut conn = state.pool.acquire().await?;
    store::view_of(&mut conn, &parcel).await
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PickListItemDto {
    pub product_id: i64,
    pub product_name: Option<String>,
    pub category: Option<String>,
    pub quantity: i32,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PickListDto {
    pub shipment_id: i64,
    pub order_id: i64,
    pub status: ShipmentStatus,
    pub total_units: i32,
    pub shipping_address: Option<Address>,
    pub items: Vec<PickListItemDto>,
}

/// The parcel's lines grouped by product and sorted by category, then name.
///
/// # Errors
/// 404 for an unknown parcel; backend failures.
pub async fn pick_list(state: &AppState, id: i64) -> ApiResult<PickListDto> {
    let shipment = find(state, id).await?;
    let order = state.backend.get_order(shipment.order_id).await?;
    let mut items: Vec<PickListItemDto> = if shipment.lines_pending {
        allocator::lines(&order)
            .into_iter()
            .map(|line| PickListItemDto {
                product_id: line.product_id,
                product_name: line.product_name,
                category: line.category,
                quantity: line.quantity,
            })
            .collect()
    } else {
        let mut conn = state.pool.acquire().await?;
        store::lines_of(&mut conn, id)
            .await?
            .into_iter()
            .map(|line| PickListItemDto {
                product_id: line.product_id,
                product_name: Some(line.product_name),
                category: line.category,
                quantity: line.quantity,
            })
            .collect()
    };
    let lower = |value: &Option<String>| value.as_deref().unwrap_or("").to_lowercase();
    items.sort_by(|a, b| {
        lower(&a.category)
            .cmp(&lower(&b.category))
            .then_with(|| lower(&a.product_name).cmp(&lower(&b.product_name)))
    });
    Ok(PickListDto {
        shipment_id: shipment.id,
        order_id: shipment.order_id,
        status: shipment.status,
        total_units: items.iter().map(|i| i.quantity).sum(),
        shipping_address: order.shipping_address,
        items,
    })
}

/// Mirrors the order's aggregate as it will be once the locked parcel is in `next`. When the
/// backend has to move forward, this asks [`deferred::run`] for the calls (one step each) and
/// the transition runs again once the backend has the state; otherwise nothing is called.
async fn mirror(
    conn: &mut PgConnection,
    order: &mut LockedOrder,
    next: ShipmentStatus,
) -> TxResult<()> {
    let statuses: Vec<ShipmentStatus> = order
        .parcels
        .iter()
        .map(|p| {
            if p.id == order.parcel_id {
                next
            } else {
                p.status
            }
        })
        .collect();
    let last = order.lock.mirrored_state;
    let target = aggregate::target(last, aggregate::aggregate(&statuses));
    let steps = aggregate::steps(last, target);
    if !steps.is_empty() {
        return Err(PendingCall::Mirror {
            order_id: order.parcel().order_id,
            steps,
            target,
        }
        .into());
    }
    store::set_mirrored(conn, &mut order.lock, target).await?;
    Ok(())
}

/// Validates, mirrors, applies and saves one parcel transition.
#[expect(
    clippy::too_many_arguments,
    reason = "one transition: validate, mirror to the backend, apply and save"
)]
pub async fn transition(
    state: &AppState,
    conn: &mut PgConnection,
    order: &mut LockedOrder,
    action: &str,
    from: ShipmentStatus,
    to: ShipmentStatus,
    actor: &str,
    apply: impl FnOnce(&mut Shipment),
) -> TxResult<ShipmentDto> {
    require(order.parcel(), action, &[from])?;
    mirror(conn, order, to).await?;
    let now = state.clock.now();
    let parcel = order.parcel_mut();
    parcel.status = to;
    apply(parcel);
    parcel.last_actor = actor.to_owned();
    store::save(conn, parcel, now).await?;
    Ok(store::view_of(conn, order.parcel()).await?)
}

/// Runs a locked transition under the order's guard, its backend calls between transactions.
async fn locked_transition(
    state: &AppState,
    id: i64,
    action: &str,
    from: ShipmentStatus,
    to: ShipmentStatus,
    actor: &str,
    apply: impl Fn(&mut Shipment),
) -> ApiResult<ShipmentDto> {
    let _guard = deferred::guard_parcel(state, id).await?;
    let apply = &apply;
    deferred::run(state, |mut tx| async move {
        let result = async {
            let mut order = lock_order_of(&mut tx, id).await?;
            transition(state, &mut tx, &mut order, action, from, to, actor, apply).await
        }
        .await;
        (tx, result)
    })
    .await
}

/// # Errors
/// 404/409/503.
pub async fn pick(state: &AppState, id: i64, actor: &str) -> ApiResult<ShipmentDto> {
    let now = state.clock.now();
    locked_transition(
        state,
        id,
        "pick",
        ShipmentStatus::AwaitingPick,
        ShipmentStatus::Picked,
        actor,
        |parcel| parcel.picked_at = Some(now),
    )
    .await
}

/// # Errors
/// 404/409/503.
pub async fn pack(
    state: &AppState,
    id: i64,
    weight_kg: Decimal,
    actor: &str,
) -> ApiResult<ShipmentDto> {
    let now = state.clock.now();
    locked_transition(
        state,
        id,
        "pack",
        ShipmentStatus::Picked,
        ShipmentStatus::Packed,
        actor,
        |parcel| {
            parcel.weight_kg = Some(weight_kg);
            parcel.packed_at = Some(now);
        },
    )
    .await
}

/// PACKED to SHIPPED in the caller's transaction, plus the `ORDER_SHIPPED` notification.
/// `simulated` marks a hand-over to the simulated carrier.
///
/// # Errors
/// 400 for a tracking number in the wrong format; 404/409/503.
pub async fn ship_in(
    state: &AppState,
    conn: &mut PgConnection,
    id: i64,
    carrier: Carrier,
    tracking_number: &str,
    simulated: bool,
    actor: &str,
) -> TxResult<(ShipmentDto, Shipment)> {
    let mut order = lock_order_of(conn, id).await?;
    let now = state.clock.now();
    let number = tracking_number.to_owned();
    let dto = transition(
        state,
        conn,
        &mut order,
        "ship",
        ShipmentStatus::Packed,
        ShipmentStatus::Shipped,
        actor,
        |parcel| {
            parcel.carrier = Some(carrier);
            parcel.tracking_number = Some(number);
            parcel.simulated = simulated;
            parcel.shipped_at = Some(now);
        },
    )
    .await?;
    let parcel = order.parcel().clone();
    notifications::enqueue(
        conn,
        &notifications::carrier_update(
            &parcel.username,
            NotificationTemplate::OrderShipped,
            parcel.order_id,
            parcel.carrier,
            parcel.tracking_number.as_deref(),
        ),
        state.clock.now(),
    )
    .await?;
    Ok((dto, parcel))
}

/// The tracking number trimmed and upper-cased; 400 unless it has the carrier's format.
///
/// # Errors
/// See above.
pub fn normalise_tracking_number(carrier: Carrier, raw: &str) -> ApiResult<String> {
    let number = raw.trim().to_uppercase();
    if carrier.accepts_tracking_number(&number) {
        Ok(number)
    } else {
        Err(ApiError::bad_request(format!(
            "Tracking number for {carrier} must be {}",
            carrier.tracking_format()
        )))
    }
}

/// SHIPPED to DELIVERED in the caller's transaction; the customer is emailed once, when the
/// order's last parcel is delivered.
///
/// # Errors
/// 404/409/503.
pub async fn deliver_in(
    state: &AppState,
    conn: &mut PgConnection,
    id: i64,
    actor: &str,
) -> TxResult<(ShipmentDto, Shipment)> {
    let mut order = lock_order_of(conn, id).await?;
    let now = state.clock.now();
    let dto = transition(
        state,
        conn,
        &mut order,
        "deliver",
        ShipmentStatus::Shipped,
        ShipmentStatus::Delivered,
        actor,
        |parcel| parcel.delivered_at = Some(now),
    )
    .await?;
    let parcel = order.parcel().clone();
    // This parcel was the order's last one on its way: the backend has just been (or, when an
    // earlier attempt failed after the backend call, already was) moved to DELIVERED.
    let statuses: Vec<ShipmentStatus> = order.parcels.iter().map(|p| p.status).collect();
    if aggregate::aggregate(&statuses) == FulfilmentState::Delivered
        && order.lock.mirrored_state == Some(FulfilmentState::Delivered)
    {
        notifications::enqueue(
            conn,
            &notifications::delivered(&parcel.username, parcel.order_id),
            state.clock.now(),
        )
        .await?;
    }
    Ok((dto, parcel))
}

/// Cancels the order on the backend, then every `AWAITING_PICK` or PICKED parcel of it;
/// refused while another parcel of the order is already packed or later.
///
/// # Errors
/// 404/409/503.
pub async fn cancel(state: &AppState, id: i64, actor: &str) -> ApiResult<ShipmentDto> {
    let _guard = deferred::guard_parcel(state, id).await?;
    deferred::run(state, |mut tx| async move {
        let result: TxResult<ShipmentDto> = async {
            let tx = &mut tx;
            let mut order = lock_order_of(tx, id).await?;
            require(order.parcel(), "cancel", &CANCELLABLE)?;
            let order_id = order.parcel().order_id;
            for sibling in &order.parcels {
                if sibling.status != ShipmentStatus::Cancelled
                    && !CANCELLABLE.contains(&sibling.status)
                {
                    return Err(ApiError::conflict(format!(
                        "Cannot cancel order {order_id}: its parcel from {} is already {}",
                        sibling.location_code, sibling.status
                    ))
                    .into());
                }
            }
            if order.lock.mirrored_state != Some(FulfilmentState::Cancelled) {
                return Err(PendingCall::WarehouseCancel { order_id }.into());
            }
            // Cancelled on the backend: by this cancel, a retried one, or the customer.
            for parcel in &mut order.parcels {
                if CANCELLABLE.contains(&parcel.status) {
                    parcel.status = ShipmentStatus::Cancelled;
                    parcel.cancelled_at = Some(state.clock.now());
                    parcel.last_actor = actor.to_owned();
                    store::save(tx, parcel, state.clock.now()).await?;
                }
            }
            store::set_mirrored(tx, &mut order.lock, FulfilmentState::Cancelled).await?;
            Ok(store::view_of(tx, order.parcel()).await?)
        }
        .await;
        (tx, result)
    })
    .await
}

/// All parcels of an order, oldest first; empty when the caller's order is not released yet.
/// Unknown orders and other customers' orders are 404 "Order not found".
///
/// # Errors
/// See above; backend failures.
pub async fn order_shipments(
    state: &AppState,
    order_id: i64,
    username: &str,
    admin: bool,
) -> ApiResult<Vec<ShipmentDto>> {
    let parcels = {
        let mut conn = state.pool.acquire().await?;
        store::by_order(&mut conn, order_id).await?
    };
    if let Some(first) = parcels.first() {
        if !admin && first.username != username {
            return Err(order_not_found());
        }
        fill_legacy_lines(state, &parcels).await?;
        let mut conn = state.pool.acquire().await?;
        return store::views(&mut conn, &parcels).await;
    }
    let order = state.backend.get_order(order_id).await?;
    if !admin && order.username() != username {
        return Err(order_not_found());
    }
    Ok(Vec::new())
}

/// The order's first parcel.
///
/// # Errors
/// 404 "Shipment not found" before the release; see [`order_shipments`].
pub async fn track_order(
    state: &AppState,
    order_id: i64,
    username: &str,
    admin: bool,
) -> ApiResult<ShipmentDto> {
    order_shipments(state, order_id, username, admin)
        .await?
        .into_iter()
        .next()
        .ok_or_else(shipment_not_found)
}

/// Fills the lines of the pre-1.5.0 parcels among `parcels` from the order snapshots (read
/// outside any transaction), each order in its own short transaction under its lock. A
/// backend outage leaves them pending.
///
/// # Errors
/// Database failures.
pub async fn fill_legacy_lines(state: &AppState, parcels: &[Shipment]) -> ApiResult<()> {
    let mut order_ids: Vec<i64> = Vec::new();
    for parcel in parcels.iter().filter(|p| p.lines_pending) {
        if !order_ids.contains(&parcel.order_id) && order_ids.len() < 100 {
            order_ids.push(parcel.order_id);
        }
    }
    if order_ids.is_empty() {
        return Ok(());
    }
    let orders = match state.backend.get_orders(&order_ids).await {
        Ok(orders) => orders,
        Err(error) => {
            tracing::debug!("Legacy shipment lines not filled: {}", error.message());
            return Ok(());
        }
    };
    for order in orders {
        store::ensure_lock(&state.pool, order.id).await?;
        let mut tx = state.pool.begin().await?;
        let result = fill_locked(&mut tx, &order).await.map_err(TxError::from);
        finish(tx, result).await?;
    }
    Ok(())
}

async fn fill_locked(conn: &mut PgConnection, order: &Order) -> ApiResult<()> {
    store::lock_order(conn, order.id).await?;
    for parcel in store::by_order(conn, order.id).await? {
        if !parcel.lines_pending {
            continue;
        }
        for line in allocator::lines(order) {
            store::insert_line(conn, parcel.id, &line).await?;
        }
        store::mark_lines_filled(conn, parcel.id).await?;
        tracing::info!(
            "Filled the lines of shipment {} (order {}) from the order snapshot",
            parcel.id,
            order.id
        );
    }
    Ok(())
}

/// One batch of pending legacy parcels. Returns the number that were pending.
///
/// # Errors
/// Database failures.
pub async fn fill_pending_batch(state: &AppState) -> ApiResult<usize> {
    let pending: Vec<Shipment> = sqlx::query_as(concat!(
        "SELECT ",
        crate::fulfilment::store::shipment_columns!(),
        " FROM shipments WHERE lines_pending ORDER BY id LIMIT 100"
    ))
    .fetch_all(&state.pool)
    .await?;
    fill_legacy_lines(state, &pending).await?;
    Ok(pending.len())
}

/// The reconciler run: cancellations, adoptions, legacy lines. A backend outage skips it.
pub async fn reconcile(state: &AppState) {
    let result = async {
        reconcile_cancellations(state).await?;
        adopt_released_orders(state).await?;
        fill_pending_batch(state).await?;
        Ok::<_, ApiError>(())
    }
    .await;
    if let Err(error) = result {
        tracing::warn!("Shipment reconciliation skipped: {}", error.message());
    }
}

/// Distinct order ids in first-appearance order.
#[must_use]
pub fn distinct(ids: impl IntoIterator<Item = i64>) -> Vec<i64> {
    let mut seen = HashSet::new();
    ids.into_iter().filter(|id| seen.insert(*id)).collect()
}

/// The age after which a reservation or a release counts as abandoned, as a chrono delta.
#[must_use]
pub fn age(duration: std::time::Duration) -> chrono::TimeDelta {
    delta(duration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    fn shipment(status: ShipmentStatus) -> Shipment {
        let at = chrono::NaiveDateTime::parse_from_str("2026-11-10T12:00:00", "%Y-%m-%dT%H:%M:%S")
            .unwrap();
        Shipment {
            id: 1,
            order_id: 7,
            username: "client".into(),
            location_code: "KRK".into(),
            lines_pending: false,
            total_units: 1,
            status,
            carrier: None,
            tracking_number: None,
            simulated: false,
            weight_kg: None,
            created_by: "warehouse".into(),
            last_actor: "warehouse".into(),
            version: 0,
            created_at: at,
            updated_at: at,
            picked_at: None,
            packed_at: None,
            shipped_at: None,
            delivered_at: None,
            cancelled_at: None,
        }
    }

    #[test]
    fn transitions_outside_the_allowed_statuses_answer_409() {
        let packed = shipment(ShipmentStatus::Packed);
        assert!(require(&packed, "ship", &[ShipmentStatus::Packed]).is_ok());
        assert!(
            require(
                &packed,
                "ship",
                &[ShipmentStatus::Picked, ShipmentStatus::Packed]
            )
            .is_ok()
        );
        let error = require(&packed, "pick", &[ShipmentStatus::AwaitingPick]).unwrap_err();
        assert!(error.is_status(StatusCode::CONFLICT));
        assert_eq!(error.message(), "Cannot pick a shipment in status PACKED");
        assert!(require(&packed, "anything", &[]).is_err());
        assert_eq!(
            CANCELLABLE,
            [ShipmentStatus::AwaitingPick, ShipmentStatus::Picked]
        );
    }

    #[test]
    fn tracking_numbers_are_trimmed_and_upper_cased_before_the_format_check() {
        assert_eq!(
            normalise_tracking_number(Carrier::Ups, " 1z999aa10123456784\n").unwrap(),
            "1Z999AA10123456784"
        );
        assert_eq!(
            normalise_tracking_number(Carrier::Dhl, "1234567890").unwrap(),
            "1234567890"
        );
        let error = normalise_tracking_number(Carrier::Dhl, "12345").unwrap_err();
        assert!(error.is_status(StatusCode::BAD_REQUEST));
        assert_eq!(error.message(), "Tracking number for DHL must be 10 digits");
        let error = normalise_tracking_number(Carrier::Inpost, "").unwrap_err();
        assert_eq!(
            error.message(),
            "Tracking number for INPOST must be 24 digits"
        );
        let error = normalise_tracking_number(Carrier::Ups, "1Z 999AA1012345678").unwrap_err();
        assert_eq!(
            error.message(),
            "Tracking number for UPS must be 1Z followed by 16 upper-case letters or digits"
        );
    }

    #[test]
    fn distinct_keeps_the_first_appearance_order() {
        assert_eq!(distinct([3, 1, 3, 2, 1]), [3, 1, 2]);
        assert_eq!(distinct(Vec::new()), Vec::<i64>::new());
    }

    #[test]
    fn ages_convert_and_saturate() {
        assert_eq!(
            age(std::time::Duration::from_mins(2)),
            chrono::TimeDelta::minutes(2)
        );
        assert_eq!(age(std::time::Duration::MAX), chrono::TimeDelta::MAX);
    }

    #[test]
    fn the_locked_parcel_is_found_among_the_order_parcels() {
        let mut first = shipment(ShipmentStatus::AwaitingPick);
        first.id = 10;
        let mut second = shipment(ShipmentStatus::Picked);
        second.id = 11;
        let mut order = LockedOrder {
            lock: OrderLock {
                order_id: 7,
                mirrored_state: None,
            },
            parcel_id: 11,
            parcels: vec![first, second],
        };
        assert_eq!(order.parcel().status, ShipmentStatus::Picked);
        order.parcel_mut().total_units = 5;
        assert_eq!(order.parcels[1].total_units, 5);
        assert_eq!(shipment_not_found().message(), "Shipment not found");
        assert_eq!(order_not_found().message(), "Order not found");
        assert!(already_released().is_status(StatusCode::CONFLICT));
    }
}
