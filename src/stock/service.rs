//! The stock commands and reads the backend calls on `/internal/v1/stock` (`StockService`).
//! Every operation answers 503 until the ledger is initialised.

use std::collections::BTreeMap;

use axum::http::StatusCode;
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::AppState;
use crate::bugs::Bug;
use crate::correlation;
use crate::domain::{InventoryMovementType, ReservationStatus};
use crate::dto::{PageDto, finish};
use crate::error::{ApiError, ApiResult, TxError, TxResult};
use crate::extract::rules::{self, Errors};
use crate::json::ldt;
use crate::stock::ledger::{self, Change, MAXIMUM_EXCEEDED, Movement, StockItem};

const ORDER_DEDUCTION: &str = "Order deduction";
const RESERVATION_RELEASED: &str = "Reservation released";
pub const RESERVATION_EXPIRED: &str = "Reservation expired unconfirmed";
const SYSTEM_ACTOR: &str = "system";
const RESERVATION_NOT_FOUND: &str = "Reservation not found";
const DIFFERENT_LINES: &str = "reservationId already used with different lines";
const ALREADY_RELEASED: &str = "Reservation already released";
const RESERVED_CONCURRENTLY: &str = "Reservation was created concurrently; release it again";
/// The username of a release tombstone: no reserve ever arrived to name the buyer.
const TOMBSTONE_USER: &str = "system";

fn stock_error(
    status: StatusCode,
    message: impl Into<String>,
    product_id: Option<i64>,
) -> ApiError {
    ApiError::Stock {
        status,
        message: message.into(),
        product_id,
    }
}

fn product_not_found() -> ApiError {
    ApiError::not_found("Product not found")
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StockLineRequest {
    pub product_id: Option<i64>,
    pub quantity: Option<i32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReserveRequest {
    pub reservation_id: Option<Uuid>,
    pub username: Option<String>,
    pub lines: Option<Vec<Option<StockLineRequest>>>,
}

impl ReserveRequest {
    /// # Errors
    /// The bean-validation errors of `ReserveStockRequestDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        rules::not_null(
            &mut errors,
            "reservationId",
            self.reservation_id.as_ref(),
            rules::MUST_NOT_BE_NULL,
        );
        rules::not_blank(
            &mut errors,
            "username",
            self.username.as_deref(),
            rules::MUST_NOT_BE_BLANK,
        );
        rules::max_len(
            &mut errors,
            "username",
            self.username.as_deref(),
            255,
            &rules::size_between(0, 255),
        );
        match &self.lines {
            None => errors.push(("lines".into(), rules::MUST_NOT_BE_EMPTY.into())),
            Some(lines) if lines.is_empty() => {
                errors.push(("lines".into(), rules::MUST_NOT_BE_EMPTY.into()));
            }
            Some(lines) => {
                if lines.len() > 100 {
                    errors.push(("lines".into(), rules::size_between(0, 100)));
                }
                for (index, line) in lines.iter().enumerate() {
                    match line {
                        None => {
                            errors
                                .push((format!("lines[{index}]"), rules::MUST_NOT_BE_NULL.into()));
                        }
                        Some(line) => validate_line(&mut errors, &format!("lines[{index}]"), line),
                    }
                }
            }
        }
        rules::finish(errors)
    }
}

fn validate_line(errors: &mut Errors, prefix: &str, line: &StockLineRequest) {
    match line.product_id {
        None => errors.push((
            format!("{prefix}.productId"),
            rules::MUST_NOT_BE_NULL.into(),
        )),
        Some(id) if id <= 0 => errors.push((
            format!("{prefix}.productId"),
            rules::MUST_BE_POSITIVE.into(),
        )),
        Some(_) => {}
    }
    match line.quantity {
        None => errors.push((format!("{prefix}.quantity"), rules::MUST_NOT_BE_NULL.into())),
        Some(quantity) if quantity <= 0 => {
            errors.push((format!("{prefix}.quantity"), rules::MUST_BE_POSITIVE.into()));
        }
        Some(_) => {}
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfirmRequest {
    pub order_id: Option<i64>,
}

impl ConfirmRequest {
    /// # Errors
    /// `@NotNull @Positive orderId`.
    pub fn validate(&self) -> ApiResult<i64> {
        match self.order_id {
            None => Err(ApiError::validation("orderId", rules::MUST_NOT_BE_NULL)),
            Some(id) if id <= 0 => Err(ApiError::validation("orderId", rules::MUST_BE_POSITIVE)),
            Some(id) => Ok(id),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdjustmentRequest {
    pub product_id: Option<i64>,
    pub delta: Option<i32>,
    pub reason: Option<String>,
    pub request_id: Option<Uuid>,
    pub actor: Option<String>,
}

impl AdjustmentRequest {
    /// # Errors
    /// The bean-validation errors of `StockAdjustmentRequestDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        match self.product_id {
            None => errors.push(("productId".into(), rules::MUST_NOT_BE_NULL.into())),
            Some(id) if id <= 0 => {
                errors.push(("productId".into(), rules::MUST_BE_POSITIVE.into()));
            }
            Some(_) => {}
        }
        rules::not_null(
            &mut errors,
            "delta",
            self.delta.as_ref(),
            rules::MUST_NOT_BE_NULL,
        );
        rules::not_blank(
            &mut errors,
            "reason",
            self.reason.as_deref(),
            rules::MUST_NOT_BE_BLANK,
        );
        rules::max_len(
            &mut errors,
            "reason",
            self.reason.as_deref(),
            500,
            &rules::size_between(0, 500),
        );
        rules::not_null(
            &mut errors,
            "requestId",
            self.request_id.as_ref(),
            rules::MUST_NOT_BE_NULL,
        );
        rules::not_blank(
            &mut errors,
            "actor",
            self.actor.as_deref(),
            rules::MUST_NOT_BE_BLANK,
        );
        rules::max_len(
            &mut errors,
            "actor",
            self.actor.as_deref(),
            255,
            &rules::size_between(0, 255),
        );
        rules::finish(errors)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitialStockRequest {
    pub initial_quantity: Option<i32>,
    pub actor: Option<String>,
    pub request_id: Option<Uuid>,
}

impl InitialStockRequest {
    /// # Errors
    /// The bean-validation errors of `InitialStockRequestDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        match self.initial_quantity {
            None => errors.push(("initialQuantity".into(), rules::MUST_NOT_BE_NULL.into())),
            Some(quantity) if quantity < 0 => {
                errors.push((
                    "initialQuantity".into(),
                    rules::MUST_BE_POSITIVE_OR_ZERO.into(),
                ));
            }
            Some(_) => {}
        }
        rules::not_blank(
            &mut errors,
            "actor",
            self.actor.as_deref(),
            rules::MUST_NOT_BE_BLANK,
        );
        rules::max_len(
            &mut errors,
            "actor",
            self.actor.as_deref(),
            255,
            &rules::size_between(0, 255),
        );
        rules::finish(errors)
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReservedLineDto {
    pub product_id: i64,
    pub quantity_after: i32,
    pub ledger_version: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReservationDto {
    pub reservation_id: Uuid,
    pub lines: Vec<ReservedLineDto>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleasedReservationDto {
    pub reservation_id: Uuid,
    pub status: ReservationStatus,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StockItemDto {
    pub product_id: i64,
    pub quantity: i32,
    pub ledger_version: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryMovementDto {
    pub id: i64,
    pub product_id: i64,
    pub order_id: Option<i64>,
    #[serde(rename = "type")]
    pub kind: InventoryMovementType,
    pub delta: i32,
    pub quantity_after: i32,
    pub actor: String,
    pub reason: String,
    pub request_id: Option<Uuid>,
    #[serde(with = "ldt")]
    pub created_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StockAdjustmentDto {
    pub id: i64,
    pub product_id: i64,
    pub order_id: Option<i64>,
    #[serde(rename = "type")]
    pub kind: InventoryMovementType,
    pub delta: i32,
    pub quantity_after: i32,
    pub actor: String,
    pub reason: String,
    pub request_id: Option<Uuid>,
    #[serde(with = "ldt")]
    pub created_at: NaiveDateTime,
    pub ledger_version: i64,
}

fn movement_dto(movement: Movement) -> InventoryMovementDto {
    InventoryMovementDto {
        id: movement.id,
        product_id: movement.product_id,
        order_id: movement.order_id,
        kind: movement.kind,
        delta: movement.delta,
        quantity_after: movement.quantity_after,
        actor: movement.actor,
        reason: movement.reason,
        request_id: movement.request_id,
        created_at: movement.created_at,
    }
}

/// The movement plus the ledger version it left (0 for imported movements, which the
/// backend projection never applies).
fn adjustment_dto(movement: Movement) -> StockAdjustmentDto {
    StockAdjustmentDto {
        ledger_version: movement.ledger_version.unwrap_or(0),
        id: movement.id,
        product_id: movement.product_id,
        order_id: movement.order_id,
        kind: movement.kind,
        delta: movement.delta,
        quantity_after: movement.quantity_after,
        actor: movement.actor,
        reason: movement.reason,
        request_id: movement.request_id,
        created_at: movement.created_at,
    }
}

fn item_dto(item: &StockItem) -> StockItemDto {
    StockItemDto {
        product_id: item.product_id,
        quantity: item.quantity,
        ledger_version: item.ledger_version,
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct Reservation {
    status: ReservationStatus,
    order_id: Option<i64>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct ReservationLine {
    product_id: i64,
    quantity: i32,
    quantity_after: i32,
    ledger_version: i64,
}

async fn reservation_lines(conn: &mut PgConnection, id: Uuid) -> ApiResult<Vec<ReservationLine>> {
    Ok(sqlx::query_as(
        "SELECT product_id, quantity, quantity_after, ledger_version FROM stock_reservation_lines \
         WHERE reservation_id = $1 ORDER BY product_id",
    )
    .bind(id)
    .fetch_all(conn)
    .await?)
}

async fn reservation_dto(conn: &mut PgConnection, id: Uuid) -> ApiResult<ReservationDto> {
    Ok(ReservationDto {
        reservation_id: id,
        lines: reservation_lines(conn, id)
            .await?
            .into_iter()
            .map(|line| ReservedLineDto {
                product_id: line.product_id,
                quantity_after: line.quantity_after,
                ledger_version: line.ledger_version,
            })
            .collect(),
    })
}

async fn lock_reservation(conn: &mut PgConnection, id: Uuid) -> ApiResult<Option<Reservation>> {
    Ok(sqlx::query_as(
        "SELECT status, order_id FROM stock_reservations WHERE reservation_id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(conn)
    .await?)
}

/// Deducts every line in one transaction: the items are locked in product id order, every
/// line is checked, then every line is deducted. A repeat with the same id and lines returns
/// the stored reservation.
///
/// # Errors
/// 400/404/409/503 as listed in README.md.
#[expect(
    clippy::too_many_lines,
    reason = "validate, lock and persist in one transaction"
)]
pub async fn reserve(state: &AppState, request: &ReserveRequest) -> ApiResult<ReservationDto> {
    state.readiness.require()?;
    let reservation_id = request.reservation_id.unwrap_or_default();
    let username = request.username.clone().unwrap_or_default();
    let mut requested: BTreeMap<i64, i32> = BTreeMap::new();
    for line in request.lines.iter().flatten().flatten() {
        let product_id = line.product_id.unwrap_or_default();
        if requested
            .insert(product_id, line.quantity.unwrap_or_default())
            .is_some()
        {
            return Err(ApiError::bad_request(format!(
                "Product {product_id} is listed more than once"
            )));
        }
    }
    let mut tx = state.pool.begin().await?;
    let result: TxResult<ReservationDto> = async {
        let mut locked = ledger::lock_in_order(&mut tx, requested.keys().copied()).await?;
        let existing: Option<Reservation> = sqlx::query_as(
            "SELECT status, order_id FROM stock_reservations WHERE reservation_id = $1",
        )
        .bind(reservation_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(existing) = existing {
            if existing.status == ReservationStatus::Released {
                return Err(stock_error(StatusCode::CONFLICT, ALREADY_RELEASED, None).into());
            }
            let stored: BTreeMap<i64, i32> = reservation_lines(&mut tx, reservation_id)
                .await?
                .into_iter()
                .fold(BTreeMap::new(), |mut map, line| {
                    *map.entry(line.product_id).or_insert(0) += line.quantity;
                    map
                });
            if stored != requested {
                return Err(stock_error(StatusCode::CONFLICT, DIFFERENT_LINES, None).into());
            }
            return Ok(reservation_dto(&mut tx, reservation_id).await?);
        }
        for product_id in requested.keys() {
            if !locked.contains_key(product_id) {
                return Err(stock_error(
                    StatusCode::NOT_FOUND,
                    format!("Product {product_id} not found"),
                    Some(*product_id),
                )
                .into());
            }
        }
        for (product_id, quantity) in &requested {
            // Bug mode B28.
            let short = if crate::bugs::on(Bug::B28) {
                locked[product_id].quantity <= *quantity
            } else {
                locked[product_id].quantity < *quantity
            };
            if short {
                return Err(stock_error(
                    StatusCode::CONFLICT,
                    format!("Insufficient stock for product {product_id}"),
                    Some(*product_id),
                )
                .into());
            }
        }
        let now = state.clock.now();
        let mut lines = Vec::new();
        for (product_id, quantity) in &requested {
            let item = locked.get_mut(product_id).expect("checked above");
            let movement = ledger::record(
                &mut tx,
                item,
                &Change {
                    kind: InventoryMovementType::OrderDeducted,
                    delta: -quantity,
                    order_id: None,
                    reservation_id: Some(reservation_id),
                    actor: &username,
                    reason: ORDER_DEDUCTION,
                    request_id: None,
                },
                now,
            )
            .await?;
            lines.push((*product_id, *quantity, movement));
        }
        let ids = correlation::current_ids();
        let inserted = sqlx::query(
            "INSERT INTO stock_reservations (reservation_id, username, status, created_at, updated_at, correlation_id, traceparent) \
             VALUES ($1, $2, 'PENDING_CONFIRMATION', $3, $3, $4, $5)",
        )
        .bind(reservation_id)
        .bind(&username)
        .bind(now)
        .bind(ids.as_ref().map(|ids| ids.request_id.clone()))
        .bind(correlation::current_traceparent())
        .execute(&mut *tx)
        .await;
        if let Err(error) = inserted {
            if crate::error::is_integrity_violation(&error) {
                // A concurrent reserve with the same id and other products won the insert.
                return Err(stock_error(StatusCode::CONFLICT, DIFFERENT_LINES, None).into());
            }
            return Err(error.into());
        }
        for (product_id, quantity, movement) in &lines {
            sqlx::query(
                "INSERT INTO stock_reservation_lines (reservation_id, product_id, quantity, quantity_after, ledger_version) \
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(reservation_id)
            .bind(product_id)
            .bind(quantity)
            .bind(movement.quantity_after)
            .bind(movement.ledger_version)
            .execute(&mut *tx)
            .await?;
        }
        Ok(ReservationDto {
            reservation_id,
            lines: lines
                .iter()
                .map(|(product_id, _, movement)| ReservedLineDto {
                    product_id: *product_id,
                    quantity_after: movement.quantity_after,
                    ledger_version: movement.ledger_version.unwrap_or(0),
                })
                .collect(),
        })
    }
    .await;
    let outcome = finish(tx, result).await;
    state.trigger_levels();
    outcome
}

async fn mark_confirmed(
    state: &AppState,
    conn: &mut PgConnection,
    id: Uuid,
    order_id: i64,
) -> ApiResult<()> {
    sqlx::query(
        "UPDATE stock_reservations SET status = 'CONFIRMED', order_id = $2, updated_at = $3 WHERE reservation_id = $1",
    )
    .bind(id)
    .bind(order_id)
    .bind(state.clock.now())
    .execute(&mut *conn)
    .await?;
    sqlx::query("UPDATE stock_movements SET order_id = $2 WHERE reservation_id = $1")
        .bind(id)
        .bind(order_id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Confirms a reservation for its order; idempotent for the same order.
///
/// # Errors
/// 404, 409 released or confirmed for another order, 503.
pub async fn confirm(state: &AppState, id: Uuid, order_id: i64) -> ApiResult<ReservationDto> {
    state.readiness.require()?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<ReservationDto> = async {
        let reservation = lock_reservation(&mut tx, id)
            .await?
            .ok_or_else(|| ApiError::not_found(RESERVATION_NOT_FOUND))?;
        match reservation.status {
            ReservationStatus::Released => return Err(ApiError::conflict(ALREADY_RELEASED).into()),
            ReservationStatus::Confirmed if reservation.order_id != Some(order_id) => {
                return Err(
                    ApiError::conflict("Reservation already confirmed for another order").into(),
                );
            }
            ReservationStatus::Confirmed => {}
            ReservationStatus::PendingConfirmation => {
                mark_confirmed(state, &mut tx, id, order_id).await?;
            }
        }
        Ok(reservation_dto(&mut tx, id).await?)
    }
    .await;
    finish(tx, result).await
}

/// Restores every line whose product still has an item and marks the reservation RELEASED.
async fn put_back(
    state: &AppState,
    conn: &mut PgConnection,
    id: Uuid,
    reason: &str,
) -> ApiResult<()> {
    let lines = reservation_lines(conn, id).await?;
    let mut locked = ledger::lock_in_order(conn, lines.iter().map(|l| l.product_id)).await?;
    let now = state.clock.now();
    for line in &lines {
        match locked.get_mut(&line.product_id) {
            None => tracing::warn!(
                "Reservation {id}: product {} has no stock item any more; its {} units are not restored",
                line.product_id,
                line.quantity
            ),
            Some(item) if ledger::resulting(item, line.quantity) > i64::from(i32::MAX) => {
                tracing::error!(
                    "Reservation {id}: restoring {} units of product {} would exceed the supported maximum",
                    line.quantity,
                    line.product_id
                );
            }
            Some(item) => {
                ledger::record(
                    conn,
                    item,
                    &Change {
                        kind: InventoryMovementType::OrderRestored,
                        // Bug mode B29.
                        delta: if crate::bugs::on(Bug::B29) {
                            1
                        } else {
                            line.quantity
                        },
                        order_id: None,
                        reservation_id: Some(id),
                        actor: SYSTEM_ACTOR,
                        reason,
                        request_id: None,
                    },
                    now,
                )
                .await?;
            }
        }
    }
    sqlx::query("UPDATE stock_reservations SET status = 'RELEASED', updated_at = $2 WHERE reservation_id = $1")
        .bind(id)
        .bind(state.clock.now())
        .execute(conn)
        .await?;
    tracing::info!("Reservation {id} released ({reason})");
    Ok(())
}

/// Puts back the stock of a pending reservation; repeated calls answer the same body. An
/// unknown id is stored as a RELEASED tombstone, so a late reserve deducts nothing.
///
/// # Errors
/// 409 for a confirmed reservation, 503.
pub async fn release(state: &AppState, id: Uuid) -> ApiResult<ReleasedReservationDto> {
    state.readiness.require()?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<()> = async {
        match lock_reservation(&mut tx, id).await? {
            None => {
                let now = state.clock.now();
                let inserted = sqlx::query(
                    "INSERT INTO stock_reservations (reservation_id, username, status, created_at, updated_at, correlation_id) \
                     VALUES ($1, $2, 'RELEASED', $3, $3, $4)",
                )
                .bind(id)
                .bind(TOMBSTONE_USER)
                .bind(now)
                .bind(correlation::current_ids().map(|ids| ids.request_id))
                .execute(&mut *tx)
                .await;
                match inserted {
                    Ok(_) => tracing::info!(
                        "Reservation {id} released before it was reserved; a late reserve with this id deducts nothing"
                    ),
                    Err(error) if crate::error::is_integrity_violation(&error) => {
                        return Err(ApiError::conflict(RESERVED_CONCURRENTLY).into());
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            Some(reservation) if reservation.status == ReservationStatus::Confirmed => {
                return Err(ApiError::conflict("Reservation already confirmed").into());
            }
            Some(reservation) if reservation.status == ReservationStatus::PendingConfirmation => {
                put_back(state, &mut tx, id, RESERVATION_RELEASED).await?;
            }
            Some(_) => {}
        }
        Ok(())
    }
    .await;
    let outcome = finish(tx, result).await;
    state.trigger_levels();
    outcome?;
    Ok(ReleasedReservationDto {
        reservation_id: id,
        status: ReservationStatus::Released,
    })
}

/// Reaper: releases a still pending reservation ("Reservation expired unconfirmed").
///
/// # Errors
/// 503 before the ledger is initialised; database failures.
pub async fn release_expired(state: &AppState, id: Uuid) -> ApiResult<bool> {
    state.readiness.require()?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<bool> = async {
        match lock_reservation(&mut tx, id).await? {
            Some(r) if r.status == ReservationStatus::PendingConfirmation => {
                put_back(state, &mut tx, id, RESERVATION_EXPIRED).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
    .await;
    let outcome = finish(tx, result).await;
    state.trigger_levels();
    outcome
}

/// Reaper: confirms a still pending reservation for the order the backend saved for it.
///
/// # Errors
/// 503 before the ledger is initialised; database failures.
pub async fn confirm_unconfirmed(state: &AppState, id: Uuid, order_id: i64) -> ApiResult<bool> {
    state.readiness.require()?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<bool> = async {
        match lock_reservation(&mut tx, id).await? {
            Some(r) if r.status == ReservationStatus::PendingConfirmation => {
                mark_confirmed(state, &mut tx, id, order_id).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
    .await;
    finish(tx, result).await
}

/// Admin adjustment.
///
/// # Errors
/// 400/404/409/503 as listed in README.md.
pub async fn adjust(
    state: &AppState,
    request: &AdjustmentRequest,
) -> ApiResult<StockAdjustmentDto> {
    state.readiness.require()?;
    let delta = request.delta.unwrap_or_default();
    if delta == 0 {
        return Err(ApiError::bad_request("Inventory delta must not be zero"));
    }
    let product_id = request.product_id.unwrap_or_default();
    let reason = request.reason.clone().unwrap_or_default();
    let actor = request.actor.clone().unwrap_or_default();
    let request_id = request.request_id.unwrap_or_default();
    let mut tx = state.pool.begin().await?;
    let result: TxResult<StockAdjustmentDto> = async {
        let mut locked = ledger::lock_in_order(&mut tx, [product_id]).await?;
        let item = locked.get_mut(&product_id).ok_or_else(product_not_found)?;
        let prior: Option<Movement> = sqlx::query_as(concat!(
            "SELECT ",
            crate::stock::ledger::movement_columns!(),
            " FROM stock_movements WHERE product_id = $1 AND request_id = $2"
        ))
        .bind(product_id)
        .bind(request_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(prior) = prior {
            if prior.delta != delta || prior.reason != reason {
                return Err(
                    ApiError::conflict("requestId already used with different payload").into(),
                );
            }
            return Ok(adjustment_dto(prior));
        }
        let resulting = ledger::resulting(item, delta);
        if resulting < 0 {
            return Err(ApiError::conflict("Insufficient stock").into());
        }
        if resulting > i64::from(i32::MAX) {
            return Err(ApiError::conflict(MAXIMUM_EXCEEDED).into());
        }
        let movement = ledger::record(
            &mut tx,
            item,
            &Change {
                kind: InventoryMovementType::AdminAdjustment,
                delta,
                order_id: None,
                reservation_id: None,
                actor: &actor,
                reason: &reason,
                request_id: Some(request_id),
            },
            state.clock.now(),
        )
        .await?;
        Ok(adjustment_dto(movement))
    }
    .await;
    let outcome = finish(tx, result).await;
    state.trigger_levels();
    outcome
}

/// Creates the item of a new product; an existing item is returned unchanged (`false`).
///
/// # Errors
/// 503; database failures.
pub async fn create_item(
    state: &AppState,
    product_id: i64,
    request: &InitialStockRequest,
) -> ApiResult<(StockItemDto, bool)> {
    state.readiness.require()?;
    let quantity = request.initial_quantity.unwrap_or_default();
    let actor = request.actor.clone().unwrap_or_default();
    let mut tx = state.pool.begin().await?;
    let result: TxResult<Option<StockItemDto>> = async {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM stock_items WHERE product_id = $1)")
                .bind(product_id)
                .fetch_one(&mut *tx)
                .await?;
        if exists {
            return Ok(None);
        }
        let item = ledger::create(&mut tx, product_id, quantity, &actor, state.clock.now()).await?;
        Ok(Some(item_dto(&item)))
    }
    .await;
    match finish(tx, result).await {
        Ok(Some(created)) => {
            tracing::info!("Stock item of product {product_id} created with {quantity} units");
            state.trigger_levels();
            return Ok((created, true));
        }
        Ok(None) => {}
        Err(ApiError::Integrity(_)) => {
            tracing::debug!("Stock item of product {product_id} created concurrently");
        }
        Err(error) => return Err(error),
    }
    Ok((item(state, product_id).await?, false))
}

/// Deletes a product's item, movements, reservation lines and pending levels; idempotent.
///
/// # Errors
/// 503; database failures.
pub async fn delete_item(state: &AppState, product_id: i64) -> ApiResult<()> {
    state.readiness.require()?;
    let mut tx = state.pool.begin().await?;
    let result: Result<(), TxError> = async {
        ledger::lock_in_order(&mut tx, [product_id]).await?;
        for statement in [
            "DELETE FROM stock_reservation_lines WHERE product_id = $1",
            "DELETE FROM stock_level_outbox WHERE product_id = $1",
            "DELETE FROM stock_movements WHERE product_id = $1",
            "DELETE FROM stock_items WHERE product_id = $1",
        ] {
            sqlx::query(statement)
                .bind(product_id)
                .execute(&mut *tx)
                .await?;
            if statement.starts_with("DELETE FROM stock_reservation_lines") {
                // Reservations left without lines (tombstones included).
                sqlx::query(
                    "DELETE FROM stock_reservations r WHERE NOT EXISTS \
                     (SELECT 1 FROM stock_reservation_lines l WHERE l.reservation_id = r.reservation_id)",
                )
                .execute(&mut *tx)
                .await?;
            }
        }
        Ok(())
    }
    .await;
    finish(tx, result).await?;
    tracing::info!("Stock item of product {product_id} deleted");
    Ok(())
}

/// # Errors
/// 404 "Product not found", 503.
pub async fn item(state: &AppState, product_id: i64) -> ApiResult<StockItemDto> {
    state.readiness.require()?;
    let item: Option<StockItem> = sqlx::query_as(
        "SELECT product_id, quantity, ledger_version FROM stock_items WHERE product_id = $1",
    )
    .bind(product_id)
    .fetch_optional(&state.pool)
    .await?;
    item.as_ref().map(item_dto).ok_or_else(product_not_found)
}

/// A product's movements newest first (`createdAt` desc, then id desc).
///
/// # Errors
/// 503; database failures.
pub async fn movements(
    state: &AppState,
    product_id: i64,
    page: i32,
    size: i32,
) -> ApiResult<PageDto<InventoryMovementDto>> {
    state.readiness.require()?;
    let (page, size) = crate::extract::clamp_page(page, size);
    let mut conn = state.pool.acquire().await?;
    let rows: Vec<Movement> = sqlx::query_as(concat!(
        "SELECT ",
        crate::stock::ledger::movement_columns!(),
        " FROM stock_movements WHERE product_id = $1 \
         ORDER BY created_at DESC, id DESC LIMIT $2 OFFSET $3"
    ))
    .bind(product_id)
    .bind(size)
    .bind(page * size)
    .fetch_all(&mut *conn)
    .await?;
    let total: i64 =
        sqlx::query_scalar("SELECT count(*) FROM stock_movements WHERE product_id = $1")
            .bind(product_id)
            .fetch_one(&mut *conn)
            .await?;
    Ok(PageDto::new(
        rows.into_iter().map(movement_dto).collect(),
        page,
        size,
        total,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The `(field, message)` pairs of a validation failure; empty when valid.
    fn errors<T>(result: ApiResult<T>) -> Vec<(String, String)> {
        match result {
            Ok(_) => Vec::new(),
            Err(ApiError::Validation(errors)) => errors,
            Err(other) => panic!("not a validation error: {other:?}"),
        }
    }

    fn fields<T>(result: ApiResult<T>) -> Vec<String> {
        errors(result).into_iter().map(|(field, _)| field).collect()
    }

    fn reserve(body: &serde_json::Value) -> ReserveRequest {
        serde_json::from_value(body.clone()).unwrap()
    }

    const RESERVATION: &str = "7c9e6679-7425-40de-944b-e07fc1f90ae7";

    #[test]
    fn a_complete_reservation_is_valid() {
        let request = reserve(&json!({"reservationId": RESERVATION, "username": "client",
            "lines": [{"productId": 1, "quantity": 2}]}));
        assert!(request.validate().is_ok());
    }

    #[test]
    fn an_empty_reservation_reports_every_required_field() {
        assert_eq!(
            errors(reserve(&json!({})).validate()),
            [
                ("reservationId".to_owned(), "must not be null".to_owned()),
                ("username".to_owned(), "must not be blank".to_owned()),
                ("lines".to_owned(), "must not be empty".to_owned()),
            ]
        );
        assert_eq!(
            fields(
                reserve(&json!({"reservationId": RESERVATION, "username": " ", "lines": []}))
                    .validate()
            ),
            ["username", "lines"]
        );
    }

    #[test]
    fn reservation_lines_are_validated_one_by_one() {
        let request = reserve(
            &json!({"reservationId": RESERVATION, "username": "client", "lines": [
                {"productId": 1, "quantity": 1},
                null,
                {"productId": 0, "quantity": 0},
                {},
                {"productId": -5, "quantity": -1}
            ]}),
        );
        assert_eq!(
            errors(request.validate()),
            [
                ("lines[1]".to_owned(), "must not be null".to_owned()),
                (
                    "lines[2].productId".to_owned(),
                    "must be greater than 0".to_owned()
                ),
                (
                    "lines[2].quantity".to_owned(),
                    "must be greater than 0".to_owned()
                ),
                (
                    "lines[3].productId".to_owned(),
                    "must not be null".to_owned()
                ),
                (
                    "lines[3].quantity".to_owned(),
                    "must not be null".to_owned()
                ),
                (
                    "lines[4].productId".to_owned(),
                    "must be greater than 0".to_owned()
                ),
                (
                    "lines[4].quantity".to_owned(),
                    "must be greater than 0".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn reservations_allow_at_most_100_lines_and_255_character_usernames() {
        let line = json!({"productId": 1, "quantity": 1});
        let hundred = reserve(
            &json!({"reservationId": RESERVATION, "username": "a".repeat(255),
            "lines": vec![line.clone(); 100]}),
        );
        assert!(hundred.validate().is_ok());
        let too_many = reserve(
            &json!({"reservationId": RESERVATION, "username": "a".repeat(256),
            "lines": vec![line; 101]}),
        );
        assert_eq!(
            errors(too_many.validate()),
            [
                (
                    "username".to_owned(),
                    "size must be between 0 and 255".to_owned()
                ),
                (
                    "lines".to_owned(),
                    "size must be between 0 and 100".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn confirmations_need_a_positive_order_id() {
        let confirm = |body: serde_json::Value| {
            serde_json::from_value::<ConfirmRequest>(body)
                .unwrap()
                .validate()
        };
        assert_eq!(confirm(json!({"orderId": 9})).unwrap(), 9);
        assert_eq!(
            errors(confirm(json!({}))),
            [("orderId".to_owned(), "must not be null".to_owned())]
        );
        assert_eq!(
            errors(confirm(json!({"orderId": 0}))),
            [("orderId".to_owned(), "must be greater than 0".to_owned())]
        );
        assert_eq!(fields(confirm(json!({"orderId": -1}))), ["orderId"]);
    }

    #[test]
    fn adjustments_need_every_field() {
        let adjust = |body: serde_json::Value| {
            serde_json::from_value::<AdjustmentRequest>(body)
                .unwrap()
                .validate()
        };
        assert!(
            adjust(json!({"productId": 1, "delta": -3, "reason": "Damaged", "requestId": RESERVATION, "actor": "admin"}))
                .is_ok()
        );
        assert!(
            adjust(json!({"productId": 1, "delta": 0, "reason": "x", "requestId": RESERVATION, "actor": "a"}))
                .is_ok(),
            "a zero delta passes validation"
        );
        assert_eq!(
            fields(adjust(json!({}))),
            ["productId", "delta", "reason", "requestId", "actor"]
        );
        assert_eq!(
            errors(adjust(
                json!({"productId": 0, "delta": 1, "reason": "r".repeat(501),
                "requestId": RESERVATION, "actor": "a".repeat(256)})
            )),
            [
                ("productId".to_owned(), "must be greater than 0".to_owned()),
                (
                    "reason".to_owned(),
                    "size must be between 0 and 500".to_owned()
                ),
                (
                    "actor".to_owned(),
                    "size must be between 0 and 255".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn initial_stock_may_be_zero_but_not_negative() {
        let initial = |body: serde_json::Value| {
            serde_json::from_value::<InitialStockRequest>(body)
                .unwrap()
                .validate()
        };
        assert!(initial(json!({"initialQuantity": 0, "actor": "admin"})).is_ok());
        assert_eq!(
            errors(initial(json!({"initialQuantity": -1, "actor": "admin"}))),
            [(
                "initialQuantity".to_owned(),
                "must be greater than or equal to 0".to_owned()
            )]
        );
        assert_eq!(
            fields(initial(json!({"actor": "\t"}))),
            ["initialQuantity", "actor"]
        );
    }

    fn movement(ledger_version: Option<i64>) -> Movement {
        Movement {
            id: 3,
            product_id: 1,
            order_id: Some(9),
            reservation_id: None,
            kind: InventoryMovementType::OrderDeducted,
            delta: -2,
            quantity_after: 8,
            actor: "system".into(),
            reason: ORDER_DEDUCTION.into(),
            request_id: None,
            ledger_version,
            created_at: crate::json::parse_local_date_time("2026-11-10T12:00:00.5").unwrap(),
        }
    }

    #[test]
    fn movements_serialise_with_their_type_and_imported_ones_have_version_zero() {
        assert_eq!(
            serde_json::to_value(movement_dto(movement(Some(4)))).unwrap(),
            json!({"id": 3, "productId": 1, "orderId": 9, "type": "ORDER_DEDUCTED", "delta": -2,
                "quantityAfter": 8, "actor": "system", "reason": "Order deduction", "requestId": null,
                "createdAt": "2026-11-10T12:00:00.5"})
        );
        assert_eq!(adjustment_dto(movement(Some(4))).ledger_version, 4);
        assert_eq!(adjustment_dto(movement(None)).ledger_version, 0);
        let item = item_dto(&StockItem {
            product_id: 1,
            quantity: 8,
            ledger_version: 4,
        });
        assert_eq!(
            serde_json::to_value(item).unwrap(),
            json!({"productId": 1, "quantity": 8, "ledgerVersion": 4})
        );
    }

    #[test]
    fn stock_errors_carry_the_product() {
        let error = stock_error(StatusCode::CONFLICT, "Insufficient stock", Some(4));
        assert!(error.is_status(StatusCode::CONFLICT));
        assert!(matches!(
            error,
            ApiError::Stock {
                product_id: Some(4),
                ..
            }
        ));
        assert_eq!(product_not_found().message(), "Product not found");
    }
}
