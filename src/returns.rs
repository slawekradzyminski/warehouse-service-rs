//! Customer returns (RMA): `ReturnService`, `RefundCalculator`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::NaiveDateTime;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;

use crate::AppState;
use crate::domain::{
    InventoryMovementType, ItemCondition, NotificationTemplate, OrderStatus, ReturnReason,
    ReturnStatus,
};
use crate::dto::{PageDto, finish};
use crate::error::{ApiError, ApiResult, TxResult};
use crate::extract::rules::{self, Errors};
use crate::fulfilment::store;
use crate::json::{ldt, ldt_opt, name_uuid_from_bytes};
use crate::notifications::{self, CustomerMessage};
use crate::stock::ledger;

const RETURN_WINDOW_DAYS: i64 = 30;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReturnItemRequest {
    pub product_id: Option<i64>,
    pub quantity: Option<i32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateReturnRequest {
    pub reason: Option<ReturnReason>,
    pub comment: Option<String>,
    pub items: Option<Vec<Option<ReturnItemRequest>>>,
}

impl CreateReturnRequest {
    /// # Errors
    /// The bean-validation errors of `CreateReturnDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        rules::not_null(
            &mut errors,
            "reason",
            self.reason.as_ref(),
            "Reason is required",
        );
        rules::max_len(
            &mut errors,
            "comment",
            self.comment.as_deref(),
            1000,
            "Comment cannot exceed 1000 characters",
        );
        match &self.items {
            None => errors.push(("items".into(), "At least one item is required".into())),
            Some(items) if items.is_empty() => {
                errors.push(("items".into(), "At least one item is required".into()));
            }
            Some(items) => {
                for (index, item) in items.iter().enumerate() {
                    if let Some(item) = item {
                        validate_item(&mut errors, index, item.product_id, item.quantity);
                    }
                }
            }
        }
        rules::finish(errors)
    }
}

fn validate_item(
    errors: &mut Errors,
    index: usize,
    product_id: Option<i64>,
    quantity: Option<i32>,
) {
    rules::not_null(
        errors,
        &format!("items[{index}].productId"),
        product_id.as_ref(),
        "Product ID is required",
    );
    match quantity {
        None => errors.push((
            format!("items[{index}].quantity"),
            "Quantity is required".into(),
        )),
        Some(q) if q < 1 => errors.push((
            format!("items[{index}].quantity"),
            "Quantity must be at least 1".into(),
        )),
        Some(_) => {}
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiveItemRequest {
    pub product_id: Option<i64>,
    pub condition: Option<ItemCondition>,
}

#[derive(Debug, Deserialize)]
pub struct ReceiveReturnRequest {
    pub items: Option<Vec<Option<ReceiveItemRequest>>>,
}

impl ReceiveReturnRequest {
    /// # Errors
    /// The bean-validation errors of `ReceiveReturnDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        match &self.items {
            None => errors.push(("items".into(), "Item conditions are required".into())),
            Some(items) if items.is_empty() => {
                errors.push(("items".into(), "Item conditions are required".into()));
            }
            Some(items) => {
                for (index, item) in items.iter().enumerate() {
                    if let Some(item) = item {
                        rules::not_null(
                            &mut errors,
                            &format!("items[{index}].productId"),
                            item.product_id.as_ref(),
                            "Product ID is required",
                        );
                        rules::not_null(
                            &mut errors,
                            &format!("items[{index}].condition"),
                            item.condition.as_ref(),
                            "Condition is required",
                        );
                    }
                }
            }
        }
        rules::finish(errors)
    }
}

#[derive(Debug, Deserialize)]
pub struct RejectReturnRequest {
    pub note: Option<String>,
}

impl RejectReturnRequest {
    /// # Errors
    /// The bean-validation errors of `RejectReturnDto`.
    pub fn validate(&self) -> ApiResult<String> {
        let mut errors = Errors::new();
        rules::not_blank(
            &mut errors,
            "note",
            self.note.as_deref(),
            "A note is required when rejecting a return",
        );
        rules::max_len(
            &mut errors,
            "note",
            self.note.as_deref(),
            500,
            "Note cannot exceed 500 characters",
        );
        rules::finish(errors)?;
        Ok(self.note.clone().unwrap_or_default())
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReturnItemDto {
    pub product_id: i64,
    pub product_name: String,
    pub quantity: i32,
    #[serde(with = "rust_decimal::serde::arbitrary_precision")]
    pub unit_price: Decimal,
    pub condition: Option<ItemCondition>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReturnDto {
    pub id: i64,
    pub order_id: i64,
    pub username: String,
    pub status: ReturnStatus,
    pub reason: ReturnReason,
    pub comment: Option<String>,
    pub resolution_note: Option<String>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision")]
    pub estimated_refund: Decimal,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub refund_amount: Option<Decimal>,
    pub items: Vec<ReturnItemDto>,
    #[serde(with = "ldt")]
    pub created_at: NaiveDateTime,
    #[serde(with = "ldt")]
    pub updated_at: NaiveDateTime,
    #[serde(with = "ldt_opt")]
    pub approved_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub rejected_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub received_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub refunded_at: Option<NaiveDateTime>,
}

/// The column list as a literal, so queries can be built with `concat!` as `&'static str`.
macro_rules! return_columns {
    () => {
        "id, order_id, order_total_amount, order_subtotal_amount, username, status, reason, \
    customer_comment, resolution_note, refund_amount, version, created_at, updated_at, approved_at, rejected_at, \
    received_at, refunded_at"
    };
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct ReturnRow {
    id: i64,
    order_id: i64,
    order_total_amount: Decimal,
    order_subtotal_amount: Option<Decimal>,
    username: String,
    status: ReturnStatus,
    reason: ReturnReason,
    customer_comment: Option<String>,
    resolution_note: Option<String>,
    refund_amount: Option<Decimal>,
    version: i64,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    approved_at: Option<NaiveDateTime>,
    rejected_at: Option<NaiveDateTime>,
    received_at: Option<NaiveDateTime>,
    refunded_at: Option<NaiveDateTime>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct ItemRow {
    id: i64,
    return_id: i64,
    product_id: i64,
    product_name: String,
    quantity: i32,
    unit_price: Decimal,
    item_condition: Option<ItemCondition>,
}

struct Return {
    row: ReturnRow,
    items: Vec<ItemRow>,
}

/// Rounds half-up to two decimals and keeps two decimals (`setScale(2, HALF_UP)`).
#[must_use]
pub fn scale2(value: Decimal) -> Decimal {
    let mut rounded = value.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero);
    rounded.rescale(2);
    rounded
}

/// The refund for returned goods, scaled by the paid share of the order so coupon discounts
/// are returned proportionally (`CouponPricing.proportionalRefund`).
#[must_use]
pub fn proportional_refund(
    items_value: Decimal,
    order_total: Decimal,
    order_subtotal: Option<Decimal>,
) -> Decimal {
    match order_subtotal {
        Some(subtotal) if subtotal > Decimal::ZERO => scale2(items_value * order_total / subtotal),
        _ => scale2(items_value),
    }
}

fn estimated_refund(row: &ReturnRow, items: &[ItemRow]) -> Decimal {
    let value = items.iter().fold(Decimal::ZERO, |sum, item| {
        sum + item.unit_price * Decimal::from(item.quantity)
    });
    proportional_refund(value, row.order_total_amount, row.order_subtotal_amount)
}

fn dto(entity: &Return) -> ReturnDto {
    let row = &entity.row;
    ReturnDto {
        id: row.id,
        order_id: row.order_id,
        username: row.username.clone(),
        status: row.status,
        reason: row.reason,
        comment: row.customer_comment.clone(),
        resolution_note: row.resolution_note.clone(),
        estimated_refund: estimated_refund(row, &entity.items),
        refund_amount: row.refund_amount,
        items: entity
            .items
            .iter()
            .map(|item| ReturnItemDto {
                product_id: item.product_id,
                product_name: item.product_name.clone(),
                quantity: item.quantity,
                unit_price: item.unit_price,
                condition: item.item_condition,
            })
            .collect(),
        created_at: row.created_at,
        updated_at: row.updated_at,
        approved_at: row.approved_at,
        rejected_at: row.rejected_at,
        received_at: row.received_at,
        refunded_at: row.refunded_at,
    }
}

async fn with_items(conn: &mut PgConnection, rows: Vec<ReturnRow>) -> ApiResult<Vec<Return>> {
    let ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
    let mut items: HashMap<i64, Vec<ItemRow>> = HashMap::new();
    for item in sqlx::query_as::<_, ItemRow>(
        "SELECT id, return_id, product_id, product_name, quantity, unit_price, item_condition FROM return_items \
         WHERE return_id = ANY($1) ORDER BY id",
    )
    .bind(&ids)
    .fetch_all(conn)
    .await?
    {
        items.entry(item.return_id).or_default().push(item);
    }
    Ok(rows
        .into_iter()
        .map(|row| Return {
            items: items.remove(&row.id).unwrap_or_default(),
            row,
        })
        .collect())
}

fn not_found() -> ApiError {
    ApiError::not_found("Return not found")
}

fn require(row: &ReturnRow, action: &str, expected: ReturnStatus) -> ApiResult<()> {
    if row.status == expected {
        Ok(())
    } else {
        Err(ApiError::conflict(format!(
            "Cannot {action} a return in status {}",
            row.status
        )))
    }
}

/// Opens a return for the caller's DELIVERED order, under the order lock.
///
/// # Errors
/// 400/404/409/503 as listed in PORTING.md.
#[expect(
    clippy::too_many_lines,
    reason = "mirrors the Java service's create method: validate, lock, mirror, persist in one transaction"
)]
pub async fn create(
    state: &AppState,
    username: &str,
    order_id: i64,
    request: &CreateReturnRequest,
) -> ApiResult<ReturnDto> {
    let order = state.backend.get_order(order_id).await?;
    if order.username() != username {
        return Err(ApiError::not_found("Order not found"));
    }
    if order.status != Some(OrderStatus::Delivered) {
        return Err(ApiError::conflict("Only delivered orders can be returned"));
    }
    store::ensure_lock(&state.pool, order_id).await?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<ReturnDto> = async {
        store::lock_order(&mut tx, order_id).await?;
        let delivered_at = store::by_order(&mut tx, order_id)
            .await?
            .iter()
            .filter_map(|p| p.delivered_at)
            .max()
            .or(order.updated_at)
            .ok_or_else(|| ApiError::Internal(format!("Order {order_id} has no delivery time")))?;
        let now = state.clock.now();
        if now > delivered_at + chrono::TimeDelta::days(RETURN_WINDOW_DAYS) {
            return Err(ApiError::conflict("The 30-day return window has passed").into());
        }
        let mut ordered: HashMap<i64, i32> = HashMap::new();
        let mut first_item = HashMap::new();
        for item in &order.items {
            *ordered.entry(item.product_id).or_insert(0) += item.quantity;
            first_item.entry(item.product_id).or_insert(item);
        }
        let mut already: HashMap<i64, i32> = HashMap::new();
        let returned: Vec<(i64, i32)> = sqlx::query_as(
            "SELECT i.product_id, i.quantity FROM return_items i JOIN return_requests r ON r.id = i.return_id \
             WHERE r.order_id = $1 AND r.status <> 'REJECTED'",
        )
        .bind(order_id)
        .fetch_all(&mut *tx)
        .await?;
        for (product_id, quantity) in returned {
            *already.entry(product_id).or_insert(0) += quantity;
        }
        let mut seen = HashSet::new();
        let mut lines = Vec::new();
        for item in request.items.iter().flatten().flatten() {
            let product_id = item.product_id.unwrap_or_default();
            let quantity = item.quantity.unwrap_or_default();
            if !seen.insert(product_id) {
                return Err(ApiError::bad_request(format!("Product {product_id} is listed more than once")).into());
            }
            let Some(bought) = ordered.get(&product_id) else {
                return Err(ApiError::bad_request(format!("Product {product_id} is not part of this order")).into());
            };
            let returnable = bought - already.get(&product_id).copied().unwrap_or(0);
            if quantity > returnable {
                return Err(ApiError::conflict(format!(
                    "Requested quantity for product {product_id} exceeds the returnable quantity of {returnable}"
                ))
                .into());
            }
            let order_item = first_item[&product_id];
            lines.push((product_id, order_item.product_name.clone().unwrap_or_default(), quantity, order_item.unit_price.unwrap_or_default()));
        }
        let comment = request
            .comment
            .as_deref()
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .map(str::to_owned);
        let row: ReturnRow = sqlx::query_as(concat!("INSERT INTO return_requests (order_id, order_total_amount, order_subtotal_amount, username, status, reason, \
             customer_comment, version, created_at, updated_at) VALUES ($1, $2, $3, $4, 'REQUESTED', $5, $6, 0, $7, $7) \
             RETURNING ", return_columns!()))
        .bind(order_id)
        .bind(order.total_amount)
        .bind(order.subtotal_amount)
        .bind(username)
        .bind(request.reason)
        .bind(comment)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        let mut items = Vec::new();
        for (product_id, product_name, quantity, unit_price) in lines {
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO return_items (return_id, product_id, product_name, quantity, unit_price) VALUES ($1, $2, $3, $4, $5) RETURNING id",
            )
            .bind(row.id)
            .bind(product_id)
            .bind(&product_name)
            .bind(quantity)
            .bind(unit_price)
            .fetch_one(&mut *tx)
            .await?;
            items.push(ItemRow {
                id,
                return_id: row.id,
                product_id,
                product_name,
                quantity,
                unit_price,
                item_condition: None,
            });
        }
        // The in-memory entity: decimals keep the backend's scale, as Hibernate returns them.
        let mut row = row;
        row.order_total_amount = order.total_amount.unwrap_or(row.order_total_amount);
        row.order_subtotal_amount = order.subtotal_amount;
        Ok(dto(&Return { row, items }))
    }
    .await;
    finish(tx, result).await
}

/// One page of returns. `select` filters on `$1` and pages with `$2` (limit) and `$3`
/// (offset); `counting` filters on `$1`.
async fn page(
    state: &AppState,
    select: &'static str,
    counting: &'static str,
    filter: Option<String>,
    page: i64,
    size: i64,
) -> ApiResult<PageDto<ReturnDto>> {
    let mut conn = state.pool.acquire().await?;
    let rows = sqlx::query_as::<_, ReturnRow>(select)
        .bind(&filter)
        .bind(size)
        .bind(page * size)
        .fetch_all(&mut *conn)
        .await?;
    let total = sqlx::query_scalar::<_, i64>(counting)
        .bind(&filter)
        .fetch_one(&mut *conn)
        .await?;
    let returns = with_items(&mut conn, rows).await?;
    Ok(PageDto::new(
        returns.iter().map(dto).collect(),
        page,
        size,
        total,
    ))
}

/// The caller's returns, newest first.
///
/// # Errors
/// Database failures.
pub async fn mine(
    state: &AppState,
    username: &str,
    page_number: i64,
    size: i64,
) -> ApiResult<PageDto<ReturnDto>> {
    page(
        state,
        concat!(
            "SELECT ",
            return_columns!(),
            " FROM return_requests WHERE username = $1 \
             ORDER BY created_at DESC, id DESC LIMIT $2 OFFSET $3"
        ),
        "SELECT count(*) FROM return_requests WHERE username = $1",
        Some(username.to_owned()),
        page_number,
        size,
    )
    .await
}

/// Every return, oldest first, optionally by status.
///
/// # Errors
/// Database failures.
pub async fn list(
    state: &AppState,
    status: Option<ReturnStatus>,
    page_number: i64,
    size: i64,
) -> ApiResult<PageDto<ReturnDto>> {
    page(
        state,
        concat!(
            "SELECT ",
            return_columns!(),
            " FROM return_requests WHERE ($1::text IS NULL OR status = $1) \
             ORDER BY created_at, id LIMIT $2 OFFSET $3"
        ),
        "SELECT count(*) FROM return_requests WHERE ($1::text IS NULL OR status = $1)",
        status.map(|status| status.to_string()),
        page_number,
        size,
    )
    .await
}

async fn load(
    conn: &mut PgConnection,
    id: i64,
    lock: bool,
    username: Option<&str>,
) -> ApiResult<Option<Return>> {
    let sql = if lock {
        concat!(
            "SELECT ",
            return_columns!(),
            " FROM return_requests WHERE id = $1 AND ($2::text IS NULL OR username = $2) FOR UPDATE"
        )
    } else {
        concat!(
            "SELECT ",
            return_columns!(),
            " FROM return_requests WHERE id = $1 AND ($2::text IS NULL OR username = $2)"
        )
    };
    let query = sqlx::query_as::<_, ReturnRow>(sql).bind(id).bind(username);
    let Some(row) = query.fetch_optional(&mut *conn).await? else {
        return Ok(None);
    };
    Ok(with_items(conn, vec![row]).await?.pop())
}

/// # Errors
/// 404 "Return not found".
pub async fn get_mine(state: &AppState, username: &str, id: i64) -> ApiResult<ReturnDto> {
    let mut conn = state.pool.acquire().await?;
    load(&mut conn, id, false, Some(username))
        .await?
        .as_ref()
        .map(dto)
        .ok_or_else(not_found)
}

/// # Errors
/// 404 "Return not found".
pub async fn get(state: &AppState, id: i64) -> ApiResult<ReturnDto> {
    let mut conn = state.pool.acquire().await?;
    load(&mut conn, id, false, None)
        .await?
        .as_ref()
        .map(dto)
        .ok_or_else(not_found)
}

async fn save(conn: &mut PgConnection, entity: &mut Return, now: NaiveDateTime) -> ApiResult<()> {
    let row = &mut entity.row;
    sqlx::query(
        "UPDATE return_requests SET status = $2, resolution_note = $3, refund_amount = $4, version = version + 1, \
         updated_at = $5, approved_at = $6, rejected_at = $7, received_at = $8, refunded_at = $9 WHERE id = $1",
    )
    .bind(row.id)
    .bind(row.status)
    .bind(&row.resolution_note)
    .bind(row.refund_amount)
    .bind(now)
    .bind(row.approved_at)
    .bind(row.rejected_at)
    .bind(row.received_at)
    .bind(row.refunded_at)
    .execute(conn)
    .await?;
    row.version += 1;
    row.updated_at = now;
    Ok(())
}

fn return_updated(row: &ReturnRow) -> CustomerMessage {
    let mut properties = BTreeMap::new();
    properties.insert("returnId".to_owned(), row.id.to_string());
    properties.insert("orderId".to_owned(), row.order_id.to_string());
    properties.insert("status".to_owned(), row.status.to_string());
    if let Some(amount) = row.refund_amount {
        properties.insert("refundAmount".to_owned(), amount.to_string());
    }
    if let Some(note) = &row.resolution_note {
        properties.insert("note".to_owned(), note.clone());
    }
    CustomerMessage {
        username: row.username.clone(),
        template: NotificationTemplate::ReturnUpdated,
        properties,
    }
}

/// Runs an admin transition under the return's row lock.
async fn transition<F>(state: &AppState, id: i64, notify: bool, change: F) -> ApiResult<ReturnDto>
where
    F: AsyncFnOnce(&mut PgConnection, &mut Return) -> ApiResult<()>,
{
    let mut tx = state.pool.begin().await?;
    let result: TxResult<ReturnDto> = async {
        let mut entity = load(&mut tx, id, true, None).await?.ok_or_else(not_found)?;
        change(&mut tx, &mut entity).await?;
        save(&mut tx, &mut entity, state.clock.now()).await?;
        let result = dto(&entity);
        if notify {
            notifications::enqueue(&mut tx, &return_updated(&entity.row), state.clock.now())
                .await?;
        }
        Ok(result)
    }
    .await;
    let outcome = finish(tx, result).await;
    state.trigger_notifications();
    state.trigger_levels();
    outcome
}

/// REQUESTED to APPROVED; the customer is emailed.
///
/// # Errors
/// 404/409.
pub async fn approve(state: &AppState, id: i64) -> ApiResult<ReturnDto> {
    let now = state.clock.now();
    transition(state, id, true, async |_, entity: &mut Return| {
        require(&entity.row, "approve", ReturnStatus::Requested)?;
        entity.row.status = ReturnStatus::Approved;
        entity.row.approved_at = Some(now);
        Ok(())
    })
    .await
}

/// REQUESTED to REJECTED with a note.
///
/// # Errors
/// 404/409.
pub async fn reject(state: &AppState, id: i64, note: &str) -> ApiResult<ReturnDto> {
    let now = state.clock.now();
    let note = note.trim().to_owned();
    transition(state, id, true, async move |_, entity: &mut Return| {
        require(&entity.row, "reject", ReturnStatus::Requested)?;
        entity.row.status = ReturnStatus::Rejected;
        entity.row.resolution_note = Some(note);
        entity.row.rejected_at = Some(now);
        Ok(())
    })
    .await
}

/// APPROVED to RECEIVED; resellable units are restocked in the ledger (`RETURN_RESTOCKED`).
///
/// # Errors
/// 400/404/409/503.
pub async fn receive(
    state: &AppState,
    id: i64,
    conditions: &[(i64, ItemCondition)],
) -> ApiResult<ReturnDto> {
    let now = state.clock.now();
    transition(
        state,
        id,
        false,
        async move |conn: &mut PgConnection, entity: &mut Return| {
            require(&entity.row, "receive", ReturnStatus::Approved)?;
            let mut by_product: HashMap<i64, ItemCondition> = HashMap::new();
            for (product_id, condition) in conditions {
                if by_product.insert(*product_id, *condition).is_some() {
                    return Err(ApiError::bad_request(format!(
                        "Product {product_id} is listed more than once"
                    )));
                }
            }
            let returned: BTreeSet<i64> = entity.items.iter().map(|i| i.product_id).collect();
            let named: BTreeSet<i64> = by_product.keys().copied().collect();
            if returned != named {
                let list = returned
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(ApiError::bad_request(format!(
                    "Conditions must cover exactly the returned products [{list}]"
                )));
            }
            let mut restock: BTreeMap<i64, i32> = BTreeMap::new();
            for item in &entity.items {
                if by_product.get(&item.product_id) == Some(&ItemCondition::Resellable) {
                    *restock.entry(item.product_id).or_insert(0) += item.quantity;
                }
            }
            if !restock.is_empty() {
                ledger::receive(
                    conn,
                    &state.readiness,
                    &restock,
                    InventoryMovementType::ReturnRestocked,
                    Some(entity.row.order_id),
                    &format!("Return #{}", entity.row.id),
                    name_uuid_from_bytes(format!("return-{}", entity.row.id).as_bytes()),
                    now,
                )
                .await?;
            }
            let mut first_of_product = HashSet::new();
            for item in &mut entity.items {
                // Only the first item per product is in the Java map (merge keeps the first).
                if first_of_product.insert(item.product_id) {
                    item.item_condition = by_product.get(&item.product_id).copied();
                    sqlx::query("UPDATE return_items SET item_condition = $2 WHERE id = $1")
                        .bind(item.id)
                        .bind(item.item_condition)
                        .execute(&mut *conn)
                        .await?;
                }
            }
            entity.row.status = ReturnStatus::Received;
            entity.row.received_at = Some(now);
            Ok(())
        },
    )
    .await
}

/// RECEIVED to REFUNDED: the proportional amount is refunded on the backend first, outside any
/// transaction (the refund's request id is derived from the return, so the backend books it
/// once), then the return is moved under its row lock, validated again.
///
/// # Errors
/// 404/409/503.
pub async fn refund(state: &AppState, id: i64) -> ApiResult<ReturnDto> {
    let now = state.clock.now();
    let entity = {
        let mut conn = state.pool.acquire().await?;
        load(&mut conn, id, false, None)
            .await?
            .ok_or_else(not_found)?
    };
    require(&entity.row, "refund", ReturnStatus::Received)?;
    let amount = estimated_refund(&entity.row, &entity.items);
    if amount > Decimal::ZERO {
        state
            .backend
            .refund_order(
                entity.row.order_id,
                &crate::backend::OrderRefundRequest {
                    request_id: name_uuid_from_bytes(
                        format!("refund-{}", entity.row.id).as_bytes(),
                    ),
                    amount,
                    reference: format!("Return #{}", entity.row.id),
                },
            )
            .await?;
    }
    transition(state, id, true, async move |_, entity: &mut Return| {
        require(&entity.row, "refund", ReturnStatus::Received)?;
        entity.row.refund_amount = Some(estimated_refund(&entity.row, &entity.items));
        entity.row.status = ReturnStatus::Refunded;
        entity.row.refunded_at = Some(now);
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    #[test]
    fn refunds_are_scaled_by_the_paid_share_and_rounded_half_up() {
        // 999.99 of a 2222.20 subtotal paid with 1999.98: 999.99 × 1999.98 / 2222.20.
        assert_eq!(
            proportional_refund(d("999.99"), d("1999.98"), Some(d("2222.20"))).to_string(),
            "899.99"
        );
        assert_eq!(
            proportional_refund(d("10.005"), d("1"), None).to_string(),
            "10.01"
        );
        assert_eq!(
            proportional_refund(d("10"), d("1"), Some(d("0"))).to_string(),
            "10.00"
        );
        assert_eq!(
            proportional_refund(d("1"), d("2"), Some(d("3"))).to_string(),
            "0.67"
        );
    }
}
