//! Shipment rows, their queries and their public views (`ShipmentRepository`,
//! `ShipmentLineRepository`, `OrderLocks`, `ShipmentViews`).

use std::collections::HashMap;

use chrono::NaiveDateTime;
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::{PgConnection, PgPool};

use crate::domain::{Carrier, FulfilmentState, ShipmentStatus, StockingRole};
use crate::error::ApiResult;
use crate::fulfilment::allocator::{self, ANY_CATEGORY, Line, Location};
use crate::json::{ldt, ldt_opt};

/// The column list as a literal, so queries can be built with `concat!` as `&'static str`.
macro_rules! shipment_columns {
    () => {
        "id, order_id, username, location_code, lines_pending, total_units, status, \
    carrier, tracking_number, simulated, weight_kg, created_by, last_actor, version, created_at, updated_at, \
    picked_at, packed_at, shipped_at, delivered_at, cancelled_at"
    };
}
pub(crate) use shipment_columns;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Shipment {
    pub id: i64,
    pub order_id: i64,
    pub username: String,
    pub location_code: String,
    pub lines_pending: bool,
    pub total_units: i32,
    pub status: ShipmentStatus,
    pub carrier: Option<Carrier>,
    pub tracking_number: Option<String>,
    pub simulated: bool,
    pub weight_kg: Option<Decimal>,
    pub created_by: String,
    pub last_actor: String,
    pub version: i64,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
    pub picked_at: Option<NaiveDateTime>,
    pub packed_at: Option<NaiveDateTime>,
    pub shipped_at: Option<NaiveDateTime>,
    pub delivered_at: Option<NaiveDateTime>,
    pub cancelled_at: Option<NaiveDateTime>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ShipmentLine {
    pub id: i64,
    pub shipment_id: i64,
    pub product_id: i64,
    pub product_name: String,
    pub category: Option<String>,
    pub quantity: i32,
}

#[derive(Debug, Clone, Copy)]
pub struct OrderLock {
    pub order_id: i64,
    pub mirrored_state: Option<FulfilmentState>,
}

pub async fn find(conn: &mut PgConnection, id: i64) -> ApiResult<Option<Shipment>> {
    Ok(sqlx::query_as::<_, Shipment>(concat!(
        "SELECT ",
        shipment_columns!(),
        " FROM shipments WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?)
}

pub async fn find_for_update(conn: &mut PgConnection, id: i64) -> ApiResult<Option<Shipment>> {
    Ok(sqlx::query_as::<_, Shipment>(concat!(
        "SELECT ",
        shipment_columns!(),
        " FROM shipments WHERE id = $1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?)
}

pub async fn order_id_of(conn: &mut PgConnection, id: i64) -> ApiResult<Option<i64>> {
    Ok(
        sqlx::query_scalar("SELECT order_id FROM shipments WHERE id = $1")
            .bind(id)
            .fetch_optional(conn)
            .await?,
    )
}

/// The order's parcels, oldest first (the parcel index order).
pub async fn by_order(conn: &mut PgConnection, order_id: i64) -> ApiResult<Vec<Shipment>> {
    Ok(sqlx::query_as::<_, Shipment>(concat!(
        "SELECT ",
        shipment_columns!(),
        " FROM shipments WHERE order_id = $1 ORDER BY id"
    ))
    .bind(order_id)
    .fetch_all(conn)
    .await?)
}

pub async fn by_orders(conn: &mut PgConnection, order_ids: &[i64]) -> ApiResult<Vec<Shipment>> {
    Ok(sqlx::query_as::<_, Shipment>(concat!(
        "SELECT ",
        shipment_columns!(),
        " FROM shipments WHERE order_id = ANY($1) ORDER BY id"
    ))
    .bind(order_ids)
    .fetch_all(conn)
    .await?)
}

pub async fn exists_for_order(conn: &mut PgConnection, order_id: i64) -> ApiResult<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM shipments WHERE order_id = $1)")
            .bind(order_id)
            .fetch_one(conn)
            .await?,
    )
}

/// Inserts a new parcel (version 0, created and updated now) and returns it.
#[allow(clippy::too_many_arguments)] // mirrors the entity builder
pub async fn insert(
    conn: &mut PgConnection,
    order_id: i64,
    username: &str,
    location_code: &str,
    total_units: i32,
    actor: &str,
    now: NaiveDateTime,
) -> ApiResult<Shipment> {
    Ok(sqlx::query_as::<_, Shipment>(concat!("INSERT INTO shipments (order_id, username, location_code, lines_pending, total_units, status, \
         simulated, created_by, last_actor, version, created_at, updated_at) \
         VALUES ($1, $2, $3, false, $4, 'AWAITING_PICK', false, $5, $5, 0, $6, $6) RETURNING ", shipment_columns!()))
    .bind(order_id)
    .bind(username)
    .bind(location_code)
    .bind(total_units)
    .bind(actor)
    .bind(now)
    .fetch_one(conn)
    .await?)
}

/// Writes every mutable column, increments `version` and sets `updated_at`, as a JPA flush of a
/// dirty entity does; the row is updated in place.
pub async fn save(
    conn: &mut PgConnection,
    shipment: &mut Shipment,
    now: NaiveDateTime,
) -> ApiResult<()> {
    sqlx::query(
        "UPDATE shipments SET location_code = $2, total_units = $3, status = $4, carrier = $5, \
         tracking_number = $6, simulated = $7, weight_kg = $8, last_actor = $9, version = version + 1, \
         updated_at = $10, picked_at = $11, packed_at = $12, shipped_at = $13, delivered_at = $14, \
         cancelled_at = $15 WHERE id = $1",
    )
    .bind(shipment.id)
    .bind(&shipment.location_code)
    .bind(shipment.total_units)
    .bind(shipment.status)
    .bind(shipment.carrier)
    .bind(&shipment.tracking_number)
    .bind(shipment.simulated)
    .bind(shipment.weight_kg)
    .bind(&shipment.last_actor)
    .bind(now)
    .bind(shipment.picked_at)
    .bind(shipment.packed_at)
    .bind(shipment.shipped_at)
    .bind(shipment.delivered_at)
    .bind(shipment.cancelled_at)
    .execute(conn)
    .await?;
    shipment.version += 1;
    shipment.updated_at = now;
    Ok(())
}

pub async fn delete(conn: &mut PgConnection, id: i64) -> ApiResult<()> {
    sqlx::query("DELETE FROM shipments WHERE id = $1")
        .bind(id)
        .execute(conn)
        .await?;
    Ok(())
}

pub async fn lines_of(conn: &mut PgConnection, shipment_id: i64) -> ApiResult<Vec<ShipmentLine>> {
    Ok(sqlx::query_as::<_, ShipmentLine>(
        "SELECT id, shipment_id, product_id, product_name, category, quantity FROM shipment_lines \
         WHERE shipment_id = $1 ORDER BY id",
    )
    .bind(shipment_id)
    .fetch_all(conn)
    .await?)
}

pub async fn lines_of_all(
    conn: &mut PgConnection,
    shipment_ids: &[i64],
) -> ApiResult<Vec<ShipmentLine>> {
    Ok(sqlx::query_as::<_, ShipmentLine>(
        "SELECT id, shipment_id, product_id, product_name, category, quantity FROM shipment_lines \
         WHERE shipment_id = ANY($1) ORDER BY id",
    )
    .bind(shipment_ids)
    .fetch_all(conn)
    .await?)
}

pub async fn insert_line(conn: &mut PgConnection, shipment_id: i64, line: &Line) -> ApiResult<()> {
    sqlx::query(
        "INSERT INTO shipment_lines (shipment_id, product_id, product_name, category, quantity) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(shipment_id)
    .bind(line.product_id)
    .bind(line.product_name.as_deref().unwrap_or(""))
    .bind(&line.category)
    .bind(line.quantity)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn set_line_quantity(
    conn: &mut PgConnection,
    line_id: i64,
    quantity: i32,
) -> ApiResult<()> {
    sqlx::query("UPDATE shipment_lines SET quantity = $2 WHERE id = $1")
        .bind(line_id)
        .bind(quantity)
        .execute(conn)
        .await?;
    Ok(())
}

pub async fn delete_line(conn: &mut PgConnection, line_id: i64) -> ApiResult<()> {
    sqlx::query("DELETE FROM shipment_lines WHERE id = $1")
        .bind(line_id)
        .execute(conn)
        .await?;
    Ok(())
}

/// A bulk update: derived rows are no state change, so `version` and `updated_at` stay.
pub async fn mark_lines_filled(conn: &mut PgConnection, id: i64) -> ApiResult<()> {
    sqlx::query("UPDATE shipments SET lines_pending = false WHERE id = $1")
        .bind(id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Creates the order's lock row in its own short transaction unless it exists.
pub async fn ensure_lock(pool: &PgPool, order_id: i64) -> ApiResult<()> {
    sqlx::query("INSERT INTO order_locks (order_id) VALUES ($1) ON CONFLICT (order_id) DO NOTHING")
        .bind(order_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Locks the order's row (`SELECT ... FOR UPDATE`) in the caller's transaction, inserting it
/// when it is still missing.
pub async fn lock_order(conn: &mut PgConnection, order_id: i64) -> ApiResult<OrderLock> {
    let found: Option<Option<FulfilmentState>> =
        sqlx::query_scalar("SELECT mirrored_state FROM order_locks WHERE order_id = $1 FOR UPDATE")
            .bind(order_id)
            .fetch_optional(&mut *conn)
            .await?;
    if let Some(mirrored_state) = found {
        return Ok(OrderLock {
            order_id,
            mirrored_state,
        });
    }
    sqlx::query("INSERT INTO order_locks (order_id) VALUES ($1)")
        .bind(order_id)
        .execute(conn)
        .await?;
    Ok(OrderLock {
        order_id,
        mirrored_state: None,
    })
}

pub async fn set_mirrored(
    conn: &mut PgConnection,
    lock: &mut OrderLock,
    state: FulfilmentState,
) -> ApiResult<()> {
    if lock.mirrored_state != Some(state) {
        sqlx::query("UPDATE order_locks SET mirrored_state = $2 WHERE order_id = $1")
            .bind(lock.order_id)
            .bind(state)
            .execute(conn)
            .await?;
        lock.mirrored_state = Some(state);
    }
    Ok(())
}

/// Every location (active or not) with its stocking roles, in rank order.
pub async fn locations(conn: &mut PgConnection) -> ApiResult<Vec<Location>> {
    let stocking: Vec<(String, String, StockingRole)> =
        sqlx::query_as("SELECT location_code, category, role FROM location_products")
            .fetch_all(&mut *conn)
            .await?;
    let mut roles: HashMap<String, HashMap<String, StockingRole>> = HashMap::new();
    for (code, category, role) in stocking {
        let category = if category == ANY_CATEGORY {
            ANY_CATEGORY.to_owned()
        } else {
            allocator::key(Some(&category))
        };
        roles.entry(code).or_default().insert(category, role);
    }
    let rows: Vec<(String, i32, bool)> = sqlx::query_as(
        "SELECT code, priority, active FROM warehouse_locations ORDER BY priority, code",
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(code, priority, active)| Location {
            roles: roles.remove(&code).unwrap_or_default(),
            code,
            priority,
            active,
        })
        .collect())
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShipmentLineDto {
    pub product_id: i64,
    pub product_name: String,
    pub category: Option<String>,
    pub quantity: i32,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShipmentDto {
    pub id: i64,
    pub order_id: i64,
    pub username: String,
    pub status: ShipmentStatus,
    pub total_units: i32,
    pub location_code: String,
    pub location_name: Option<String>,
    pub parcel_index: usize,
    pub parcel_count: usize,
    pub lines: Vec<ShipmentLineDto>,
    pub carrier: Option<Carrier>,
    pub tracking_number: Option<String>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub weight_kg: Option<Decimal>,
    pub created_by: String,
    pub last_actor: String,
    #[serde(with = "ldt")]
    pub created_at: NaiveDateTime,
    #[serde(with = "ldt")]
    pub updated_at: NaiveDateTime,
    #[serde(with = "ldt_opt")]
    pub picked_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub packed_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub shipped_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub delivered_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub cancelled_at: Option<NaiveDateTime>,
}

/// The public views of some parcels: three queries whatever their number (siblings, lines,
/// location names).
pub async fn views(conn: &mut PgConnection, parcels: &[Shipment]) -> ApiResult<Vec<ShipmentDto>> {
    if parcels.is_empty() {
        return Ok(Vec::new());
    }
    let mut order_ids: Vec<i64> = parcels.iter().map(|p| p.order_id).collect();
    order_ids.dedup();
    let siblings_rows: Vec<(i64, i64)> =
        sqlx::query_as("SELECT order_id, id FROM shipments WHERE order_id = ANY($1) ORDER BY id")
            .bind(&order_ids)
            .fetch_all(&mut *conn)
            .await?;
    let mut siblings: HashMap<i64, Vec<i64>> = HashMap::new();
    for (order_id, id) in siblings_rows {
        siblings.entry(order_id).or_default().push(id);
    }
    let ids: Vec<i64> = parcels.iter().map(|p| p.id).collect();
    let mut lines: HashMap<i64, Vec<ShipmentLine>> = HashMap::new();
    for line in lines_of_all(&mut *conn, &ids).await? {
        lines.entry(line.shipment_id).or_default().push(line);
    }
    let names: HashMap<String, String> =
        sqlx::query_as::<_, (String, String)>("SELECT code, name FROM warehouse_locations")
            .fetch_all(conn)
            .await?
            .into_iter()
            .collect();
    Ok(parcels
        .iter()
        .map(|parcel| {
            let own = vec![parcel.id];
            let siblings = siblings.get(&parcel.order_id).unwrap_or(&own);
            let index = siblings.iter().position(|id| *id == parcel.id);
            view(
                parcel,
                index.map_or(1, |i| i + 1),
                siblings.len().max(1),
                lines.remove(&parcel.id).unwrap_or_default(),
                names.get(&parcel.location_code).cloned(),
            )
        })
        .collect())
}

pub async fn view_of(conn: &mut PgConnection, parcel: &Shipment) -> ApiResult<ShipmentDto> {
    let mut views = views(conn, std::slice::from_ref(parcel)).await?;
    Ok(views.remove(0))
}

fn view(
    shipment: &Shipment,
    parcel_index: usize,
    parcel_count: usize,
    lines: Vec<ShipmentLine>,
    location_name: Option<String>,
) -> ShipmentDto {
    ShipmentDto {
        id: shipment.id,
        order_id: shipment.order_id,
        username: shipment.username.clone(),
        status: shipment.status,
        total_units: shipment.total_units,
        location_code: shipment.location_code.clone(),
        location_name,
        parcel_index,
        parcel_count,
        lines: lines
            .into_iter()
            .map(|line| ShipmentLineDto {
                product_id: line.product_id,
                product_name: line.product_name,
                category: line.category,
                quantity: line.quantity,
            })
            .collect(),
        carrier: shipment.carrier,
        tracking_number: shipment.tracking_number.clone(),
        weight_kg: shipment.weight_kg,
        created_by: shipment.created_by.clone(),
        last_actor: shipment.last_actor.clone(),
        created_at: shipment.created_at,
        updated_at: shipment.updated_at,
        picked_at: shipment.picked_at,
        packed_at: shipment.packed_at,
        shipped_at: shipment.shipped_at,
        delivered_at: shipment.delivered_at,
        cancelled_at: shipment.cancelled_at,
    }
}
