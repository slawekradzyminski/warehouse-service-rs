//! Operator tools for locations and parcels (`ParcelAdminService`): location activation,
//! reallocation, short picks and the reconciliation report.
//!
//! Reallocation and short picks only touch `AWAITING_PICK` parcels and only move lines into an
//! `AWAITING_PICK` parcel, so the order's aggregate never moves forward and the backend is not
//! called. Both run under the order lock after filling the lines of a pre-1.5.0 parcel.

use std::collections::HashMap;

use axum::http::StatusCode;
use serde::Serialize;
use sqlx::PgConnection;

use crate::AppState;
use crate::domain::{FulfilmentState, ShipmentStatus, StockingRole};
use crate::dto::finish;
use crate::error::{ApiError, ApiResult, TxResult};
use crate::fulfilment::aggregate;
use crate::fulfilment::allocator::{self, Line, Location};
use crate::fulfilment::deferred;
use crate::fulfilment::service::{self, lock_order_of, require, shipment_not_found};
use crate::fulfilment::store::{self, Shipment, ShipmentDto, ShipmentLine};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WarehouseLocationDto {
    pub code: String,
    pub name: String,
    pub city: String,
    pub active: bool,
    pub priority: i32,
    pub primary_categories: Vec<String>,
    pub backup_categories: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconciliationParcel {
    pub shipment_id: i64,
    pub location_code: String,
    pub status: ShipmentStatus,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconciliationDto {
    pub order_id: i64,
    pub backend_state: Option<FulfilmentState>,
    pub aggregate_state: FulfilmentState,
    pub last_mirrored_state: Option<FulfilmentState>,
    pub parcels: Vec<ReconciliationParcel>,
}

fn location_not_found() -> ApiError {
    ApiError::not_found("Warehouse location not found")
}

fn code(raw: &str) -> String {
    raw.trim().to_uppercase()
}

/// Categories per location and role for the location view; ordered like the SQL `ORDER BY
/// location_code, category` of the Java repository.
async fn stocking(
    conn: &mut PgConnection,
) -> ApiResult<HashMap<String, (Vec<String>, Vec<String>)>> {
    let rows: Vec<(String, String, StockingRole)> = sqlx::query_as(
        "SELECT location_code, category, role FROM location_products ORDER BY location_code, category",
    )
    .fetch_all(conn)
    .await?;
    let mut stocking: HashMap<String, (Vec<String>, Vec<String>)> = HashMap::new();
    for (location, category, role) in rows {
        let entry = stocking.entry(location).or_default();
        match role {
            StockingRole::Primary => entry.0.push(category),
            StockingRole::Backup => entry.1.push(category),
        }
    }
    Ok(stocking)
}

type LocationRow = (String, String, String, bool, i32);

fn location_dto(
    row: LocationRow,
    stocking: &HashMap<String, (Vec<String>, Vec<String>)>,
) -> WarehouseLocationDto {
    let (code, name, city, active, priority) = row;
    let (primary, backup) = stocking.get(&code).cloned().unwrap_or_default();
    WarehouseLocationDto {
        code,
        name,
        city,
        active,
        priority,
        primary_categories: primary,
        backup_categories: backup,
    }
}

/// # Errors
/// Database failures.
pub async fn locations(state: &AppState) -> ApiResult<Vec<WarehouseLocationDto>> {
    let mut conn = state.pool.acquire().await?;
    let stocking = stocking(&mut conn).await?;
    let rows: Vec<LocationRow> = sqlx::query_as(
        "SELECT code, name, city, active, priority FROM warehouse_locations ORDER BY priority, code",
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| location_dto(row, &stocking))
        .collect())
}

/// Activates or deactivates a location; parcels already allocated there stay.
///
/// # Errors
/// 404 for an unknown code.
pub async fn update_location(
    state: &AppState,
    raw_code: &str,
    active: bool,
) -> ApiResult<WarehouseLocationDto> {
    let mut tx = state.pool.begin().await?;
    let row: Option<LocationRow> = sqlx::query_as(
        "UPDATE warehouse_locations SET active = $2 WHERE code = $1 RETURNING code, name, city, active, priority",
    )
    .bind(code(raw_code))
    .bind(active)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(location_not_found());
    };
    let stocking = stocking(&mut tx).await?;
    tx.commit().await?;
    Ok(location_dto(row, &stocking))
}

/// 404 for unknown parcels, then fills a pre-1.5.0 parcel's lines outside any transaction.
async fn prepare(state: &AppState, id: i64) -> ApiResult<()> {
    let parcel = {
        let mut conn = state.pool.acquire().await?;
        store::find(&mut conn, id)
            .await?
            .ok_or_else(shipment_not_found)?
    };
    service::fill_legacy_lines(state, std::slice::from_ref(&parcel)).await
}

async fn lines(conn: &mut PgConnection, parcel: &Shipment) -> ApiResult<Vec<ShipmentLine>> {
    if parcel.lines_pending {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            crate::error::BACKEND_UNAVAILABLE,
        ));
    }
    store::lines_of(conn, parcel.id).await
}

/// Lines can go to a location without a parcel of the order, or to its `AWAITING_PICK` parcel.
fn accepts_lines(parcel: Option<&Shipment>) -> bool {
    parcel.is_none_or(|p| p.status == ShipmentStatus::AwaitingPick)
}

fn by_location(parcels: &[Shipment]) -> HashMap<String, Shipment> {
    parcels
        .iter()
        .map(|p| (p.location_code.clone(), p.clone()))
        .collect()
}

/// Adds `quantity` units of `line`'s product to `receiver` (a new line when it has none).
async fn add_units(
    conn: &mut PgConnection,
    receiver: &mut Shipment,
    line: &ShipmentLine,
    quantity: i32,
) -> ApiResult<()> {
    let existing = store::lines_of(conn, receiver.id)
        .await?
        .into_iter()
        .find(|l| l.product_id == line.product_id);
    match existing {
        Some(target) => {
            store::set_line_quantity(conn, target.id, target.quantity + quantity).await?;
        }
        None => {
            store::insert_line(
                conn,
                receiver.id,
                &Line {
                    product_id: line.product_id,
                    product_name: Some(line.product_name.clone()),
                    category: line.category.clone(),
                    quantity,
                },
            )
            .await?;
        }
    }
    receiver.total_units += quantity;
    Ok(())
}

fn checked_target(
    target: &str,
    parcel: &Shipment,
    categories: &[Option<String>],
    locations: &[Location],
    parcels_by_location: &HashMap<String, Shipment>,
) -> ApiResult<String> {
    let location = locations
        .iter()
        .find(|l| l.code == target)
        .ok_or_else(location_not_found)?;
    if target == parcel.location_code {
        return Err(ApiError::conflict(format!(
            "Shipment is already at {target}"
        )));
    }
    if !location.active {
        return Err(ApiError::conflict(format!(
            "Warehouse location {target} is not active"
        )));
    }
    if let Some(unstocked) = categories.iter().find(|c| !location.stocks(c.as_deref())) {
        return Err(ApiError::conflict(format!(
            "Warehouse location {target} does not stock {}",
            unstocked.as_deref().unwrap_or("null")
        )));
    }
    if let Some(existing) = parcels_by_location.get(target)
        && !accepts_lines(Some(existing))
    {
        return Err(ApiError::conflict(format!(
            "The order's parcel at {target} is already {}",
            existing.status
        )));
    }
    Ok(target.to_owned())
}

/// Moves an `AWAITING_PICK` parcel to `raw_target` or, without one, to the best other active
/// location that stocks all of its categories. Returns the parcel now holding the lines.
///
/// # Errors
/// 404/409 as listed in PORTING.md.
pub async fn reallocate(
    state: &AppState,
    id: i64,
    raw_target: Option<&str>,
    actor: &str,
) -> ApiResult<ShipmentDto> {
    prepare(state, id).await?;
    let _guard = deferred::guard_parcel(state, id).await?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<ShipmentDto> = async {
        let order = lock_order_of(&mut tx, id).await?;
        let mut parcel = order.parcel().clone();
        require(&parcel, "reallocate", &[ShipmentStatus::AwaitingPick])?;
        let lines = lines(&mut tx, &parcel).await?;
        let categories = allocator::categories(lines.iter().map(|l| &l.category));
        let locations = store::locations(&mut tx).await?;
        let parcels_by_location = by_location(&order.parcels);
        let target = match raw_target.filter(|t| !t.trim().is_empty()) {
            None => allocator::alternative(
                &categories,
                &parcel.location_code,
                &locations,
                |code| accepts_lines(parcels_by_location.get(code)),
                |code| parcels_by_location.contains_key(code),
            )
            .ok_or_else(|| {
                ApiError::conflict("No other active warehouse location can take this parcel")
            })?,
            Some(raw) => checked_target(
                &code(raw),
                &parcel,
                &categories,
                &locations,
                &parcels_by_location,
            )?,
        };
        let now = state.clock.now();
        let Some(mut existing) = parcels_by_location.get(&target).cloned() else {
            parcel.location_code = target;
            parcel.last_actor = actor.to_owned();
            store::save(&mut tx, &mut parcel, now).await?;
            return Ok(store::view_of(&mut tx, &parcel).await?);
        };
        for line in &lines {
            add_units(&mut tx, &mut existing, line, line.quantity).await?;
            store::delete_line(&mut tx, line.id).await?;
        }
        store::delete(&mut tx, parcel.id).await?;
        existing.last_actor = actor.to_owned();
        store::save(&mut tx, &mut existing, now).await?;
        Ok(store::view_of(&mut tx, &existing).await?)
    }
    .await;
    finish(tx, result).await
}

/// Moves `missing` units of a product that could not be picked to the order's `AWAITING_PICK`
/// parcel at another active location stocking its category (a new parcel when there is none).
/// A parcel left without lines is removed. Returns the receiving parcel.
///
/// # Errors
/// 404/409 as listed in PORTING.md.
pub async fn short_pick(
    state: &AppState,
    id: i64,
    product_id: i64,
    missing: i32,
    actor: &str,
) -> ApiResult<ShipmentDto> {
    prepare(state, id).await?;
    let _guard = deferred::guard_parcel(state, id).await?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<ShipmentDto> = async {
        let order = lock_order_of(&mut tx, id).await?;
        let mut parcel = order.parcel().clone();
        require(&parcel, "short-pick", &[ShipmentStatus::AwaitingPick])?;
        let lines = lines(&mut tx, &parcel).await?;
        let line = lines
            .iter()
            .find(|l| l.product_id == product_id)
            .cloned()
            .ok_or_else(|| ApiError::not_found("Product is not in this shipment"))?;
        if missing > line.quantity {
            return Err(ApiError::conflict(format!(
                "Missing quantity exceeds the {} units of the product in this shipment",
                line.quantity
            ))
            .into());
        }
        let parcels_by_location = by_location(&order.parcels);
        let locations = store::locations(&mut tx).await?;
        let category = Some(line.category.clone().unwrap_or_default());
        let target = allocator::alternative(
            std::slice::from_ref(&category),
            &parcel.location_code,
            &locations,
            |code| accepts_lines(parcels_by_location.get(code)),
            |code| parcels_by_location.contains_key(code),
        )
        .ok_or_else(|| {
            ApiError::conflict(format!(
                "No other active warehouse location stocks {}",
                line.category.as_deref().unwrap_or("null")
            ))
        })?;
        let now = state.clock.now();
        let mut receiver = match parcels_by_location.get(&target) {
            Some(existing) => existing.clone(),
            None => {
                store::insert(
                    &mut tx,
                    parcel.order_id,
                    &parcel.username,
                    &target,
                    0,
                    actor,
                    now,
                )
                .await?
            }
        };
        add_units(&mut tx, &mut receiver, &line, missing).await?;
        receiver.last_actor = actor.to_owned();
        let remaining = line.quantity - missing;
        parcel.total_units -= missing;
        parcel.last_actor = actor.to_owned();
        if remaining == 0 {
            store::delete_line(&mut tx, line.id).await?;
        } else {
            store::set_line_quantity(&mut tx, line.id, remaining).await?;
        }
        if parcel.total_units == 0 {
            store::delete(&mut tx, parcel.id).await?;
        } else {
            store::save(&mut tx, &mut parcel, now).await?;
        }
        store::save(&mut tx, &mut receiver, now).await?;
        Ok(store::view_of(&mut tx, &receiver).await?)
    }
    .await;
    finish(tx, result).await
}

/// Orders (at most 100, lowest id first) with an open parcel whose expected backend state
/// differs from the backend's. Read-only; the backend is read outside any transaction.
///
/// # Errors
/// 503 while the backend is down.
pub async fn reconciliation(state: &AppState) -> ApiResult<Vec<ReconciliationDto>> {
    let order_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT order_id FROM shipments WHERE status IN ('AWAITING_PICK', 'PICKED', 'PACKED', 'SHIPPED') \
         ORDER BY order_id LIMIT 100",
    )
    .fetch_all(&state.pool)
    .await?;
    if order_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut backend_states: HashMap<i64, Option<FulfilmentState>> = HashMap::new();
    for order in state.backend.get_orders(&order_ids).await? {
        backend_states
            .entry(order.id)
            .or_insert(order.fulfilment_state);
    }
    let mut conn = state.pool.acquire().await?;
    let mut parcels: HashMap<i64, Vec<Shipment>> = HashMap::new();
    for parcel in sqlx::query_as::<_, Shipment>(concat!(
        "SELECT ",
        crate::fulfilment::store::shipment_columns!(),
        " FROM shipments WHERE order_id = ANY($1) ORDER BY id"
    ))
    .bind(&order_ids)
    .fetch_all(&mut *conn)
    .await?
    {
        parcels.entry(parcel.order_id).or_default().push(parcel);
    }
    let mirrored: HashMap<i64, Option<FulfilmentState>> =
        sqlx::query_as("SELECT order_id, mirrored_state FROM order_locks WHERE order_id = ANY($1)")
            .bind(&order_ids)
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .collect();
    let mut report = Vec::new();
    for order_id in order_ids {
        let order_parcels = parcels.remove(&order_id).unwrap_or_default();
        let last = mirrored.get(&order_id).copied().flatten();
        let statuses: Vec<ShipmentStatus> = order_parcels.iter().map(|p| p.status).collect();
        let expected = aggregate::target(last, aggregate::aggregate(&statuses));
        let backend = backend_states.get(&order_id).copied().flatten();
        if backend != Some(expected) {
            report.push(ReconciliationDto {
                order_id,
                backend_state: backend,
                aggregate_state: expected,
                last_mirrored_state: last,
                parcels: order_parcels
                    .into_iter()
                    .map(|p| ReconciliationParcel {
                        shipment_id: p.id,
                        location_code: p.location_code,
                        status: p.status,
                    })
                    .collect(),
            });
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::StockingRole::Primary;
    use chrono::NaiveDateTime;

    fn parcel(id: i64, location: &str, status: ShipmentStatus) -> Shipment {
        let at = NaiveDateTime::parse_from_str("2026-11-10T12:00:00", "%Y-%m-%dT%H:%M:%S").unwrap();
        Shipment {
            id,
            order_id: 7,
            username: "client".into(),
            location_code: location.into(),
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

    fn location(code: &str, active: bool, roles: &[(&str, StockingRole)]) -> Location {
        Location {
            code: code.into(),
            priority: 1,
            active,
            roles: roles
                .iter()
                .map(|(category, role)| ((*category).to_owned(), *role))
                .collect(),
        }
    }

    fn locations() -> Vec<Location> {
        vec![
            location("KRK", true, &[("*", Primary)]),
            location("GDN", true, &[("books", Primary)]),
            location("WAW", false, &[("*", Primary)]),
        ]
    }

    fn check(
        target: &str,
        categories: &[Option<String>],
        others: &[Shipment],
    ) -> ApiResult<String> {
        checked_target(
            target,
            &parcel(1, "KRK", ShipmentStatus::AwaitingPick),
            categories,
            &locations(),
            &by_location(others),
        )
    }

    fn conflict(result: ApiResult<String>) -> String {
        let error = result.unwrap_err();
        assert!(error.is_status(StatusCode::CONFLICT), "{error:?}");
        error.message()
    }

    #[test]
    fn location_codes_are_trimmed_and_upper_cased() {
        assert_eq!(code(" gdn "), "GDN");
        assert_eq!(code("krk1"), "KRK1");
    }

    #[test]
    fn lines_go_only_to_new_or_awaiting_pick_parcels() {
        assert!(accepts_lines(None));
        assert!(accepts_lines(Some(&parcel(
            1,
            "KRK",
            ShipmentStatus::AwaitingPick
        ))));
        for status in [
            ShipmentStatus::Picked,
            ShipmentStatus::Packed,
            ShipmentStatus::Shipped,
            ShipmentStatus::Delivered,
            ShipmentStatus::Cancelled,
        ] {
            assert!(!accepts_lines(Some(&parcel(1, "KRK", status))), "{status}");
        }
    }

    #[test]
    fn an_explicit_target_must_exist_differ_be_active_and_stock_every_category() {
        let books = [Some("Books".to_owned())];
        assert_eq!(check("GDN", &books, &[]).unwrap(), "GDN");
        let missing = check("XYZ", &books, &[]).unwrap_err();
        assert!(missing.is_status(StatusCode::NOT_FOUND));
        assert_eq!(missing.message(), "Warehouse location not found");
        assert_eq!(
            conflict(check("KRK", &books, &[])),
            "Shipment is already at KRK"
        );
        assert_eq!(
            conflict(check("WAW", &books, &[])),
            "Warehouse location WAW is not active"
        );
        assert_eq!(
            conflict(check("GDN", &[Some("Garden".to_owned())], &[])),
            "Warehouse location GDN does not stock Garden"
        );
        assert_eq!(
            conflict(check("GDN", &[None], &[])),
            "Warehouse location GDN does not stock null"
        );
    }

    #[test]
    fn an_explicit_target_with_a_parcel_of_the_order_needs_it_awaiting_pick() {
        let books = [Some("Books".to_owned())];
        let waiting = [parcel(2, "GDN", ShipmentStatus::AwaitingPick)];
        assert_eq!(check("GDN", &books, &waiting).unwrap(), "GDN");
        let picked = [parcel(2, "GDN", ShipmentStatus::Picked)];
        assert_eq!(
            conflict(check("GDN", &books, &picked)),
            "The order's parcel at GDN is already PICKED"
        );
    }

    #[test]
    fn location_views_list_their_categories_by_role() {
        let mut stocking = HashMap::new();
        stocking.insert(
            "KRK".to_owned(),
            (vec!["*".to_owned()], vec!["books".to_owned()]),
        );
        let view = location_dto(
            ("KRK".into(), "Krakow".into(), "Krakow".into(), true, 1),
            &stocking,
        );
        assert_eq!(
            serde_json::to_value(&view).unwrap(),
            serde_json::json!({"code": "KRK", "name": "Krakow", "city": "Krakow", "active": true,
                "priority": 1, "primaryCategories": ["*"], "backupCategories": ["books"]})
        );
        let bare = location_dto(
            ("GDN".into(), "Gdansk".into(), "Gdansk".into(), false, 2),
            &stocking,
        );
        assert!(bare.primary_categories.is_empty() && bare.backup_categories.is_empty());
    }

    #[test]
    fn parcels_are_indexed_by_location() {
        let parcels = [
            parcel(1, "KRK", ShipmentStatus::Picked),
            parcel(2, "GDN", ShipmentStatus::AwaitingPick),
        ];
        let indexed = by_location(&parcels);
        assert_eq!(indexed.len(), 2);
        assert_eq!(indexed["GDN"].id, 2);
    }
}
