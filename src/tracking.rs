//! Carrier tracking and the simulated carrier (`TrackingService`, `CarrierRoute`,
//! `CarrierNetwork`, `CarrierSimulator`, `TrackingNumberGenerator`).

use axum::http::StatusCode;
use chrono::NaiveDateTime;
use rand::RngExt;
use serde::Serialize;
use sqlx::PgConnection;

use crate::AppState;
use crate::clock::delta;
use crate::domain::{Carrier, NotificationTemplate, ShipmentStatus, TrackingStatus};
use crate::error::{ApiError, ApiResult, TxError, TxResult};
use crate::fulfilment::deferred;
use crate::fulfilment::service::{self, lock_order_of, normalise_tracking_number};
use crate::fulfilment::store::{self, Shipment, ShipmentDto};
use crate::json::{ldt, ldt_opt, string_hash};
use crate::notifications;

/// `lastActor` of a parcel delivered by the simulated carrier.
pub const CARRIER_ACTOR: &str = "carrier";
pub const NOT_ADVANCEABLE: &str = "Only simulated SHIPPED shipments can be advanced";
const BATCH_SIZE: i64 = 100;
const WAREHOUSE_LOCATION: &str = "Awesome Testing Warehouse, Krakow";
const CITIES: [&str; 6] = ["Warsaw", "Krakow", "Gdansk", "Wroclaw", "Poznan", "Lodz"];
/// `IN_TRANSIT` scans before the parcel goes out for delivery: sorting hub, then depot.
const TRANSIT_SCANS: usize = 2;

fn name(carrier: Carrier) -> &'static str {
    match carrier {
        Carrier::Inpost => "InPost",
        Carrier::Dpd => "DPD",
        Carrier::Dhl => "DHL",
        Carrier::Ups => "UPS",
    }
}

fn hub(carrier: Carrier) -> &'static str {
    match carrier {
        Carrier::Inpost => "InPost Sorting Centre, Pruszkow",
        Carrier::Dpd => "DPD Hub, Strykow",
        Carrier::Dhl => "DHL Hub, Leipzig",
        Carrier::Ups => "UPS Air Hub, Cologne",
    }
}

/// Nominal door-to-door days, used for the estimate of manually tracked parcels.
fn transit_days(carrier: Carrier) -> i64 {
    match carrier {
        Carrier::Inpost => 1,
        Carrier::Dpd | Carrier::Dhl => 2,
        Carrier::Ups => 3,
    }
}

/// The delivery city, derived from the tracking number (`string_hash` modulo 6, never negative).
#[must_use]
pub fn city(tracking_number: &str) -> &'static str {
    let index = string_hash(tracking_number).rem_euclid(6);
    CITIES[usize::try_from(index).unwrap_or(0)]
}

/// True when the wrapping absolute value of the tracking number's `string_hash` is a multiple of 5.
#[must_use]
pub fn fails_first_attempt(tracking_number: &str) -> bool {
    string_hash(tracking_number).wrapping_abs() % 5 == 0
}

/// The status of the next scan after `history` (oldest first); `None` once delivered.
#[must_use]
pub fn next(history: &[TrackingStatus], fails_first: bool) -> Option<TrackingStatus> {
    let Some(last) = history.last() else {
        return Some(TrackingStatus::LabelCreated);
    };
    let count = |status: TrackingStatus| history.iter().filter(|s| **s == status).count();
    Some(match last {
        TrackingStatus::LabelCreated => TrackingStatus::InTransit,
        TrackingStatus::InTransit => {
            if count(TrackingStatus::InTransit) < TRANSIT_SCANS {
                TrackingStatus::InTransit
            } else {
                TrackingStatus::OutForDelivery
            }
        }
        TrackingStatus::OutForDelivery => {
            if fails_first && !history.contains(&TrackingStatus::DeliveryFailed) {
                TrackingStatus::DeliveryFailed
            } else {
                TrackingStatus::Delivered
            }
        }
        TrackingStatus::DeliveryFailed => TrackingStatus::OutForDelivery,
        TrackingStatus::Delivered => return None,
    })
}

/// Scans still needed until DELIVERED; 0 once delivered.
#[must_use]
pub fn remaining_steps(history: &[TrackingStatus], fails_first: bool) -> i32 {
    let mut route = history.to_vec();
    let mut steps = 0;
    while let Some(status) = next(&route, fails_first) {
        route.push(status);
        steps += 1;
    }
    steps
}

/// Location and description of a scan of the simulated carrier.
#[must_use]
pub fn scan_text(
    carrier: Carrier,
    tracking_number: &str,
    status: TrackingStatus,
    history: &[TrackingStatus],
) -> (String, String) {
    let carrier_name = name(carrier);
    let city = city(tracking_number);
    let depot = format!("{carrier_name} depot, {city}");
    match status {
        TrackingStatus::LabelCreated => (
            WAREHOUSE_LOCATION.to_owned(),
            format!("Shipping label created; the parcel is waiting for {carrier_name} pickup"),
        ),
        TrackingStatus::InTransit if history.contains(&TrackingStatus::InTransit) => {
            (depot, "Arrived at the delivery depot".to_owned())
        }
        TrackingStatus::InTransit => (
            hub(carrier).to_owned(),
            "Collected from the sender and sorted at the hub".to_owned(),
        ),
        TrackingStatus::OutForDelivery => (
            depot,
            if history.contains(&TrackingStatus::DeliveryFailed) {
                "Out for delivery again (second attempt)"
            } else {
                "Out for delivery with the courier"
            }
            .to_owned(),
        ),
        TrackingStatus::DeliveryFailed => (
            city.to_owned(),
            "Delivery attempt failed: the recipient was not available. The courier will try again"
                .to_owned(),
        ),
        TrackingStatus::Delivered => (
            city.to_owned(),
            if carrier == Carrier::Inpost {
                "Delivered to the parcel locker"
            } else {
                "Delivered to the recipient"
            }
            .to_owned(),
        ),
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct TrackingEvent {
    status: TrackingStatus,
    location: String,
    description: String,
    occurred_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackingEventDto {
    pub status: TrackingStatus,
    pub location: String,
    pub description: String,
    #[serde(with = "ldt")]
    pub occurred_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackingDto {
    pub shipment_id: i64,
    pub order_id: i64,
    pub carrier: Option<Carrier>,
    pub tracking_number: Option<String>,
    pub simulated: bool,
    pub current_status: Option<TrackingStatus>,
    #[serde(with = "ldt_opt")]
    pub estimated_delivery: Option<NaiveDateTime>,
    pub events: Vec<TrackingEventDto>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicTrackingDto {
    pub shipment_id: i64,
    pub carrier: Option<Carrier>,
    pub tracking_number: Option<String>,
    pub simulated: bool,
    pub current_status: Option<TrackingStatus>,
    #[serde(with = "ldt_opt")]
    pub estimated_delivery: Option<NaiveDateTime>,
    pub events: Vec<TrackingEventDto>,
}

async fn history(conn: &mut PgConnection, shipment_id: i64) -> ApiResult<Vec<TrackingEvent>> {
    Ok(sqlx::query_as(
        "SELECT status, location, description, occurred_at FROM tracking_events WHERE shipment_id = $1 ORDER BY id",
    )
    .bind(shipment_id)
    .fetch_all(conn)
    .await?)
}

async fn record(
    conn: &mut PgConnection,
    shipment_id: i64,
    status: TrackingStatus,
    location: &str,
    description: &str,
    at: NaiveDateTime,
) -> ApiResult<()> {
    sqlx::query(
        "INSERT INTO tracking_events (shipment_id, status, location, description, occurred_at) VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(shipment_id)
    .bind(status)
    .bind(location)
    .bind(description)
    .bind(at)
    .execute(conn)
    .await?;
    Ok(())
}

async fn tracking(
    state: &AppState,
    conn: &mut PgConnection,
    shipment: &Shipment,
) -> ApiResult<TrackingDto> {
    let history = history(conn, shipment.id).await?;
    let statuses: Vec<TrackingStatus> = history.iter().map(|e| e.status).collect();
    let estimated = match shipment.status {
        ShipmentStatus::Delivered => shipment.delivered_at,
        ShipmentStatus::Shipped => match (shipment.simulated, history.last()) {
            (true, Some(last)) => {
                let remaining = remaining_steps(
                    &statuses,
                    fails_first_attempt(shipment.tracking_number.as_deref().unwrap_or("")),
                );
                let step = delta(state.config.carrier_step_interval);
                Some(last.occurred_at + step * remaining)
            }
            _ => match (shipment.shipped_at, shipment.carrier) {
                (Some(at), Some(carrier)) => {
                    Some(at + chrono::TimeDelta::days(transit_days(carrier)))
                }
                _ => None,
            },
        },
        _ => None,
    };
    Ok(TrackingDto {
        shipment_id: shipment.id,
        order_id: shipment.order_id,
        carrier: shipment.carrier,
        tracking_number: shipment.tracking_number.clone(),
        simulated: shipment.simulated,
        current_status: history.last().map(|e| e.status),
        estimated_delivery: estimated,
        events: history
            .into_iter()
            .map(|e| TrackingEventDto {
                status: e.status,
                location: e.location,
                description: e.description,
                occurred_at: e.occurred_at,
            })
            .collect(),
    })
}

/// A random tracking number in the carrier's format, unique among existing shipments.
async fn generate(conn: &mut PgConnection, carrier: Carrier) -> ApiResult<String> {
    for _ in 0..5 {
        let candidate = candidate(carrier);
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM shipments WHERE tracking_number = $1)",
        )
        .bind(&candidate)
        .fetch_one(&mut *conn)
        .await?;
        if !exists {
            return Ok(candidate);
        }
    }
    Err(ApiError::Internal(format!(
        "Could not generate a unique {carrier} tracking number"
    )))
}

fn candidate(carrier: Carrier) -> String {
    const DIGITS: &[u8] = b"0123456789";
    const UPS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let random = |alphabet: &[u8], length: usize| -> String {
        let mut rng = rand::rng();
        (0..length)
            .map(|_| char::from(alphabet[rng.random_range(0..alphabet.len())]))
            .collect()
    };
    match carrier {
        Carrier::Inpost => random(DIGITS, 24),
        Carrier::Dpd => random(DIGITS, 14),
        Carrier::Dhl => random(DIGITS, 10),
        Carrier::Ups => format!("1Z{}", random(UPS, 16)),
    }
}

/// PACKED to SHIPPED plus the `LABEL_CREATED` scan; without a tracking number the parcel goes
/// to the simulated carrier.
///
/// # Errors
/// 400/404/409/503.
pub async fn ship(
    state: &AppState,
    id: i64,
    carrier: Carrier,
    tracking_number: Option<&str>,
    actor: &str,
) -> ApiResult<ShipmentDto> {
    let _guard = deferred::guard_parcel(state, id).await?;
    let outcome = deferred::run(state, |mut tx| async move {
        let result = async {
            let tx = &mut tx;
            let simulated = tracking_number.is_none();
            let number = match tracking_number {
                None => generate(tx, carrier).await?,
                Some(raw) => raw.to_owned(),
            };
            let number = normalise_tracking_number(carrier, &number)?;
            let (dto, parcel) =
                service::ship_in(state, tx, id, carrier, &number, simulated, actor).await?;
            let (location, description) =
                scan_text(carrier, &number, TrackingStatus::LabelCreated, &[]);
            record(
                tx,
                parcel.id,
                TrackingStatus::LabelCreated,
                &location,
                &description,
                state.clock.now(),
            )
            .await?;
            Ok(dto)
        }
        .await;
        (tx, result)
    })
    .await;
    state.trigger_notifications();
    outcome
}

/// Manual delivery confirmation (SHIPPED to DELIVERED) plus the DELIVERED scan.
///
/// # Errors
/// 404/409/503.
pub async fn deliver(state: &AppState, id: i64, actor: &str) -> ApiResult<ShipmentDto> {
    let _guard = deferred::guard_parcel(state, id).await?;
    let outcome = deferred::run(state, |mut tx| async move {
        let result = async {
            let tx = &mut tx;
            let (dto, parcel) = service::deliver_in(state, tx, id, actor).await?;
            let tracking_number = parcel.tracking_number.clone().unwrap_or_default();
            record(
                tx,
                parcel.id,
                TrackingStatus::Delivered,
                city(&tracking_number),
                "Delivery confirmed by the warehouse",
                state.clock.now(),
            )
            .await?;
            Ok(dto)
        }
        .await;
        (tx, result)
    })
    .await;
    state.trigger_notifications();
    outcome
}

/// One scan of the simulated carrier, in the caller's transaction.
async fn step(
    state: &AppState,
    conn: &mut PgConnection,
    shipment: &Shipment,
    at: NaiveDateTime,
    actor: &str,
) -> TxResult<()> {
    let history: Vec<TrackingStatus> = history(conn, shipment.id)
        .await?
        .into_iter()
        .map(|e| e.status)
        .collect();
    let tracking_number = shipment.tracking_number.clone().unwrap_or_default();
    let Some(next) = next(&history, fails_first_attempt(&tracking_number)) else {
        // The scans already end with DELIVERED although the parcel is still SHIPPED.
        tracing::warn!(
            "Shipment {} has a DELIVERED scan but is {}; not advanced",
            shipment.id,
            shipment.status
        );
        return Err(ApiError::conflict(NOT_ADVANCEABLE).into());
    };
    let template = match next {
        TrackingStatus::Delivered => {
            service::deliver_in(state, conn, shipment.id, actor).await?;
            None
        }
        TrackingStatus::OutForDelivery => Some(NotificationTemplate::ShipmentOutForDelivery),
        TrackingStatus::DeliveryFailed => Some(NotificationTemplate::ShipmentDeliveryFailed),
        _ => None,
    };
    if let Some(template) = template {
        notifications::enqueue(
            conn,
            &notifications::carrier_update(
                &shipment.username,
                template,
                shipment.order_id,
                shipment.carrier,
                shipment.tracking_number.as_deref(),
            ),
            state.clock.now(),
        )
        .await?;
    }
    let carrier = shipment.carrier.unwrap_or(Carrier::Dhl);
    let (location, description) = scan_text(carrier, &tracking_number, next, &history);
    record(conn, shipment.id, next, &location, &description, at).await?;
    Ok(())
}

fn advanceable(shipment: &Shipment) -> bool {
    shipment.simulated && shipment.status == ShipmentStatus::Shipped
}

/// Fast-forwards a simulated SHIPPED parcel by one scan, ignoring the step interval.
///
/// # Errors
/// 404, 409 `Only simulated SHIPPED shipments can be advanced`, 503.
pub async fn advance(state: &AppState, id: i64, actor: &str) -> ApiResult<TrackingDto> {
    let _guard = deferred::guard_parcel(state, id).await?;
    let outcome = deferred::run(state, |mut tx| async move {
        let result = async {
            let tx = &mut tx;
            let shipment = lock_order_of(tx, id).await?.parcel().clone();
            if !advanceable(&shipment) {
                return Err(ApiError::conflict(NOT_ADVANCEABLE).into());
            }
            step(state, tx, &shipment, state.clock.now(), actor).await?;
            let shipment = store::find(tx, id)
                .await?
                .ok_or_else(service::shipment_not_found)?;
            Ok(tracking(state, tx, &shipment).await?)
        }
        .await;
        (tx, result)
    })
    .await;
    state.trigger_notifications();
    outcome
}

/// Scheduled step: advances the parcel by one scan if it is still a simulated SHIPPED parcel
/// whose latest scan is at least one step interval old.
async fn advance_if_idle(state: &AppState, id: i64, now: NaiveDateTime) -> ApiResult<bool> {
    let _guard = deferred::guard_parcel(state, id).await?;
    let outcome = deferred::run(state, |mut tx| async move {
        let result = async {
            let tx = &mut tx;
            let shipment = lock_order_of(tx, id).await?.parcel().clone();
            let last = history(tx, id).await?.last().map(|e| e.occurred_at);
            let cutoff = now - delta(state.config.carrier_step_interval);
            if !advanceable(&shipment) || last.is_some_and(|at| at > cutoff) {
                return Ok(false);
            }
            step(state, tx, &shipment, now, CARRIER_ACTOR).await?;
            Ok(true)
        }
        .await;
        (tx, result)
    })
    .await;
    state.trigger_notifications();
    outcome
}

/// Advances every idle simulated parcel by one scan as of `now`; a backend outage ends the run.
///
/// # Errors
/// Database failures while listing the parcels.
pub async fn advance_idle(state: &AppState, now: NaiveDateTime) -> ApiResult<usize> {
    let cutoff = now - delta(state.config.carrier_step_interval);
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT s.id FROM shipments s WHERE s.simulated = true AND s.status = 'SHIPPED' AND NOT EXISTS \
         (SELECT 1 FROM tracking_events e WHERE e.shipment_id = s.id AND e.occurred_at > $1) ORDER BY s.id LIMIT $2",
    )
    .bind(cutoff)
    .bind(BATCH_SIZE)
    .fetch_all(&state.pool)
    .await?;
    let mut advanced = 0;
    for id in ids {
        match advance_if_idle(state, id, now).await {
            Ok(true) => advanced += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!("Carrier step for shipment {id} failed: {}", error.message());
                if error.status() == StatusCode::SERVICE_UNAVAILABLE {
                    break;
                }
            }
        }
    }
    Ok(advanced)
}

/// The carrier tracking of an order's first parcel.
///
/// # Errors
/// 404 like `GET .../shipment`; backend failures.
pub async fn track_order(
    state: &AppState,
    order_id: i64,
    username: &str,
    admin: bool,
) -> ApiResult<TrackingDto> {
    let first = service::track_order(state, order_id, username, admin).await?;
    let mut conn = state.pool.acquire().await?;
    let shipment = store::find(&mut conn, first.id)
        .await?
        .ok_or_else(service::shipment_not_found)?;
    tracking(state, &mut conn, &shipment).await
}

/// Anonymous tracking by tracking number (trimmed, upper-cased), the latest parcel with it.
///
/// # Errors
/// 404 "Tracking number not found".
pub async fn track_public(state: &AppState, raw: &str) -> ApiResult<PublicTrackingDto> {
    let number = raw.trim().to_uppercase();
    let mut conn = state.pool.acquire().await?;
    let shipment: Option<Shipment> = sqlx::query_as(concat!(
        "SELECT ",
        crate::fulfilment::store::shipment_columns!(),
        " FROM shipments WHERE tracking_number = $1 ORDER BY id DESC LIMIT 1"
    ))
    .bind(&number)
    .fetch_optional(&mut *conn)
    .await?;
    let shipment = shipment.ok_or_else(|| ApiError::not_found("Tracking number not found"))?;
    let tracking = tracking(state, &mut conn, &shipment).await?;
    Ok(PublicTrackingDto {
        shipment_id: tracking.shipment_id,
        carrier: tracking.carrier,
        tracking_number: tracking.tracking_number,
        simulated: tracking.simulated,
        current_status: tracking.current_status,
        estimated_delivery: tracking.estimated_delivery,
        events: tracking.events,
    })
}

impl From<TxError> for ApiError {
    fn from(error: TxError) -> Self {
        match error {
            TxError::Rollback(error) | TxError::Commit(error) => error,
            TxError::Call(call) => ApiError::Internal(format!(
                "Backend call {call:?} requested outside fulfilment::deferred::run"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use TrackingStatus::{Delivered, DeliveryFailed, InTransit, LabelCreated, OutForDelivery};

    #[test]
    fn the_route_runs_hub_depot_out_for_delivery_delivered() {
        let mut route = vec![];
        while let Some(status) = next(&route, false) {
            route.push(status);
        }
        assert_eq!(
            route,
            [
                LabelCreated,
                InTransit,
                InTransit,
                OutForDelivery,
                Delivered
            ]
        );
        assert_eq!(remaining_steps(&[], false), 5);
        assert_eq!(remaining_steps(&route, false), 0);
        assert_eq!(
            next(&route, false),
            None,
            "a delivered parcel has no next scan"
        );
    }

    #[test]
    fn a_failing_first_attempt_goes_out_for_delivery_again() {
        let mut route = vec![];
        while let Some(status) = next(&route, true) {
            route.push(status);
        }
        assert_eq!(
            route,
            [
                LabelCreated,
                InTransit,
                InTransit,
                OutForDelivery,
                DeliveryFailed,
                OutForDelivery,
                Delivered
            ]
        );
    }

    #[test]
    fn scan_texts_are_deterministic() {
        // "1234567890".hashCode() = -2054162789: floorMod(.., 6) = 1 (Krakow), abs % 5 = 4.
        assert_eq!(city("1234567890"), "Krakow");
        assert!(!fails_first_attempt("1234567890"));
        let (location, description) =
            scan_text(Carrier::Dhl, "1234567890", InTransit, &[LabelCreated]);
        assert_eq!(location, "DHL Hub, Leipzig");
        assert_eq!(
            description,
            "Collected from the sender and sorted at the hub"
        );
        let (location, _) = scan_text(
            Carrier::Dhl,
            "1234567890",
            InTransit,
            &[LabelCreated, InTransit],
        );
        assert_eq!(location, "DHL depot, Krakow");
        let (_, description) = scan_text(Carrier::Inpost, "1", Delivered, &[]);
        assert_eq!(description, "Delivered to the parcel locker");
    }

    #[test]
    fn generated_tracking_numbers_match_the_carrier_formats() {
        for carrier in Carrier::ALL {
            for _ in 0..20 {
                assert!(carrier.accepts_tracking_number(&candidate(*carrier)));
            }
        }
    }

    #[test]
    fn every_city_is_reachable_and_the_choice_is_stable() {
        let mut seen: Vec<&str> = (0..60).map(|n| city(&n.to_string())).collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), CITIES.len());
        assert_eq!(city("1234567890"), city("1234567890"));
        // "".hashCode() = 0.
        assert_eq!(city(""), "Warsaw");
    }

    #[test]
    fn the_most_negative_hash_neither_panics_nor_fails_the_first_attempt() {
        // "polygenelubricants".hashCode() is Integer.MIN_VALUE: floorMod(.., 6) = 4 and
        // Math.abs(MIN_VALUE) % 5 = -3.
        assert_eq!(city("polygenelubricants"), "Poznan");
        assert!(!fails_first_attempt("polygenelubricants"));
        // "".hashCode() = 0 and 0 % 5 == 0.
        assert!(fails_first_attempt(""));
    }

    #[test]
    fn the_route_continues_from_any_point_of_its_history() {
        assert_eq!(next(&[], true), Some(LabelCreated));
        assert_eq!(next(&[LabelCreated, InTransit], false), Some(InTransit));
        assert_eq!(
            next(&[LabelCreated, InTransit, InTransit], false),
            Some(OutForDelivery)
        );
        assert_eq!(next(&[DeliveryFailed], false), Some(OutForDelivery));
        assert_eq!(
            next(&[OutForDelivery, DeliveryFailed, OutForDelivery], true),
            Some(Delivered),
            "only the first attempt fails"
        );
        assert_eq!(next(&[Delivered], true), None);
        assert_eq!(remaining_steps(&[], true), 7);
        assert_eq!(
            remaining_steps(&[LabelCreated, InTransit, InTransit, OutForDelivery], true),
            3
        );
        assert_eq!(remaining_steps(&[Delivered], true), 0);
    }

    #[test]
    fn every_scan_has_a_location_and_a_description() {
        let number = "1234567890";
        let history = [LabelCreated, InTransit, InTransit, OutForDelivery];
        let (location, description) = scan_text(Carrier::Dpd, number, LabelCreated, &[]);
        assert_eq!(location, "Awesome Testing Warehouse, Krakow");
        assert_eq!(
            description,
            "Shipping label created; the parcel is waiting for DPD pickup"
        );
        assert_eq!(
            scan_text(Carrier::Ups, number, OutForDelivery, &history[..3]),
            (
                "UPS depot, Krakow".to_owned(),
                "Out for delivery with the courier".to_owned()
            )
        );
        let failed = scan_text(Carrier::Ups, number, DeliveryFailed, &history);
        assert_eq!(failed.0, "Krakow");
        assert!(failed.1.starts_with("Delivery attempt failed"));
        let again = scan_text(
            Carrier::Ups,
            number,
            OutForDelivery,
            &[OutForDelivery, DeliveryFailed],
        );
        assert_eq!(again.1, "Out for delivery again (second attempt)");
        assert_eq!(
            scan_text(Carrier::Dhl, number, Delivered, &history).1,
            "Delivered to the recipient"
        );
        assert_eq!(
            scan_text(Carrier::Inpost, number, InTransit, &[LabelCreated]).0,
            "InPost Sorting Centre, Pruszkow"
        );
    }

    #[test]
    fn carriers_have_names_hubs_and_transit_days() {
        let table: Vec<_> = Carrier::ALL
            .iter()
            .map(|c| (name(*c), hub(*c), transit_days(*c)))
            .collect();
        assert_eq!(
            table,
            [
                ("InPost", "InPost Sorting Centre, Pruszkow", 1),
                ("DPD", "DPD Hub, Strykow", 2),
                ("DHL", "DHL Hub, Leipzig", 2),
                ("UPS", "UPS Air Hub, Cologne", 3),
            ]
        );
    }
}
