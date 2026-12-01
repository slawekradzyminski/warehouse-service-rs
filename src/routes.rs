//! The HTTP API: routes, request bodies with their bean-validation rules, and the handlers.
//!
//! Handlers bind the path, query and body first (400 on failure), validate the body (400
//! with the field map), and only then check the caller's role (403), the order in which
//! Spring MVC resolves arguments before `@PreAuthorize` runs.

use axum::Router;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use std::any::Any;
use std::str::FromStr;
use tower_http::catch_panic::CatchPanicLayer;
use uuid::Uuid;

use crate::AppState;
use crate::auth::{self, Principal};
use crate::correlation::{self, REQUEST_ID_HEADER, TRACEPARENT_HEADER};
use crate::domain::{Carrier, ItemCondition, PurchaseOrderStatus, ReturnStatus, ShipmentStatus};
use crate::error::{self, ApiError, ApiResult};
use crate::extract::{Json, OptionalJson, QueryParams, clamp_page, long, rules, uuid};
use crate::fulfilment::{parcels, service as shipments};
use crate::metrics;
use crate::{purchasing, returns, stock, tracking};

type Reply = ApiResult<Response>;

#[expect(clippy::unnecessary_wraps, reason = "the handlers' common return type")]
fn ok<T: serde::Serialize>(value: &T) -> Reply {
    Ok(axum::Json(value).into_response())
}

#[expect(clippy::unnecessary_wraps, reason = "the handlers' common return type")]
fn created<T: serde::Serialize>(value: &T) -> Reply {
    Ok((StatusCode::CREATED, axum::Json(value)).into_response())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateShipmentRequest {
    order_id: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PackRequest {
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    weight_kg: Option<Decimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShipRequest {
    carrier: Option<Carrier>,
    tracking_number: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReallocateRequest {
    target_location: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShortPickRequest {
    product_id: Option<i64>,
    missing_quantity: Option<i32>,
}

#[derive(Deserialize)]
struct UpdateLocationRequest {
    active: Option<bool>,
}

const WEIGHT_RANGE: &str = "Package weight must be between 0.01 and 30.00 kg";

fn validate_weight(weight: Option<Decimal>) -> ApiResult<Decimal> {
    let weight =
        weight.ok_or_else(|| ApiError::validation("weightKg", "Package weight is required"))?;
    let mut errors = rules::Errors::new();
    let min = Decimal::from_str("0.01").unwrap_or_default();
    let max = Decimal::from_str("30.00").unwrap_or_default();
    if weight < min || weight > max {
        errors.push(("weightKg".into(), WEIGHT_RANGE.into()));
    }
    let normalized = weight.normalize();
    let integer_digits = normalized
        .mantissa()
        .unsigned_abs()
        .to_string()
        .len()
        .saturating_sub(normalized.scale() as usize);
    if normalized.scale() > 2 || integer_digits > 2 {
        errors.push((
            "weightKg".into(),
            "Package weight must have at most 2 decimals".into(),
        ));
    }
    rules::finish(errors)?;
    Ok(weight)
}

fn location_code_pattern(value: &str) -> bool {
    let trimmed = value.trim_matches(|c: char| c.is_whitespace());
    (1..=8).contains(&trimmed.len()) && trimmed.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// The Java service's public and internal routes.
pub fn router(state: AppState) -> Router {
    let warehouse = Router::new()
        .route("/queue", get(queue))
        .route("/shipments", post(create_shipment).get(list_shipments))
        .route("/shipments/{id}", get(get_shipment))
        .route("/shipments/{id}/pick-list", get(pick_list))
        .route("/shipments/{id}/pick", post(pick))
        .route("/shipments/{id}/pack", post(pack))
        .route("/shipments/{id}/ship", post(ship))
        .route("/shipments/{id}/deliver", post(deliver))
        .route("/shipments/{id}/carrier/advance", post(advance))
        .route("/shipments/{id}/cancel", post(cancel))
        .route("/shipments/{id}/reallocate", post(reallocate))
        .route("/shipments/{id}/short-pick", post(short_pick))
        .route("/locations", get(locations))
        .route("/locations/{code}", put(update_location))
        .route("/reconciliation", get(reconciliation));
    let stock = Router::new()
        .route("/reservations", post(reserve))
        .route("/reservations/{reservationId}/confirm", post(confirm))
        .route("/reservations/{reservationId}/release", post(release))
        .route("/adjustments", post(adjust))
        .route(
            "/items/{productId}",
            put(create_item).delete(delete_item).get(item),
        )
        .route("/movements", get(movements));
    let admin_returns = Router::new()
        .route("/{id}", get(admin_get_return))
        .route("/{id}/approve", post(approve_return))
        .route("/{id}/reject", post(reject_return))
        .route("/{id}/receive", post(receive_return))
        .route("/{id}/refund", post(refund_return));
    Router::new()
        .nest("/api/v1/warehouse", warehouse)
        .route("/api/v1/orders/{id}/shipment", get(order_shipment))
        .route("/api/v1/orders/{id}/shipments", get(order_shipments))
        .route("/api/v1/orders/{id}/shipment/tracking", get(order_tracking))
        .route("/api/v1/tracking/{trackingNumber}", get(public_tracking))
        .route("/api/v1/orders/{orderId}/returns", post(create_return))
        .route("/api/v1/returns", get(my_returns))
        .route("/api/v1/returns/{id}", get(my_return))
        .route("/api/v1/admin/returns", get(admin_list_returns))
        .nest("/api/v1/admin/returns", admin_returns)
        .route(
            "/api/v1/admin/suppliers",
            get(suppliers).post(create_supplier),
        )
        .route(
            "/api/v1/admin/purchase-orders",
            get(list_purchase_orders).post(create_purchase_order),
        )
        .route(
            "/api/v1/admin/purchase-orders/{id}",
            get(get_purchase_order).put(update_purchase_order),
        )
        .route(
            "/api/v1/admin/purchase-orders/{id}/submit",
            post(submit_purchase_order),
        )
        .route(
            "/api/v1/admin/purchase-orders/{id}/cancel",
            post(cancel_purchase_order),
        )
        .route(
            "/api/v1/admin/purchase-orders/{id}/receipts",
            post(receive_purchase_order),
        )
        .route(
            "/api/v1/admin/inventory/reorder-suggestions",
            get(reorder_suggestions),
        )
        .nest("/internal/v1/stock", stock)
        .merge(crate::actuator::router())
        .route_layer(middleware::from_fn(metrics::remember_route))
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth::security,
        ))
        .layer(catch_panics())
        .layer(middleware::from_fn_with_state(
            state.clone(),
            metrics::track,
        ))
        .layer(middleware::from_fn(error::boot_error_pages))
        .layer(middleware::from_fn(correlate))
        .with_state(state)
}

/// A panicking handler answers the Spring Boot 500 page (filled in by the outer error-page
/// layer) instead of dropping the connection; the panic hook has logged it already.
fn catch_panics() -> CatchPanicLayer<fn(Box<dyn Any + Send + 'static>) -> Response> {
    CatchPanicLayer::custom(panic_response as fn(Box<dyn Any + Send + 'static>) -> Response)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "the signature `CatchPanicLayer::custom` calls"
)]
fn panic_response(payload: Box<dyn Any + Send + 'static>) -> Response {
    tracing::error!(
        "Request failed: the handler panicked: {}",
        crate::supervise::panic_message(payload.as_ref())
    );
    error::boot_error(StatusCode::INTERNAL_SERVER_ERROR)
}

async fn not_found() -> Response {
    error::boot_error(StatusCode::NOT_FOUND)
}

async fn method_not_allowed() -> Response {
    error::boot_error(StatusCode::METHOD_NOT_ALLOWED)
}

/// Keeps a valid incoming `X-Request-Id` and the trace id of a valid `traceparent`, runs the
/// request under them (with tracing on, in a SERVER span) and returns `X-Request-Id`.
async fn correlate(request: Request, next: Next) -> Response {
    let (request_id, traceparent) = {
        let header = |name: &str| {
            request
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        (header(REQUEST_ID_HEADER), header(TRACEPARENT_HEADER))
    };
    let method = metrics::method_label(request.method()).to_lowercase();
    let scope = correlation::for_request(
        request_id.as_deref(),
        traceparent.as_deref(),
        format!("http {method}"),
    );
    let mut response = correlation::run(scope.clone(), next.run(request)).await;
    if let Ok(value) = HeaderValue::from_str(&scope.ids.request_id) {
        response.headers_mut().insert("X-Request-Id", value);
    }
    if let Some(context) = &scope.otel {
        use opentelemetry::trace::TraceContextExt;
        let span = context.span();
        if let Some(route) = response.extensions().get::<metrics::Route>() {
            span.update_name(format!("http {method} {}", route.0));
        }
        span.set_attribute(opentelemetry::KeyValue::new(
            "http.response.status_code",
            i64::from(response.status().as_u16()),
        ));
        let error = response
            .status()
            .is_server_error()
            .then_some("server error");
        correlation::end_span(&scope, error);
    }
    response
}

// --- warehouse -------------------------------------------------------------------------

async fn queue(State(state): State<AppState>, principal: Principal, query: QueryParams) -> Reply {
    let (page, size) = (query.int("page", 0)?, query.int("size", 20)?);
    principal.require_warehouse()?;
    let (page, size) = clamp_page(page, size);
    ok(&shipments::queue(
        &state,
        i32::try_from(page).unwrap_or(0),
        i32::try_from(size).unwrap_or(20),
    )
    .await?)
}

async fn create_shipment(
    State(state): State<AppState>,
    principal: Principal,
    Json(body): Json<CreateShipmentRequest>,
) -> Reply {
    let order_id = body
        .order_id
        .ok_or_else(|| ApiError::validation("orderId", "Order ID is required"))?;
    principal.require_warehouse()?;
    created(&shipments::create(&state, order_id, &principal.username).await?)
}

async fn list_shipments(
    State(state): State<AppState>,
    principal: Principal,
    query: QueryParams,
) -> Reply {
    let status = query.enumeration::<ShipmentStatus>(
        "status",
        "com.awesome.warehouse.entity.fulfilment.ShipmentStatus",
    )?;
    let (page, size) = clamp_page(query.int("page", 0)?, query.int("size", 20)?);
    principal.require_warehouse()?;
    ok(&shipments::list(&state, status, page, size).await?)
}

async fn get_shipment(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_warehouse()?;
    ok(&shipments::get(&state, id).await?)
}

async fn pick_list(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_warehouse()?;
    ok(&shipments::pick_list(&state, id).await?)
}

async fn pick(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_warehouse()?;
    ok(&shipments::pick(&state, id, &principal.username).await?)
}

async fn pack(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<PackRequest>,
) -> Reply {
    let id = long(&id)?;
    let weight = validate_weight(body.weight_kg)?;
    principal.require_warehouse()?;
    ok(&shipments::pack(&state, id, weight, &principal.username).await?)
}

async fn ship(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<ShipRequest>,
) -> Reply {
    let id = long(&id)?;
    let mut errors = rules::Errors::new();
    rules::not_null(
        &mut errors,
        "carrier",
        body.carrier.as_ref(),
        "Carrier is required",
    );
    if body
        .tracking_number
        .as_deref()
        .is_some_and(|t| t.trim().is_empty())
    {
        errors.push((
            "trackingNumber".into(),
            "Tracking number must not be blank".into(),
        ));
    }
    rules::finish(errors)?;
    principal.require_warehouse()?;
    let carrier = body.carrier.unwrap_or(Carrier::Dhl);
    ok(&tracking::ship(
        &state,
        id,
        carrier,
        body.tracking_number.as_deref(),
        &principal.username,
    )
    .await?)
}

async fn deliver(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_warehouse()?;
    ok(&tracking::deliver(&state, id, &principal.username).await?)
}

async fn advance(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_warehouse()?;
    ok(&tracking::advance(&state, id, &principal.username).await?)
}

async fn cancel(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_warehouse()?;
    let result = shipments::cancel(&state, id, &principal.username).await;
    state.trigger_notifications();
    ok(&result?)
}

async fn reallocate(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    OptionalJson(body): OptionalJson<ReallocateRequest>,
) -> Reply {
    let id = long(&id)?;
    let target = body.and_then(|b| b.target_location);
    if target.as_deref().is_some_and(|t| !location_code_pattern(t)) {
        return Err(ApiError::validation(
            "targetLocation",
            "Target location must be a location code",
        ));
    }
    principal.require_warehouse()?;
    ok(&parcels::reallocate(&state, id, target.as_deref(), &principal.username).await?)
}

async fn short_pick(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<ShortPickRequest>,
) -> Reply {
    let id = long(&id)?;
    let mut errors = rules::Errors::new();
    rules::not_null(
        &mut errors,
        "productId",
        body.product_id.as_ref(),
        "Product ID is required",
    );
    match body.missing_quantity {
        None => errors.push((
            "missingQuantity".into(),
            "Missing quantity is required".into(),
        )),
        Some(q) if q < 1 => errors.push((
            "missingQuantity".into(),
            "Missing quantity must be at least 1".into(),
        )),
        Some(_) => {}
    }
    rules::finish(errors)?;
    principal.require_warehouse()?;
    ok(&parcels::short_pick(
        &state,
        id,
        body.product_id.unwrap_or_default(),
        body.missing_quantity.unwrap_or_default(),
        &principal.username,
    )
    .await?)
}

async fn locations(State(state): State<AppState>, principal: Principal) -> Reply {
    principal.require_warehouse()?;
    ok(&parcels::locations(&state).await?)
}

async fn update_location(
    State(state): State<AppState>,
    principal: Principal,
    Path(code): Path<String>,
    Json(body): Json<UpdateLocationRequest>,
) -> Reply {
    let active = body
        .active
        .ok_or_else(|| ApiError::validation("active", "active is required"))?;
    principal.require_warehouse()?;
    ok(&parcels::update_location(&state, &code, active).await?)
}

async fn reconciliation(State(state): State<AppState>, principal: Principal) -> Reply {
    principal.require_warehouse()?;
    ok(&parcels::reconciliation(&state).await?)
}

// --- orders and tracking ---------------------------------------------------------------

async fn order_shipment(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    ok(&shipments::track_order(&state, id, &principal.username, principal.is_admin()).await?)
}

async fn order_shipments(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    ok(&shipments::order_shipments(&state, id, &principal.username, principal.is_admin()).await?)
}

async fn order_tracking(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    ok(&tracking::track_order(&state, id, &principal.username, principal.is_admin()).await?)
}

async fn public_tracking(State(state): State<AppState>, Path(number): Path<String>) -> Reply {
    ok(&tracking::track_public(&state, &number).await?)
}

// --- returns ---------------------------------------------------------------------------

async fn create_return(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<returns::CreateReturnRequest>,
) -> Reply {
    let order_id = long(&id)?;
    body.validate()?;
    created(&returns::create(&state, &principal.username, order_id, &body).await?)
}

async fn my_returns(
    State(state): State<AppState>,
    principal: Principal,
    query: QueryParams,
) -> Reply {
    let (page, size) = clamp_page(query.int("page", 0)?, query.int("size", 10)?);
    ok(&returns::mine(&state, &principal.username, page, size).await?)
}

async fn my_return(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    ok(&returns::get_mine(&state, &principal.username, id).await?)
}

async fn admin_list_returns(
    State(state): State<AppState>,
    principal: Principal,
    query: QueryParams,
) -> Reply {
    let status = query.enumeration::<ReturnStatus>(
        "status",
        "com.awesome.warehouse.entity.returns.ReturnStatus",
    )?;
    let (page, size) = clamp_page(query.int("page", 0)?, query.int("size", 20)?);
    principal.require_admin()?;
    ok(&returns::list(&state, status, page, size).await?)
}

async fn admin_get_return(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_admin()?;
    ok(&returns::get(&state, id).await?)
}

async fn approve_return(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_admin()?;
    ok(&returns::approve(&state, id).await?)
}

async fn reject_return(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<returns::RejectReturnRequest>,
) -> Reply {
    let id = long(&id)?;
    let note = body.validate()?;
    principal.require_admin()?;
    ok(&returns::reject(&state, id, &note).await?)
}

async fn receive_return(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<returns::ReceiveReturnRequest>,
) -> Reply {
    let id = long(&id)?;
    body.validate()?;
    principal.require_admin()?;
    let conditions: Vec<(i64, ItemCondition)> = body
        .items
        .iter()
        .flatten()
        .flatten()
        .filter_map(|item| Some((item.product_id?, item.condition?)))
        .collect();
    ok(&returns::receive(&state, id, &conditions).await?)
}

async fn refund_return(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_admin()?;
    ok(&returns::refund(&state, id).await?)
}

// --- purchasing ------------------------------------------------------------------------

async fn suppliers(State(state): State<AppState>, principal: Principal) -> Reply {
    principal.require_admin()?;
    ok(&purchasing::suppliers(&state).await?)
}

async fn create_supplier(
    State(state): State<AppState>,
    principal: Principal,
    Json(body): Json<purchasing::SupplierRequest>,
) -> Reply {
    body.validate()?;
    principal.require_admin()?;
    created(&purchasing::create_supplier(&state, &body).await?)
}

async fn list_purchase_orders(
    State(state): State<AppState>,
    principal: Principal,
    query: QueryParams,
) -> Reply {
    let status = query.enumeration::<PurchaseOrderStatus>(
        "status",
        "com.awesome.warehouse.entity.purchasing.PurchaseOrderStatus",
    )?;
    let (page, size) = clamp_page(query.int("page", 0)?, query.int("size", 20)?);
    principal.require_admin()?;
    ok(&purchasing::list(&state, status, page, size).await?)
}

async fn get_purchase_order(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_admin()?;
    ok(&purchasing::get(&state, id).await?)
}

async fn create_purchase_order(
    State(state): State<AppState>,
    principal: Principal,
    Json(body): Json<purchasing::PurchaseOrderRequest>,
) -> Reply {
    body.validate()?;
    principal.require_admin()?;
    created(&purchasing::create(&state, &body, &principal.username).await?)
}

async fn update_purchase_order(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<purchasing::PurchaseOrderRequest>,
) -> Reply {
    let id = long(&id)?;
    body.validate()?;
    principal.require_admin()?;
    ok(&purchasing::update(&state, id, &body).await?)
}

async fn submit_purchase_order(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_admin()?;
    ok(&purchasing::submit(&state, id).await?)
}

async fn cancel_purchase_order(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
) -> Reply {
    let id = long(&id)?;
    principal.require_admin()?;
    ok(&purchasing::cancel(&state, id).await?)
}

async fn receive_purchase_order(
    State(state): State<AppState>,
    principal: Principal,
    Path(id): Path<String>,
    Json(body): Json<purchasing::ReceiptRequest>,
) -> Reply {
    let id = long(&id)?;
    body.validate()?;
    principal.require_admin()?;
    ok(&purchasing::receive(&state, id, &body, &principal.username).await?)
}

async fn reorder_suggestions(
    State(state): State<AppState>,
    principal: Principal,
    query: QueryParams,
) -> Reply {
    let threshold = query.int("lowStockThreshold", 5)?;
    principal.require_admin()?;
    ok(&purchasing::reorder_suggestions(&state, threshold).await?)
}

// --- stock ledger ----------------------------------------------------------------------

async fn reserve(
    State(state): State<AppState>,
    Json(body): Json<stock::service::ReserveRequest>,
) -> Reply {
    body.validate()?;
    created(&stock::service::reserve(&state, &body).await?)
}

async fn confirm(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<stock::service::ConfirmRequest>,
) -> Reply {
    let id: Uuid = uuid(&id)?;
    let order_id = body.validate()?;
    ok(&stock::service::confirm(&state, id, order_id).await?)
}

async fn release(State(state): State<AppState>, Path(id): Path<String>) -> Reply {
    let id: Uuid = uuid(&id)?;
    ok(&stock::service::release(&state, id).await?)
}

async fn adjust(
    State(state): State<AppState>,
    Json(body): Json<stock::service::AdjustmentRequest>,
) -> Reply {
    body.validate()?;
    created(&stock::service::adjust(&state, &body).await?)
}

async fn create_item(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<stock::service::InitialStockRequest>,
) -> Reply {
    let product_id = long(&id)?;
    body.validate()?;
    let (item, was_created) = stock::service::create_item(&state, product_id, &body).await?;
    if was_created {
        created(&item)
    } else {
        ok(&item)
    }
}

async fn delete_item(State(state): State<AppState>, Path(id): Path<String>) -> Reply {
    let product_id = long(&id)?;
    stock::service::delete_item(&state, product_id).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn item(State(state): State<AppState>, Path(id): Path<String>) -> Reply {
    let product_id = long(&id)?;
    ok(&stock::service::item(&state, product_id).await?)
}

async fn movements(State(state): State<AppState>, query: QueryParams) -> Reply {
    let product_id = query.required_long("productId")?;
    let (page, size) = (query.int("page", 0)?, query.int("size", 20)?);
    ok(&stock::service::movements(&state, product_id, page, size).await?)
}

/// `servers[0].url` of the `OpenAPI` document, from the gateway's forwarded headers
/// (`SpringDocProxyConfig`).
#[must_use]
pub fn server_base_url(headers: &HeaderMap) -> String {
    let first = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    };
    let scheme = first("x-forwarded-proto").unwrap_or_else(|| "http".to_owned());
    let Some(host_with_port) = first("x-forwarded-host").or_else(|| first("host")) else {
        return "http://localhost:4003".to_owned();
    };
    let (host, mut port) = if host_with_port.starts_with('[') {
        match host_with_port.find(']') {
            Some(closing) => {
                let rest = &host_with_port[closing + 1..];
                let port = rest
                    .strip_prefix(':')
                    .filter(|p| !p.is_empty())
                    .map(str::to_owned);
                (host_with_port[..=closing].to_owned(), port)
            }
            None => (host_with_port.clone(), None),
        }
    } else {
        match host_with_port.split_once(':') {
            Some((host, port)) => (
                host.to_owned(),
                Some(port.to_owned()).filter(|p| !p.is_empty()),
            ),
            None => (host_with_port.clone(), None),
        }
    };
    if port.is_none() {
        port = first("x-forwarded-port");
    }
    let default = |port: &str| {
        (scheme.eq_ignore_ascii_case("http") && port == "80")
            || (scheme.eq_ignore_ascii_case("https") && port == "443")
    };
    match port {
        Some(port) if !default(&port) => format!("{scheme}://{host}:{port}"),
        _ => format!("{scheme}://{host}"),
    }
}

/// The `OpenAPI` document (the Java service's springdoc output) with this request's server URL.
pub async fn api_docs(headers: HeaderMap) -> Response {
    let mut document: Value =
        serde_json::from_str(include_str!("../openapi.json")).unwrap_or_else(|_| json!({}));
    document["servers"] =
        json!([{ "url": server_base_url(&headers), "description": "Generated server url" }]);
    axum::Json(document).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_panicking_handler_answers_the_boot_500_page() {
        let app = Router::new()
            .route(
                "/boom",
                get(|| async { std::hint::black_box(None::<u8>).expect("a bug").to_string() }),
            )
            .route("/fine", get(|| async { "fine" }))
            .layer(catch_panics())
            .layer(middleware::from_fn(error::boot_error_pages));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, app).into_future());
        let http = reqwest::Client::new();
        let response = http
            .get(format!("http://{address}/boom"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 500);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["status"], 500);
        assert_eq!(body["error"], "Internal Server Error");
        assert_eq!(body["path"], "/boom");
        let fine = http
            .get(format!("http://{address}/fine"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            fine.text().await.unwrap(),
            "fine",
            "the server keeps serving"
        );
    }

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.insert(*name, HeaderValue::from_str(value).unwrap());
        }
        map
    }

    #[test]
    fn the_production_gateway_advertises_https_without_the_default_port() {
        let url = server_base_url(&headers(&[
            ("host", "awesome.byst.re"),
            ("x-forwarded-host", "awesome.byst.re"),
            ("x-forwarded-proto", "https"),
            ("x-forwarded-port", "443"),
        ]));
        assert_eq!(url, "https://awesome.byst.re");
    }

    #[test]
    fn a_local_gateway_keeps_its_published_port() {
        let url = server_base_url(&headers(&[
            ("x-forwarded-host", "localhost:8081"),
            ("x-forwarded-port", "80"),
            ("x-forwarded-proto", "http"),
        ]));
        assert_eq!(url, "http://localhost:8081");
    }

    #[test]
    fn direct_calls_use_the_host_header() {
        assert_eq!(
            server_base_url(&headers(&[("host", "localhost:4003")])),
            "http://localhost:4003"
        );
    }

    #[test]
    fn weights_follow_the_bean_validation_rules() {
        let d = |text: &str| Some(Decimal::from_str(text).unwrap());
        assert!(validate_weight(d("1.25")).is_ok());
        assert!(validate_weight(d("30.00")).is_ok());
        assert!(validate_weight(d("0.001")).is_err());
        assert!(validate_weight(d("30.01")).is_err());
        assert!(validate_weight(None).is_err());
        assert!(location_code_pattern(" gdn "));
        assert!(!location_code_pattern("GDN-1"));
        assert!(!location_code_pattern(""));
    }

    fn weight_errors(text: &str) -> Vec<String> {
        match validate_weight(Some(Decimal::from_str(text).unwrap())) {
            Ok(_) => Vec::new(),
            Err(ApiError::Validation(errors)) => {
                errors.into_iter().map(|(_, message)| message).collect()
            }
            Err(other) => panic!("{other:?}"),
        }
    }

    #[test]
    fn weights_check_the_range_and_the_scale_separately() {
        assert_eq!(weight_errors("0.01"), Vec::<String>::new());
        assert_eq!(weight_errors("30"), Vec::<String>::new());
        assert_eq!(weight_errors("1.50000"), Vec::<String>::new());
        assert_eq!(
            weight_errors("0.009"),
            [WEIGHT_RANGE, "Package weight must have at most 2 decimals"]
        );
        assert_eq!(
            weight_errors("29.999"),
            ["Package weight must have at most 2 decimals"]
        );
        assert_eq!(weight_errors("0"), [WEIGHT_RANGE]);
        assert_eq!(weight_errors("-1"), [WEIGHT_RANGE]);
        assert_eq!(
            weight_errors("100"),
            [WEIGHT_RANGE, "Package weight must have at most 2 decimals"],
            "three integer digits"
        );
        assert!(matches!(
            validate_weight(None),
            Err(ApiError::Validation(errors)) if errors == [("weightKg".to_owned(), "Package weight is required".to_owned())]
        ));
        assert_eq!(
            validate_weight(Some(Decimal::from_str("2.5").unwrap()))
                .unwrap()
                .to_string(),
            "2.5"
        );
    }

    #[test]
    fn location_codes_are_one_to_eight_ascii_letters_or_digits() {
        assert!(location_code_pattern("KRK1"));
        assert!(location_code_pattern("ABCDEFGH"));
        assert!(location_code_pattern("\t krk \n"));
        assert!(!location_code_pattern("ABCDEFGHI"));
        assert!(!location_code_pattern("   "));
        assert!(!location_code_pattern("KR K"));
        assert!(!location_code_pattern("ŁDZ"));
        assert!(!location_code_pattern("KRK_1"));
    }

    #[test]
    fn without_any_host_the_local_default_is_advertised() {
        assert_eq!(server_base_url(&HeaderMap::new()), "http://localhost:4003");
        assert_eq!(
            server_base_url(&headers(&[("x-forwarded-proto", "https")])),
            "http://localhost:4003"
        );
    }

    #[test]
    fn forwarded_ports_apply_only_when_the_host_has_none() {
        assert_eq!(
            server_base_url(&headers(&[
                ("x-forwarded-host", "shop.test"),
                ("x-forwarded-proto", "https"),
                ("x-forwarded-port", "8443"),
            ])),
            "https://shop.test:8443"
        );
        assert_eq!(
            server_base_url(&headers(&[
                ("x-forwarded-host", "shop.test:9000"),
                ("x-forwarded-port", "8443"),
            ])),
            "http://shop.test:9000"
        );
        assert_eq!(
            server_base_url(&headers(&[("host", "shop.test:80")])),
            "http://shop.test"
        );
        assert_eq!(
            server_base_url(&headers(&[
                ("host", "shop.test:"),
                ("x-forwarded-port", "81")
            ])),
            "http://shop.test:81"
        );
        assert_eq!(
            server_base_url(&headers(&[
                ("host", "shop.test"),
                ("x-forwarded-proto", "  "),
            ])),
            "http://shop.test"
        );
    }

    #[test]
    fn ipv6_hosts_keep_their_brackets() {
        assert_eq!(
            server_base_url(&headers(&[("host", "[::1]:4003")])),
            "http://[::1]:4003"
        );
        assert_eq!(
            server_base_url(&headers(&[
                ("host", "[::1]"),
                ("x-forwarded-proto", "https"),
                ("x-forwarded-port", "443")
            ])),
            "https://[::1]"
        );
        assert_eq!(
            server_base_url(&headers(&[("host", "[::1")])),
            "http://[::1"
        );
    }

    #[tokio::test]
    async fn the_api_document_advertises_the_request_server() {
        let response = api_docs(headers(&[("host", "localhost:4003")])).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let document: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            document["servers"],
            json!([{"url": "http://localhost:4003", "description": "Generated server url"}])
        );
        assert!(document["paths"].is_object());
    }
}
