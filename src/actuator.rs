//! Spring Boot Actuator's endpoints as the stack uses them: health (with the liveness and
//! readiness groups), Prometheus metrics, info and the discovery page, plus `/v3/api-docs`.

use std::time::Duration;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};

use crate::AppState;
use crate::notifications;
use crate::routes;
use crate::stock::jobs;

const ACTUATOR_JSON: &str = "application/vnd.spring-boot.actuator.v3+json";

fn actuator(status: StatusCode, body: &Value) -> Response {
    let mut response = (status, body.to_string()).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(ACTUATOR_JSON),
    );
    response
}

fn not_exposed() -> Response {
    StatusCode::NOT_FOUND.into_response()
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/actuator", get(links))
        .route("/actuator/health", get(health))
        .route("/actuator/health/{*path}", get(health_component))
        .route("/actuator/prometheus", get(prometheus))
        .route("/actuator/info", get(info))
        .route("/v3/api-docs", get(routes::api_docs))
}

async fn database_up(state: &AppState) -> bool {
    let check = async {
        let mut conn = state.pool.acquire().await?;
        sqlx::query("SELECT 1").execute(&mut *conn).await
    };
    matches!(
        tokio::time::timeout(Duration::from_secs(10), check).await,
        Ok(Ok(_))
    )
}

/// `UP` (or `DOWN` with 503 when the database does not answer); the ledger's `IMPORTING` is
/// ordered after `UP`, so the container healthcheck stays green during the import.
async fn health(State(state): State<AppState>) -> Response {
    if !state.config.exposes("health") {
        return not_exposed();
    }
    let groups = json!(["liveness", "readiness"]);
    if database_up(&state).await {
        actuator(StatusCode::OK, &json!({ "status": "UP", "groups": groups }))
    } else {
        actuator(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "status": "DOWN", "groups": groups }),
        )
    }
}

async fn health_component(State(state): State<AppState>, Path(path): Path<String>) -> Response {
    if !state.config.exposes("health") {
        return not_exposed();
    }
    let ready = state.readiness.is_ready();
    let importing = || {
        actuator(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "status": "IMPORTING" }),
        )
    };
    let up = || actuator(StatusCode::OK, &json!({ "status": "UP" }));
    match path.trim_end_matches('/') {
        "readiness" | "stockLedger" => {
            if ready {
                up()
            } else {
                importing()
            }
        }
        "liveness" | "livenessState" | "readinessState" | "ping" | "diskSpace" | "ssl" => up(),
        "db" => {
            if database_up(&state).await {
                up()
            } else {
                actuator(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &json!({ "status": "DOWN" }),
                )
            }
        }
        _ => not_exposed(),
    }
}

async fn prometheus(State(state): State<AppState>) -> Response {
    if !state.config.exposes("prometheus") {
        return not_exposed();
    }
    #[expect(clippy::cast_precision_loss, reason = "row counts stay far below 2^52")]
    let pending = notifications::count_pending(&state)
        .await
        .map_or(f64::NAN, |n| n as f64);
    #[expect(clippy::cast_precision_loss, reason = "row counts stay far below 2^52")]
    let levels = jobs::count_pending_levels(&state)
        .await
        .map_or(f64::NAN, |n| n as f64);
    let body = state.metrics.render(pending, levels);
    let mut response = body.into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain;version=0.0.4;charset=utf-8"),
    );
    response
}

/// Exposed or not, the Java service answers 404 here: Spring Boot 4 leaves the info endpoint
/// without contributors, so it is not available.
async fn info(_principal: crate::auth::Principal) -> Response {
    crate::error::boot_error(StatusCode::NOT_FOUND)
}

async fn links(
    State(state): State<AppState>,
    _principal: crate::auth::Principal,
    headers: HeaderMap,
) -> Response {
    let base = format!("{}/actuator", routes::server_base_url(&headers));
    let link = |path: &str, templated: bool| json!({ "href": format!("{base}{path}"), "templated": templated });
    let mut links = serde_json::Map::new();
    links.insert("self".into(), link("", false));
    if state.config.exposes("health") {
        links.insert("health".into(), link("/health", false));
        links.insert("health-path".into(), link("/health/{*path}", true));
    }
    if state.config.exposes("info") {
        links.insert("info".into(), link("/info", false));
    }
    if state.config.exposes("prometheus") {
        links.insert("prometheus".into(), link("/prometheus", false));
    }
    actuator(StatusCode::OK, &json!({ "_links": links }))
}
