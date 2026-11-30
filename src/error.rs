//! API errors and their bodies, identical to the Java service's
//! (`GlobalExceptionHandlerController`, `ErrorResponses` and Spring Boot's error page).

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

use crate::json::java_hash_code;

pub const BACKEND_UNAVAILABLE: &str = "Backend unavailable";
pub const DATABASE_UNAVAILABLE: &str = "Database unavailable";

/// Content type of the bodies written by the security filters (`ErrorResponses`).
pub const FILTER_JSON: &str = "application/json;charset=UTF-8";

#[derive(Debug, Clone)]
pub enum ApiError {
    /// `CustomException`: `{"message": ...}`.
    Message { status: StatusCode, message: String },
    /// `StockException`: `{"message": ..., "productId": ...}` (`productId` omitted when absent).
    Stock {
        status: StatusCode,
        message: String,
        product_id: Option<i64>,
    },
    /// Bean validation: `{"field": "message", ...}`.
    Validation(Vec<(String, String)>),
    /// `IllegalArgumentException`: `{"error": ...}`.
    IllegalArgument(String),
    /// The database cannot be reached: 503 `{"message":"Database unavailable"}`.
    DatabaseUnavailable(String),
    /// A constraint violation (`DataIntegrityViolationException`): 500.
    Integrity(String),
    /// Any other database failure: 500.
    Database(String),
    /// A Spring Boot error page (`{"timestamp","status","error","path"}`) with this status.
    Boot(StatusCode),
    /// An unexpected failure (a bug): 500 Spring Boot error page.
    Internal(String),
}

pub type ApiResult<T> = Result<T, ApiError>;

/// The outcome of work inside a transaction: most errors roll it back, but some are reported
/// after the commit, and some ask for a backend call made after the rollback (see
/// [`crate::fulfilment::deferred`]).
#[derive(Debug)]
pub enum TxError {
    Rollback(ApiError),
    Commit(ApiError),
    /// Roll back, make this backend call without holding a connection, then run the work again.
    Call(Box<crate::fulfilment::deferred::PendingCall>),
}

pub type TxResult<T> = Result<T, TxError>;

impl ApiError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        ApiError::Message {
            status,
            message: message.into(),
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    #[must_use]
    pub fn backend_unavailable() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, BACKEND_UNAVAILABLE)
    }

    pub fn validation(field: impl Into<String>, message: impl Into<String>) -> Self {
        ApiError::Validation(vec![(field.into(), message.into())])
    }

    /// The HTTP status this error answers with.
    #[must_use]
    pub fn status(&self) -> StatusCode {
        match self {
            ApiError::Message { status, .. }
            | ApiError::Stock { status, .. }
            | ApiError::Boot(status) => *status,
            ApiError::Validation(_) | ApiError::IllegalArgument(_) => StatusCode::BAD_REQUEST,
            ApiError::DatabaseUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            ApiError::Integrity(_) | ApiError::Database(_) | ApiError::Internal(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        }
    }

    /// The message of a `CustomException`-like error, for logs and outbox rows.
    #[must_use]
    pub fn message(&self) -> String {
        match self {
            ApiError::Message { message, .. }
            | ApiError::Stock { message, .. }
            | ApiError::IllegalArgument(message)
            | ApiError::Integrity(message)
            | ApiError::Database(message)
            | ApiError::Internal(message) => message.clone(),
            ApiError::DatabaseUnavailable(_) => DATABASE_UNAVAILABLE.to_owned(),
            ApiError::Validation(errors) => errors
                .iter()
                .map(|(field, message)| format!("{field}: {message}"))
                .collect::<Vec<_>>()
                .join(", "),
            ApiError::Boot(status) => status.canonical_reason().unwrap_or("Error").to_owned(),
        }
    }

    /// Whether this is a `CustomException` with exactly this status.
    #[must_use]
    pub fn is_status(&self, status: StatusCode) -> bool {
        matches!(self, ApiError::Message { status: s, .. } | ApiError::Stock { status: s, .. } if *s == status)
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message())
    }
}

impl std::error::Error for ApiError {}

impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        if database_unreachable(&error) {
            return ApiError::DatabaseUnavailable(error.to_string());
        }
        if is_integrity_violation(&error) {
            return ApiError::Integrity(error.to_string());
        }
        ApiError::Database(error.to_string())
    }
}

/// "The database cannot be reached" (`DatabaseUnavailable` in the Java service): no pooled
/// connection in time, an I/O or TLS failure, a closed pool, or an SQL state of class `08`.
#[must_use]
pub fn database_unreachable(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Protocol(message) => !message.is_empty(),
        sqlx::Error::Database(db) => db.code().is_some_and(|code| code.starts_with("08")),
        _ => false,
    }
}

/// A constraint violation (SQL state class `23`), e.g. a duplicate key.
#[must_use]
pub fn is_integrity_violation(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(db) if db.code().is_some_and(|code| code.starts_with("23")))
}

/// Marker extension: the boot-error middleware fills in the Spring Boot error body.
#[derive(Debug, Clone, Copy)]
pub struct BootErrorMarker;

fn json_response(status: StatusCode, content_type: &'static str, body: &Value) -> Response {
    let mut response = (status, body.to_string()).into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

/// A `{"message": ...}` body as written by the security filters.
#[must_use]
pub fn filter_error(status: StatusCode, message: &str) -> Response {
    json_response(status, FILTER_JSON, &json!({ "message": message }))
}

/// A Spring Boot error page for `status`; the middleware adds timestamp and path.
#[must_use]
pub fn boot_error(status: StatusCode) -> Response {
    let mut response = status.into_response();
    response.extensions_mut().insert(BootErrorMarker);
    response
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let json = "application/json";
        match self {
            ApiError::Message { status, message } => {
                json_response(status, json, &json!({ "message": message }))
            }
            ApiError::Stock {
                status,
                message,
                product_id,
            } => {
                let mut body = Map::new();
                body.insert("message".into(), Value::String(message));
                if let Some(product_id) = product_id {
                    body.insert("productId".into(), Value::from(product_id));
                }
                json_response(status, json, &Value::Object(body))
            }
            ApiError::Validation(errors) => {
                json_response(StatusCode::BAD_REQUEST, json, &java_hash_map(errors))
            }
            ApiError::IllegalArgument(message) => {
                json_response(StatusCode::BAD_REQUEST, json, &json!({ "error": message }))
            }
            ApiError::DatabaseUnavailable(cause) => {
                tracing::warn!("Database unavailable: {cause}");
                json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json,
                    &json!({ "message": DATABASE_UNAVAILABLE }),
                )
            }
            ApiError::Boot(status) => boot_error(status),
            ApiError::Integrity(cause) | ApiError::Database(cause) | ApiError::Internal(cause) => {
                tracing::error!("Request failed: {cause}");
                boot_error(StatusCode::INTERNAL_SERVER_ERROR)
            }
        }
    }
}

/// The entries in the iteration order of a `java.util.HashMap` with the default capacity,
/// which is the order Jackson writes the validation map in. Later duplicates replace earlier
/// values, as `put` does.
fn java_hash_map(entries: Vec<(String, String)>) -> Value {
    let mut unique: Vec<(String, String)> = Vec::new();
    for (key, value) in entries {
        match unique.iter_mut().find(|(existing, _)| *existing == key) {
            Some(entry) => entry.1 = value,
            None => unique.push((key, value)),
        }
    }
    let mut capacity: u32 = 16;
    while unique.len() > (capacity as usize) * 3 / 4 {
        capacity *= 2;
    }
    let bucket = |key: &str| {
        #[expect(
            clippy::cast_sign_loss,
            reason = "Java's hash is reinterpreted bit for bit"
        )]
        let hash = java_hash_code(key) as u32;
        (hash ^ (hash >> 16)) & (capacity - 1)
    };
    // Stable sort: entries of one bucket keep their insertion order.
    unique.sort_by_key(|(key, _)| bucket(key));
    Value::Object(
        unique
            .into_iter()
            .map(|(key, value)| (key, Value::String(value)))
            .collect(),
    )
}

/// Replaces the body of marked responses with Spring Boot's error page:
/// `{"timestamp":"...","status":404,"error":"Not Found","path":"/..."}`.
pub async fn boot_error_pages(request: Request, next: Next) -> Response {
    let path = request.uri().path().to_owned();
    let response = next.run(request).await;
    if response.extensions().get::<BootErrorMarker>().is_none() {
        return response;
    }
    let status = response.status();
    let (mut parts, _) = response.into_parts();
    let timestamp = chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3f+00:00")
        .to_string();
    let body = json!({
        "timestamp": timestamp,
        "status": status.as_u16(),
        "error": status.canonical_reason().unwrap_or("Error"),
        "path": path,
    });
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(body.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_maps_follow_java_hash_map_order() {
        // Key orders printed by the JDK's HashMap.keySet() for the same puts.
        let keys = |entries: &[&str]| -> Vec<String> {
            let body = java_hash_map(
                entries
                    .iter()
                    .map(|key| ((*key).to_owned(), String::new()))
                    .collect(),
            );
            body.as_object().unwrap().keys().cloned().collect()
        };
        assert_eq!(
            keys(&["name", "email", "leadTimeDays"]),
            ["name", "leadTimeDays", "email"]
        );
        assert_eq!(
            keys(&["reservationId", "username", "lines", "lines[0].productId"]),
            ["reservationId", "lines[0].productId", "lines", "username"]
        );
    }

    #[test]
    fn statuses_and_messages() {
        assert_eq!(
            ApiError::backend_unavailable().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(ApiError::conflict("x").is_status(StatusCode::CONFLICT));
        assert_eq!(
            ApiError::IllegalArgument("bad".into()).status(),
            StatusCode::BAD_REQUEST
        );
    }
}
