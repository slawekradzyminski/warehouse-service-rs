//! API errors and their bodies. The shapes (`{"message"}`, `{"field": "message"}`,
//! `{"error"}` and the `{"timestamp","status","error","path"}` error page) are part of the
//! public contract; clients and the e2e suites assert on them.

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

use crate::json::string_hash;

pub const BACKEND_UNAVAILABLE: &str = "Backend unavailable";
pub const DATABASE_UNAVAILABLE: &str = "Database unavailable";

/// Content type of the bodies written by the security filters.
pub const FILTER_JSON: &str = "application/json;charset=UTF-8";

#[derive(Debug, Clone)]
pub enum ApiError {
    /// A business error: `{"message": ...}`.
    Message { status: StatusCode, message: String },
    /// A stock error: `{"message": ..., "productId": ...}` (`productId` omitted when absent).
    Stock {
        status: StatusCode,
        message: String,
        product_id: Option<i64>,
    },
    /// Field validation: `{"field": "message", ...}`.
    Validation(Vec<(String, String)>),
    /// An invalid argument (bad path/query value, out-of-range parameter): `{"error": ...}`.
    IllegalArgument(String),
    /// The database cannot be reached: 503 `{"message":"Database unavailable"}`.
    DatabaseUnavailable(String),
    /// A constraint violation: 500.
    Integrity(String),
    /// Any other database failure: 500.
    Database(String),
    /// The generic error page (`{"timestamp","status","error","path"}`) with this status.
    Boot(StatusCode),
    /// An unexpected failure (a bug): 500 error page.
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

/// "The database cannot be reached": no pooled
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

/// Marker extension: the boot-error middleware fills in the error page body.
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

/// The error page for `status`; the middleware adds timestamp and path.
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
                json_response(StatusCode::BAD_REQUEST, json, &hash_ordered(errors))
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

/// The validation entries in a stable, hash-based order: entries are grouped by bucket of a
/// power-of-two table (16 slots, doubled past a 0.75 load factor) keyed by [`string_hash`],
/// and keep insertion order within a bucket. Clients and tests see this field order, so it
/// stays fixed. A later duplicate key replaces the earlier value.
fn hash_ordered(entries: Vec<(String, String)>) -> Value {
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
            reason = "the signed hash is reinterpreted bit for bit"
        )]
        let hash = string_hash(key) as u32;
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

/// Replaces the body of marked responses with the error page:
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
    fn validation_maps_follow_the_hash_order() {
        // Reference orders, recorded once and fixed since.
        let keys = |entries: &[&str]| -> Vec<String> {
            let body = hash_ordered(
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

    use std::borrow::Cow;

    /// A database error with just an SQL state.
    #[derive(Debug)]
    struct SqlState(&'static str);

    impl std::fmt::Display for SqlState {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "sql state {}", self.0)
        }
    }

    impl std::error::Error for SqlState {}

    impl sqlx::error::DatabaseError for SqlState {
        fn message(&self) -> &'static str {
            "failed"
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            Some(Cow::Borrowed(self.0))
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn sql_state(code: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(SqlState(code)))
    }

    #[test]
    fn unreachable_databases_are_recognised_by_kind_and_sql_state_class() {
        for error in [
            sqlx::Error::PoolTimedOut,
            sqlx::Error::PoolClosed,
            sqlx::Error::WorkerCrashed,
            sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionRefused)),
            sqlx::Error::Protocol("unexpected end of stream".into()),
            sql_state("08006"),
            sql_state("08001"),
        ] {
            assert!(database_unreachable(&error), "{error}");
            assert!(matches!(
                ApiError::from(error),
                ApiError::DatabaseUnavailable(_)
            ));
        }
        for error in [
            sqlx::Error::RowNotFound,
            sqlx::Error::Protocol(String::new()),
            sql_state("23505"),
            sql_state("42P01"),
        ] {
            assert!(!database_unreachable(&error), "{error}");
        }
    }

    #[test]
    fn constraint_violations_are_integrity_errors_and_the_rest_database_errors() {
        assert!(is_integrity_violation(&sql_state("23505")));
        assert!(is_integrity_violation(&sql_state("23503")));
        assert!(!is_integrity_violation(&sql_state("40001")));
        assert!(!is_integrity_violation(&sqlx::Error::RowNotFound));
        assert!(matches!(
            ApiError::from(sql_state("23505")),
            ApiError::Integrity(_)
        ));
        assert!(matches!(
            ApiError::from(sql_state("40001")),
            ApiError::Database(_)
        ));
        assert!(matches!(
            ApiError::from(sqlx::Error::RowNotFound),
            ApiError::Database(_)
        ));
    }

    #[test]
    fn every_variant_has_a_status_and_a_message() {
        let cases = [
            (ApiError::not_found("gone"), StatusCode::NOT_FOUND, "gone"),
            (ApiError::bad_request("bad"), StatusCode::BAD_REQUEST, "bad"),
            (
                ApiError::Stock {
                    status: StatusCode::CONFLICT,
                    message: "short".into(),
                    product_id: Some(1),
                },
                StatusCode::CONFLICT,
                "short",
            ),
            (
                ApiError::Validation(vec![("a".into(), "x".into()), ("b".into(), "y".into())]),
                StatusCode::BAD_REQUEST,
                "a: x, b: y",
            ),
            (
                ApiError::DatabaseUnavailable("pool timed out".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                DATABASE_UNAVAILABLE,
            ),
            (
                ApiError::Integrity("dup".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "dup",
            ),
            (
                ApiError::Database("boom".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "boom",
            ),
            (
                ApiError::Internal("bug".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "bug",
            ),
            (
                ApiError::Boot(StatusCode::NOT_FOUND),
                StatusCode::NOT_FOUND,
                "Not Found",
            ),
            (
                ApiError::Boot(StatusCode::from_u16(599).unwrap()),
                StatusCode::from_u16(599).unwrap(),
                "Error",
            ),
        ];
        for (error, status, message) in cases {
            assert_eq!(error.status(), status, "{error:?}");
            assert_eq!(error.message(), message, "{error:?}");
            assert_eq!(error.to_string(), message);
        }
    }

    #[test]
    fn is_status_only_matches_custom_and_stock_errors() {
        assert!(ApiError::not_found("x").is_status(StatusCode::NOT_FOUND));
        assert!(!ApiError::not_found("x").is_status(StatusCode::CONFLICT));
        assert!(
            ApiError::Stock {
                status: StatusCode::CONFLICT,
                message: String::new(),
                product_id: None
            }
            .is_status(StatusCode::CONFLICT)
        );
        assert!(!ApiError::Boot(StatusCode::NOT_FOUND).is_status(StatusCode::NOT_FOUND));
        assert!(!ApiError::validation("a", "b").is_status(StatusCode::BAD_REQUEST));
        assert!(
            !ApiError::DatabaseUnavailable(String::new())
                .is_status(StatusCode::SERVICE_UNAVAILABLE)
        );
    }

    async fn body_of(response: Response) -> (StatusCode, Option<String>, String) {
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|value| value.to_str().unwrap().to_owned());
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            content_type,
            String::from_utf8(bytes.to_vec()).unwrap(),
        )
    }

    #[tokio::test]
    async fn errors_answer_the_documented_bodies() {
        let json = Some("application/json".to_owned());
        assert_eq!(
            body_of(ApiError::conflict("Taken").into_response()).await,
            (
                StatusCode::CONFLICT,
                json.clone(),
                r#"{"message":"Taken"}"#.into()
            )
        );
        let stock = ApiError::Stock {
            status: StatusCode::CONFLICT,
            message: "Insufficient stock".into(),
            product_id: Some(42),
        };
        assert_eq!(
            body_of(stock.into_response()).await.2,
            r#"{"message":"Insufficient stock","productId":42}"#
        );
        let without_product = ApiError::Stock {
            status: StatusCode::NOT_FOUND,
            message: "Product not found".into(),
            product_id: None,
        };
        assert_eq!(
            body_of(without_product.into_response()).await.2,
            r#"{"message":"Product not found"}"#
        );
        assert_eq!(
            body_of(ApiError::IllegalArgument("For input string: \"x\"".into()).into_response())
                .await,
            (
                StatusCode::BAD_REQUEST,
                json.clone(),
                r#"{"error":"For input string: \"x\""}"#.into()
            )
        );
        assert_eq!(
            body_of(ApiError::DatabaseUnavailable("refused".into()).into_response()).await,
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json,
                r#"{"message":"Database unavailable"}"#.into()
            )
        );
    }

    #[tokio::test]
    async fn validation_errors_keep_the_last_message_per_field() {
        let error = ApiError::Validation(vec![
            ("name".into(), "first".into()),
            ("email".into(), "bad".into()),
            ("name".into(), "second".into()),
        ]);
        assert_eq!(
            body_of(error.into_response()).await.2,
            r#"{"name":"second","email":"bad"}"#
        );
        assert_eq!(hash_ordered(Vec::new()), serde_json::json!({}));
    }

    #[test]
    fn validation_maps_past_the_resize_threshold_keep_every_field() {
        let entries: Vec<(String, String)> = (0..40)
            .map(|index| (format!("lines[{index}].quantity"), index.to_string()))
            .collect();
        let body = hash_ordered(entries);
        let map = body.as_object().unwrap();
        assert_eq!(map.len(), 40);
        assert_eq!(map["lines[39].quantity"], "39");
    }

    #[tokio::test]
    async fn internal_failures_and_boot_errors_are_marked_for_the_error_page() {
        for error in [
            ApiError::Internal("bug".into()),
            ApiError::Database("x".into()),
            ApiError::Integrity("dup".into()),
        ] {
            let response = error.into_response();
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
            assert!(response.extensions().get::<BootErrorMarker>().is_some());
        }
        let response = ApiError::Boot(StatusCode::UNSUPPORTED_MEDIA_TYPE).into_response();
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert!(response.extensions().get::<BootErrorMarker>().is_some());
        let plain = ApiError::not_found("x").into_response();
        assert!(plain.extensions().get::<BootErrorMarker>().is_none());
    }

    #[tokio::test]
    async fn filter_errors_use_the_utf8_json_content_type() {
        assert_eq!(
            body_of(filter_error(StatusCode::UNAUTHORIZED, "Unauthorized")).await,
            (
                StatusCode::UNAUTHORIZED,
                Some(FILTER_JSON.to_owned()),
                r#"{"message":"Unauthorized"}"#.into()
            )
        );
    }
}
