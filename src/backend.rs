//! The backend's internal API (`/internal/v1`), called with `X-Service-Token`.
//!
//! Errors follow `BackendErrorMapper`: a 4xx keeps its status and `message` (the reason phrase
//! when the body has none); a rejected service token (401), a 5xx, a connection failure, a
//! timeout or a missing body become 503 "Backend unavailable".

use std::collections::BTreeMap;
use std::time::Duration;

use axum::http::StatusCode;
use chrono::NaiveDateTime;
use reqwest::Method;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::correlation;
use crate::domain::{FulfilmentState, InventoryMovementType, NotificationTemplate, OrderStatus};
use crate::error::{ApiError, ApiResult};
use crate::json::{ldt, ldt_opt};
use crate::nullable::or_default;

pub const SERVICE_TOKEN_HEADER: &str = "X-Service-Token";

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Address {
    pub street: Option<String>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub zip_code: Option<String>,
    pub country: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderItem {
    pub id: Option<i64>,
    pub product_id: i64,
    pub product_name: Option<String>,
    pub category: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub quantity: i32,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub unit_price: Option<Decimal>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Order {
    pub id: i64,
    pub username: Option<String>,
    pub status: Option<OrderStatus>,
    pub fulfilment_state: Option<FulfilmentState>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub subtotal_amount: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub discount_amount: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub total_amount: Option<Decimal>,
    pub coupon_code: Option<String>,
    pub shipping_address: Option<Address>,
    #[serde(default, deserialize_with = "or_default")]
    pub items: Vec<OrderItem>,
    #[serde(default, with = "ldt_opt")]
    pub created_at: Option<NaiveDateTime>,
    #[serde(default, with = "ldt_opt")]
    pub updated_at: Option<NaiveDateTime>,
}

impl Order {
    #[must_use]
    pub fn username(&self) -> &str {
        self.username.as_deref().unwrap_or("")
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", bound(deserialize = "T: Deserialize<'de>"))]
pub struct Page<T> {
    #[serde(default, deserialize_with = "or_default")]
    pub content: Vec<T>,
    #[serde(default, deserialize_with = "or_default")]
    pub page_number: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub page_size: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub total_elements: i64,
    #[serde(default, deserialize_with = "or_default")]
    pub total_pages: i32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Product {
    pub id: i64,
    pub name: Option<String>,
    pub category: Option<String>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub price: Option<Decimal>,
    #[serde(default, deserialize_with = "or_default")]
    pub stock_quantity: i32,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StockLevel {
    pub product_id: i64,
    pub quantity: i32,
    pub ledger_version: i64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct StockLevelsResponse {
    #[serde(default, deserialize_with = "or_default")]
    pub applied: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub ignored: i32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportedMovement {
    pub id: Option<i64>,
    pub order_id: Option<i64>,
    #[serde(rename = "type")]
    pub kind: InventoryMovementType,
    #[serde(default, deserialize_with = "or_default")]
    pub delta: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub quantity_after: i32,
    pub actor: Option<String>,
    pub reason: Option<String>,
    pub request_id: Option<Uuid>,
    #[serde(with = "ldt")]
    pub created_at: NaiveDateTime,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportedStockItem {
    pub product_id: i64,
    #[serde(default, deserialize_with = "or_default")]
    pub quantity: i32,
    #[serde(default, deserialize_with = "or_default")]
    pub movements: Vec<ExportedMovement>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryExportPage {
    #[serde(default, deserialize_with = "or_default")]
    pub items: Vec<ExportedStockItem>,
    pub next_after_product_id: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderReference {
    order_id: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationRequest {
    pub request_id: Uuid,
    pub username: String,
    pub template: NotificationTemplate,
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderRefundRequest {
    pub request_id: Uuid,
    #[serde(with = "rust_decimal::serde::arbitrary_precision")]
    pub amount: Decimal,
    pub reference: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Jwk {
    pub kty: Option<String>,
    pub kid: Option<String>,
    pub alg: Option<String>,
    pub n: Option<String>,
    pub e: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct JwkSet {
    #[serde(default, deserialize_with = "or_default")]
    pub keys: Vec<Jwk>,
}

/// One event of the backend's domain event feed (also the body of a broker message).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeedEvent {
    #[serde(default, deserialize_with = "or_default")]
    pub sequence: i64,
    pub id: Option<Uuid>,
    #[serde(rename = "type")]
    pub kind: Option<String>,
    #[serde(default, deserialize_with = "instant")]
    pub occurred_at: Option<chrono::DateTime<chrono::Utc>>,
    pub order_id: Option<i64>,
    pub username: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub data: serde_json::Map<String, Value>,
    pub request_id: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
}

impl FeedEvent {
    #[must_use]
    pub fn kind(&self) -> &str {
        self.kind.as_deref().unwrap_or("null")
    }

    #[must_use]
    pub fn id_text(&self) -> String {
        self.id
            .map_or_else(|| "null".to_owned(), |id| id.to_string())
    }
}

/// An `Instant` (`2026-11-15T10:00:00.000Z`); an unparsable value fails the event like Jackson.
fn instant<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, D::Error> {
    match Option::<String>::deserialize(deserializer)? {
        None => Ok(None),
        Some(text) => chrono::DateTime::parse_from_rfc3339(&text)
            .map(|value| Some(value.with_timezone(&chrono::Utc)))
            .map_err(|_| serde::de::Error::custom(format!("invalid instant {text}"))),
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventFeedPage {
    #[serde(default, deserialize_with = "or_default")]
    pub events: Vec<FeedEvent>,
    #[serde(default, deserialize_with = "or_default")]
    pub next_cursor: i64,
    #[serde(default, deserialize_with = "or_default")]
    pub has_more: bool,
}

#[derive(Clone)]
pub struct BackendClient {
    http: reqwest::Client,
    base_url: String,
    service_token: String,
    read_timeout: Duration,
}

impl BackendClient {
    /// # Panics
    /// When the HTTP client cannot be built (no TLS is configured, so it can always be built).
    #[must_use]
    pub fn new(
        base_url: &str,
        service_token: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .http1_only()
            .build()
            .expect("HTTP client");
        BackendClient {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            service_token: service_token.to_owned(),
            read_timeout,
        }
    }

    /// Sends one request and returns the status and body; transport failures are 503.
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> ApiResult<(StatusCode, Vec<u8>)> {
        let (request_id, traceparent, span) = correlation::outbound(method.as_str());
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.base_url))
            .timeout(self.read_timeout)
            .header(SERVICE_TOKEN_HEADER, &self.service_token)
            .header("Accept", "application/json")
            .header("X-Request-Id", request_id)
            .header("traceparent", traceparent);
        if let Some(body) = body {
            request = request
                .header("Content-Type", "application/json")
                .body(body.to_string());
        }
        let result = async {
            let response = request.send().await?;
            let status = StatusCode::from_u16(response.status().as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let bytes = response.bytes().await?;
            Ok::<_, reqwest::Error>((status, bytes.to_vec()))
        }
        .await;
        if let Some(span) = &span {
            correlation::end_span(
                span,
                result.as_ref().err().map(ToString::to_string).as_deref(),
            );
        }
        match result {
            Ok((status, body)) if status.is_success() => Ok((status, body)),
            Ok((status, body)) => Err(error_from_response(status, &body)),
            Err(error) => Err(unavailable(&error.to_string())),
        }
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> ApiResult<T> {
        let (_, bytes) = self.send(method, path, body).await?;
        if bytes.is_empty() {
            return Err(unavailable("Backend returned an empty body"));
        }
        match serde_json::from_slice::<Option<T>>(&bytes) {
            Ok(Some(value)) => Ok(value),
            Ok(None) => Err(unavailable("Backend returned an empty body")),
            Err(error) => Err(unavailable(&format!(
                "Unreadable backend response: {error}"
            ))),
        }
    }

    /// # Errors
    /// See the module documentation.
    pub async fn get_order(&self, order_id: i64) -> ApiResult<Order> {
        self.call(
            Method::GET,
            &format!("/internal/v1/orders/{order_id}"),
            None,
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn fulfilment_queue(&self, page: i32, size: i32) -> ApiResult<Page<Order>> {
        self.call(
            Method::GET,
            &format!("/internal/v1/orders?status=PAID&fulfilment=NONE&page={page}&size={size}"),
            None,
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn get_orders(&self, ids: &[i64]) -> ApiResult<Vec<Order>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        self.call(
            Method::GET,
            &format!("/internal/v1/orders?ids={}", join(ids)),
            None,
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn orders_awaiting_pick(&self, page: i32, size: i32) -> ApiResult<Page<Order>> {
        self.call(
            Method::GET,
            &format!(
                "/internal/v1/orders?status=PAID&fulfilment=AWAITING_PICK&page={page}&size={size}"
            ),
            None,
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn update_fulfilment(
        &self,
        order_id: i64,
        state: FulfilmentState,
    ) -> ApiResult<Order> {
        self.call(
            Method::PUT,
            &format!("/internal/v1/orders/{order_id}/fulfilment"),
            Some(serde_json::json!({ "state": state })),
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn warehouse_cancel(&self, order_id: i64) -> ApiResult<Order> {
        self.call(
            Method::POST,
            &format!("/internal/v1/orders/{order_id}/warehouse-cancel"),
            None,
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn get_products(&self, ids: &[i64]) -> ApiResult<Vec<Product>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        self.call(
            Method::GET,
            &format!("/internal/v1/products?ids={}", join(ids)),
            None,
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn get_all_products(&self) -> ApiResult<Vec<Product>> {
        self.call(Method::GET, "/internal/v1/products", None).await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn push_stock_levels(&self, levels: &[StockLevel]) -> ApiResult<StockLevelsResponse> {
        self.call(
            Method::POST,
            "/internal/v1/inventory/levels",
            Some(serde_json::json!({ "levels": levels })),
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn export_inventory(
        &self,
        after_product_id: Option<i64>,
        limit: i32,
    ) -> ApiResult<InventoryExportPage> {
        let path = match after_product_id {
            Some(after) => {
                format!("/internal/v1/inventory/export?afterProductId={after}&limit={limit}")
            }
            None => format!("/internal/v1/inventory/export?limit={limit}"),
        };
        self.call(Method::GET, &path, None).await
    }

    /// The order the backend saved for a reservation; `None` on 404.
    ///
    /// # Errors
    /// See the module documentation.
    pub async fn order_id_by_reservation(&self, reservation_id: Uuid) -> ApiResult<Option<i64>> {
        match self
            .call::<OrderReference>(
                Method::GET,
                &format!("/internal/v1/orders/by-reservation/{reservation_id}"),
                None,
            )
            .await
        {
            Ok(reference) => reference
                .order_id
                .map(Some)
                .ok_or_else(|| unavailable("Backend returned an empty body")),
            Err(error) if error.is_status(StatusCode::NOT_FOUND) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// # Errors
    /// See the module documentation.
    pub async fn send_notification(&self, request: &NotificationRequest) -> ApiResult<()> {
        let body = serde_json::to_value(request).map_err(|e| ApiError::Internal(e.to_string()))?;
        self.send(Method::POST, "/internal/v1/notifications", Some(body))
            .await
            .map(|_| ())
    }

    /// # Errors
    /// See the module documentation.
    pub async fn refund_order(
        &self,
        order_id: i64,
        request: &OrderRefundRequest,
    ) -> ApiResult<Order> {
        let body = serde_json::to_value(request).map_err(|e| ApiError::Internal(e.to_string()))?;
        self.call(
            Method::POST,
            &format!("/internal/v1/orders/{order_id}/refunds"),
            Some(body),
        )
        .await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn jwks(&self) -> ApiResult<JwkSet> {
        self.call(Method::GET, "/internal/v1/jwks.json", None).await
    }

    /// # Errors
    /// See the module documentation.
    pub async fn events(&self, after: i64, limit: i32, types: &[&str]) -> ApiResult<EventFeedPage> {
        let mut path = format!("/internal/v1/events?after={after}&limit={limit}");
        if !types.is_empty() {
            path.push_str("&types=");
            path.push_str(&types.join(","));
        }
        self.call(Method::GET, &path, None).await
    }
}

fn join(ids: &[i64]) -> String {
    ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",")
}

fn unavailable(cause: &str) -> ApiError {
    tracing::error!("Backend internal API is unreachable: {cause}");
    ApiError::backend_unavailable()
}

/// `BackendErrorMapper.fromResponse`.
#[must_use]
pub fn error_from_response(status: StatusCode, body: &[u8]) -> ApiError {
    if status == StatusCode::UNAUTHORIZED {
        tracing::error!(
            "Backend rejected the warehouse service token; check WAREHOUSE_SERVICE_TOKEN"
        );
        return ApiError::backend_unavailable();
    }
    if !status.is_client_error() {
        tracing::error!(
            "Backend internal API failed with status {}",
            status.as_u16()
        );
        return ApiError::backend_unavailable();
    }
    let status = if status.canonical_reason().is_some() {
        status
    } else {
        StatusCode::BAD_REQUEST
    };
    let message = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|json| {
            json.get("message")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .filter(|message| !message.trim().is_empty())
        .unwrap_or_else(|| {
            status
                .canonical_reason()
                .unwrap_or("Bad Request")
                .to_owned()
        });
    ApiError::new(status, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_errors_keep_status_and_message() {
        for status in [400, 404, 409, 422] {
            let status = StatusCode::from_u16(status).unwrap();
            let error = error_from_response(status, br#"{"message":"Order not found"}"#);
            assert!(error.is_status(status));
            assert_eq!(error.message(), "Order not found");
        }
    }

    #[test]
    fn unusable_bodies_fall_back_to_the_reason_phrase() {
        for body in [
            &b""[..],
            b"not json",
            br#"{"message":"  "}"#,
            br#"{"message":3}"#,
        ] {
            let error = error_from_response(StatusCode::NOT_FOUND, body);
            assert_eq!(error.message(), "Not Found");
        }
    }

    #[test]
    fn non_standard_client_statuses_become_bad_request() {
        let error = error_from_response(StatusCode::from_u16(499).unwrap(), b"");
        assert!(error.is_status(StatusCode::BAD_REQUEST));
        assert_eq!(error.message(), "Bad Request");
    }

    #[test]
    fn a_rejected_token_and_server_errors_mean_backend_unavailable() {
        for status in [401, 500, 502, 503] {
            let error = error_from_response(StatusCode::from_u16(status).unwrap(), b"{}");
            assert!(error.is_status(StatusCode::SERVICE_UNAVAILABLE));
            assert_eq!(error.message(), "Backend unavailable");
        }
    }

    #[test]
    fn snapshots_accept_explicit_nulls() {
        let order: Order = serde_json::from_str(
            r#"{"id":1,"username":"client","status":"PAID","fulfilmentState":null,"items":null,
                "totalAmount":10.00,"createdAt":"2026-11-10T12:00:00.123456","updatedAt":null}"#,
        )
        .unwrap();
        assert!(order.items.is_empty());
        assert_eq!(order.total_amount.unwrap().to_string(), "10.00");
        let event: FeedEvent = serde_json::from_str(
            r#"{"sequence":1,"id":"8e0d5f8c-6b7a-4f43-9c1e-5a7d2b9e0c11","type":"order.cancelled",
                "occurredAt":"2026-11-11T09:30:15.123Z","orderId":999,"data":null}"#,
        )
        .unwrap();
        assert!(event.data.is_empty());
        assert!(serde_json::from_str::<FeedEvent>(r#"{"occurredAt":"yesterday"}"#).is_err());
    }

    #[test]
    fn redirects_and_other_non_client_statuses_mean_backend_unavailable() {
        for status in [301, 304, 200] {
            let error = error_from_response(StatusCode::from_u16(status).unwrap(), b"");
            assert!(error.is_status(StatusCode::SERVICE_UNAVAILABLE), "{status}");
        }
        let throttled = error_from_response(StatusCode::TOO_MANY_REQUESTS, b"");
        assert!(throttled.is_status(StatusCode::TOO_MANY_REQUESTS));
        assert_eq!(throttled.message(), "Too Many Requests");
        let unicode = error_from_response(
            StatusCode::CONFLICT,
            r#"{"message":"Zamówienie anulowane"}"#.as_bytes(),
        );
        assert_eq!(unicode.message(), "Zamówienie anulowane");
        let nested = error_from_response(StatusCode::CONFLICT, br#"{"error":{"message":"x"}}"#);
        assert_eq!(nested.message(), "Conflict");
    }

    #[test]
    fn pages_products_and_exports_read_nulls_as_defaults() {
        let page: Page<Product> = serde_json::from_str(
            r#"{"content":[{"id":1,"name":null,"stockQuantity":null,"price":19.90}],
                "pageNumber":null,"pageSize":20,"totalElements":null,"totalPages":1}"#,
        )
        .unwrap();
        assert_eq!(page.page_number, 0);
        assert_eq!(page.total_elements, 0);
        assert_eq!(page.content[0].stock_quantity, 0);
        assert_eq!(page.content[0].price.unwrap().to_string(), "19.90");
        let empty: Page<Product> = serde_json::from_str("{}").unwrap();
        assert!(empty.content.is_empty());
        let export: InventoryExportPage = serde_json::from_str(
            r#"{"items":[{"productId":1,"quantity":5,"movements":[
                {"id":9,"type":"INITIAL_STOCK","delta":5,"quantityAfter":5,"createdAt":"2026-11-01T09:15:30.123456"}
            ]}],"nextAfterProductId":null}"#,
        )
        .unwrap();
        let movement = &export.items[0].movements[0];
        assert_eq!(movement.kind, InventoryMovementType::InitialStock);
        assert_eq!(movement.actor, None);
        assert_eq!(export.next_after_product_id, None);
        assert!(
            serde_json::from_str::<ExportedMovement>(
                r#"{"type":"STOLEN","createdAt":"2026-11-01T09:15:30"}"#
            )
            .is_err()
        );
        let levels: StockLevelsResponse = serde_json::from_str(r#"{"applied":null}"#).unwrap();
        assert_eq!((levels.applied, levels.ignored), (0, 0));
    }

    #[test]
    fn feed_events_default_their_names_and_convert_instants_to_utc() {
        let bare: FeedEvent = serde_json::from_str("{}").unwrap();
        assert_eq!(bare.kind(), "null");
        assert_eq!(bare.id_text(), "null");
        assert_eq!(bare.sequence, 0);
        let offset: FeedEvent =
            serde_json::from_str(r#"{"occurredAt":"2026-11-15T12:00:00+02:00"}"#).unwrap();
        assert_eq!(
            offset.occurred_at.unwrap().to_rfc3339(),
            "2026-11-15T10:00:00+00:00"
        );
        let page: EventFeedPage =
            serde_json::from_str(r#"{"events":null,"hasMore":null}"#).unwrap();
        assert!(page.events.is_empty() && !page.has_more && page.next_cursor == 0);
    }

    #[test]
    fn requests_to_the_backend_serialise_in_camel_case_with_exact_amounts() {
        let request_id = Uuid::parse_str("7c9e6679-7425-40de-944b-e07fc1f90ae7").unwrap();
        let refund = OrderRefundRequest {
            request_id,
            amount: "12.50".parse().unwrap(),
            reference: "return-5".into(),
        };
        assert_eq!(
            serde_json::to_string(&refund).unwrap(),
            r#"{"requestId":"7c9e6679-7425-40de-944b-e07fc1f90ae7","amount":12.50,"reference":"return-5"}"#
        );
        let notification = NotificationRequest {
            request_id,
            username: "client".into(),
            template: NotificationTemplate::OrderShipped,
            properties: BTreeMap::from([("orderId".to_owned(), "7".to_owned())]),
        };
        assert_eq!(
            serde_json::to_value(&notification).unwrap(),
            serde_json::json!({"requestId": "7c9e6679-7425-40de-944b-e07fc1f90ae7", "username": "client",
                "template": "ORDER_SHIPPED", "properties": {"orderId": "7"}})
        );
        let level = StockLevel {
            product_id: 1,
            quantity: 2,
            ledger_version: 3,
        };
        assert_eq!(
            serde_json::to_string(&level).unwrap(),
            r#"{"productId":1,"quantity":2,"ledgerVersion":3}"#
        );
    }

    #[test]
    fn order_usernames_default_to_empty_and_ids_are_joined_with_commas() {
        let order: Order = serde_json::from_str(r#"{"id":1}"#).unwrap();
        assert_eq!(order.username(), "");
        assert_eq!(join(&[1, 22, 333]), "1,22,333");
        assert_eq!(join(&[]), "");
        let keys: JwkSet = serde_json::from_str(r#"{"keys":null}"#).unwrap();
        assert!(keys.keys.is_empty());
    }
}
