//! Response shapes shared by several endpoints: the backend's page format and the order views
//! the frontend already uses (`PageDto`, `OrderDto`, `OrderViews`).

use chrono::NaiveDateTime;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::backend::{Address, Order, OrderItem, Page};
use crate::domain::OrderStatus;
use crate::error::{ApiError, ApiResult, TxError};
use crate::json::ldt_opt;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PageDto<T> {
    pub content: Vec<T>,
    pub page_number: i64,
    pub page_size: i64,
    pub total_elements: i64,
    pub total_pages: i64,
}

impl<T> PageDto<T> {
    /// One page of results (the page shape clients expect): `totalPages` is `ceil(total / size)`.
    #[must_use]
    pub fn new(content: Vec<T>, page: i64, size: i64, total: i64) -> Self {
        let total_pages = if size > 0 {
            (total + size - 1) / size
        } else {
            1
        };
        PageDto {
            content,
            page_number: page,
            page_size: size,
            total_elements: total,
            total_pages,
        }
    }

    pub fn map<U>(self, f: impl FnMut(T) -> U) -> PageDto<U> {
        PageDto {
            content: self.content.into_iter().map(f).collect(),
            page_number: self.page_number,
            page_size: self.page_size,
            total_elements: self.total_elements,
            total_pages: self.total_pages,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderItemDto {
    pub id: Option<i64>,
    pub product_id: i64,
    pub quantity: i32,
    pub product_name: Option<String>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub unit_price: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub total_price: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderDto {
    pub id: i64,
    pub username: Option<String>,
    pub items: Vec<OrderItemDto>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub total_amount: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub subtotal_amount: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision")]
    pub discount_amount: Decimal,
    pub coupon_code: Option<String>,
    pub status: Option<OrderStatus>,
    pub shipping_address: Option<Address>,
    #[serde(with = "ldt_opt")]
    pub created_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub updated_at: Option<NaiveDateTime>,
}

fn item(item: &OrderItem) -> OrderItemDto {
    OrderItemDto {
        id: item.id,
        product_id: item.product_id,
        quantity: item.quantity,
        product_name: item.product_name.clone(),
        unit_price: item.unit_price,
        total_price: item
            .unit_price
            .map(|price| price * Decimal::from(item.quantity)),
    }
}

#[must_use]
pub fn order(order: &Order) -> OrderDto {
    OrderDto {
        id: order.id,
        username: order.username.clone(),
        items: order.items.iter().map(item).collect(),
        total_amount: order.total_amount,
        subtotal_amount: order.subtotal_amount.or(order.total_amount),
        discount_amount: order.discount_amount.unwrap_or(Decimal::ZERO),
        coupon_code: order.coupon_code.clone(),
        status: order.status,
        shipping_address: order.shipping_address.clone(),
        created_at: order.created_at,
        updated_at: order.updated_at,
    }
}

#[must_use]
pub fn order_page(source: &Page<Order>) -> PageDto<OrderDto> {
    PageDto {
        content: source.content.iter().map(order).collect(),
        page_number: i64::from(source.page_number),
        page_size: i64::from(source.page_size),
        total_elements: source.total_elements,
        total_pages: i64::from(source.total_pages),
    }
}

/// Commits or rolls back `tx` for the outcome of the work done in it.
///
/// # Errors
/// The work's error, or a failed commit.
pub async fn finish<T>(
    tx: sqlx::Transaction<'_, sqlx::Postgres>,
    result: Result<T, TxError>,
) -> ApiResult<T> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(TxError::Commit(error)) => {
            tx.commit().await?;
            Err(error)
        }
        Err(TxError::Rollback(error)) => {
            let _ = tx.rollback().await;
            Err(error)
        }
        Err(TxError::Call(call)) => {
            let _ = tx.rollback().await;
            Err(ApiError::Internal(format!(
                "Backend call {call:?} requested outside fulfilment::deferred::run"
            )))
        }
    }
}

/// `ApiError` into a rollback.
impl From<ApiError> for TxError {
    fn from(error: ApiError) -> Self {
        TxError::Rollback(error)
    }
}

impl From<sqlx::Error> for TxError {
    fn from(error: sqlx::Error) -> Self {
        TxError::Rollback(error.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use serde_json::json;

    #[test]
    fn total_pages_is_the_ceiling_of_total_over_size() {
        let pages = |total, size| PageDto::<()>::new(vec![], 0, size, total).total_pages;
        assert_eq!(pages(0, 20), 0);
        assert_eq!(pages(1, 20), 1);
        assert_eq!(pages(20, 20), 1);
        assert_eq!(pages(21, 20), 2);
        assert_eq!(pages(100, 1), 100);
        assert_eq!(pages(5, 0), 1, "a zero size never divides by zero");
    }

    #[test]
    fn pages_serialise_in_camel_case_and_map_keeps_the_counts() {
        let page = PageDto::new(vec![1, 2], 3, 2, 9).map(|n| n * 10);
        assert_eq!(
            serde_json::to_value(&page).unwrap(),
            json!({"content": [10, 20], "pageNumber": 3, "pageSize": 2, "totalElements": 9, "totalPages": 5})
        );
    }

    /// A backend order; `extra` is JSON text so decimals keep their scale.
    fn backend_order(extra: &str) -> Order {
        let mut order: serde_json::Value = serde_json::from_str(
            r#"{"id": 7, "username": "client", "status": "DELIVERED",
                "items": [
                    {"id": 70, "productId": 1, "productName": "Toaster", "quantity": 3, "unitPrice": 25.50},
                    {"id": 71, "productId": 2, "quantity": 1, "unitPrice": null}
                ],
                "createdAt": "2026-11-10T12:00:00.120", "updatedAt": null}"#,
        )
        .unwrap();
        let extra: serde_json::Value = serde_json::from_str(extra).unwrap();
        for (key, value) in extra.as_object().unwrap() {
            order[key] = value.clone();
        }
        serde_json::from_value(order).unwrap()
    }

    #[test]
    fn order_views_derive_line_totals_and_default_the_amounts() {
        let view = order(&backend_order(r#"{"totalAmount": 77.50}"#));
        let body = serde_json::to_value(&view).unwrap();
        assert_eq!(body["items"][0]["totalPrice"].to_string(), "76.50");
        assert_eq!(body["items"][0]["unitPrice"].to_string(), "25.50");
        assert!(body["items"][1]["totalPrice"].is_null());
        assert_eq!(body["totalAmount"].to_string(), "77.50");
        assert_eq!(
            body["subtotalAmount"].to_string(),
            "77.50",
            "the subtotal falls back to the total"
        );
        assert_eq!(body["discountAmount"].to_string(), "0");
        assert_eq!(body["createdAt"], "2026-11-10T12:00:00.12");
        assert!(body["updatedAt"].is_null());
        assert!(body["couponCode"].is_null());
        assert_eq!(body["status"], "DELIVERED");
    }

    #[test]
    fn order_views_keep_explicit_discounts_and_subtotals() {
        let view = order(&backend_order(
            r#"{"totalAmount": 90.00, "subtotalAmount": 100.00, "discountAmount": 10.00, "couponCode": "TEN"}"#,
        ));
        assert_eq!(view.subtotal_amount.unwrap().to_string(), "100.00");
        assert_eq!(view.discount_amount.to_string(), "10.00");
        assert_eq!(view.coupon_code.as_deref(), Some("TEN"));
    }

    #[test]
    fn backend_pages_become_page_views() {
        let source: Page<Order> = serde_json::from_value(json!({
            "content": [{"id": 1}, {"id": 2}], "pageNumber": 1, "pageSize": 2, "totalElements": 5, "totalPages": 3
        }))
        .unwrap();
        let page = order_page(&source);
        assert_eq!(
            page.content.iter().map(|o| o.id).collect::<Vec<_>>(),
            [1, 2]
        );
        assert_eq!(
            (
                page.page_number,
                page.page_size,
                page.total_elements,
                page.total_pages
            ),
            (1, 2, 5, 3)
        );
        assert!(page.content[0].items.is_empty());
    }

    #[test]
    fn api_and_database_errors_roll_the_transaction_back() {
        let rollback = TxError::from(ApiError::conflict("x"));
        assert!(
            matches!(rollback, TxError::Rollback(error) if error.is_status(StatusCode::CONFLICT))
        );
        let database = TxError::from(sqlx::Error::PoolTimedOut);
        assert!(matches!(
            database,
            TxError::Rollback(ApiError::DatabaseUnavailable(_))
        ));
    }
}
