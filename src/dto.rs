//! Response shapes shared by several endpoints: the backend's page format and the order views
//! the frontend already uses (`PageDto`, `OrderDto`, `OrderViews`).

use chrono::NaiveDateTime;
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::PgConnection;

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
    /// A Spring `Page`: `totalPages` is `ceil(total / size)`.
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

/// Counts rows for a page query.
pub async fn count(conn: &mut PgConnection, sql: &str) -> ApiResult<i64> {
    Ok(sqlx::query_scalar(sql).fetch_one(conn).await?)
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
