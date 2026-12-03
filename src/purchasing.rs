//! Suppliers, purchase orders, goods receipts and reorder suggestions (`PurchasingService`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::str::FromStr;

use chrono::NaiveDateTime;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::AppState;
use crate::backend::Product;
use crate::bugs::Bug;
use crate::domain::{InventoryMovementType, PurchaseOrderStatus};
use crate::dto::{PageDto, finish};
use crate::error::{ApiError, ApiResult, TxResult};
use crate::extract::rules::{self, Errors};
use crate::json::{ldt, ldt_opt, name_uuid_from_bytes};
use crate::stock::ledger;

const REORDER_MULTIPLIER: i32 = 4;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SupplierRequest {
    pub name: Option<String>,
    pub email: Option<String>,
    pub lead_time_days: Option<i32>,
}

/// A local part and a domain, no whitespace (an empty string passes here; the not-blank rule
/// reports it).
fn valid_email(email: &str) -> bool {
    if email.is_empty() {
        return true;
    }
    let Some((local, domain)) = email.rsplit_once('@') else {
        return false;
    };
    let atom = |c: char| c.is_alphanumeric() || "!#$%&'*+/=?^_`{|}~-".contains(c);
    let local_ok = !local.is_empty()
        && local.len() <= 64
        && local
            .split('.')
            .all(|part| !part.is_empty() && part.chars().all(atom));
    let domain_ok = !domain.is_empty()
        && domain.split('.').all(|label| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.chars().all(|c| c.is_alphanumeric() || c == '-')
        });
    local_ok && domain_ok
}

impl SupplierRequest {
    /// # Errors
    /// The bean-validation errors of `SupplierRequestDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        let name = self.name.as_deref();
        // Both rules fail for "": the size rule is reported.
        rules::not_blank(&mut errors, "name", name, "Supplier name is required");
        if name.is_some_and(|n| !(2..=120).contains(&n.encode_utf16().count())) {
            errors.push((
                "name".into(),
                "Supplier name must be between 2 and 120 characters".into(),
            ));
        }
        if self.email.as_deref().is_some_and(|e| !valid_email(e)) {
            errors.push(("email".into(), "Invalid email format".into()));
        }
        rules::not_blank(
            &mut errors,
            "email",
            self.email.as_deref(),
            "Supplier email is required",
        );
        match self.lead_time_days {
            None => errors.push(("leadTimeDays".into(), "Lead time is required".into())),
            Some(days) if !(0..=365).contains(&days) => {
                errors.push((
                    "leadTimeDays".into(),
                    "Lead time must be between 0 and 365 days".into(),
                ));
            }
            Some(_) => {}
        }
        rules::finish(errors)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineRequest {
    pub product_id: Option<i64>,
    pub quantity: Option<i32>,
    #[serde(with = "rust_decimal::serde::arbitrary_precision_option", default)]
    pub unit_cost: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurchaseOrderRequest {
    pub supplier_id: Option<i64>,
    pub note: Option<String>,
    pub lines: Option<Vec<Option<LineRequest>>>,
}

fn digits_within(value: Decimal, integer: u32, fraction: u32) -> bool {
    let normalized = value.normalize();
    let scale = normalized.scale();
    let mantissa = normalized.mantissa().unsigned_abs().to_string();
    let digits = u32::try_from(mantissa.len()).unwrap_or(u32::MAX);
    let integer_digits = digits.saturating_sub(scale);
    scale <= fraction && integer_digits <= integer
}

impl PurchaseOrderRequest {
    /// # Errors
    /// The bean-validation errors of `PurchaseOrderRequestDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        rules::not_null(
            &mut errors,
            "supplierId",
            self.supplier_id.as_ref(),
            "Supplier ID is required",
        );
        rules::max_len(
            &mut errors,
            "note",
            self.note.as_deref(),
            500,
            "Note cannot exceed 500 characters",
        );
        if let Some(lines) = &self.lines {
            if lines.len() > 200 {
                errors.push((
                    "lines".into(),
                    "A purchase order can have at most 200 lines".into(),
                ));
            }
            for (index, line) in lines.iter().enumerate() {
                let Some(line) = line else { continue };
                let field = |name: &str| format!("lines[{index}].{name}");
                rules::not_null(
                    &mut errors,
                    &field("productId"),
                    line.product_id.as_ref(),
                    "Product ID is required",
                );
                match line.quantity {
                    None => errors.push((field("quantity"), "Quantity is required".into())),
                    Some(q) if !(1..=100_000).contains(&q) => {
                        errors.push((
                            field("quantity"),
                            "Quantity must be between 1 and 100000".into(),
                        ));
                    }
                    Some(_) => {}
                }
                match line.unit_cost {
                    None => errors.push((field("unitCost"), "Unit cost is required".into())),
                    Some(cost) => {
                        // When both fail, the minimum is reported.
                        if !digits_within(cost, 8, 2) {
                            errors.push((
                                field("unitCost"),
                                "Unit cost must have at most 8 digits and 2 decimals".into(),
                            ));
                        }
                        if cost < Decimal::from_str("0.01").unwrap_or_default() {
                            errors.push((
                                field("unitCost"),
                                "Unit cost must be greater than 0".into(),
                            ));
                        }
                    }
                }
            }
        }
        rules::finish(errors)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptLine {
    pub product_id: Option<i64>,
    pub quantity: Option<i32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptRequest {
    pub request_id: Option<Uuid>,
    pub lines: Option<Vec<Option<ReceiptLine>>>,
}

impl ReceiptRequest {
    /// # Errors
    /// The bean-validation errors of `ReceiptRequestDto`.
    pub fn validate(&self) -> ApiResult<()> {
        let mut errors = Errors::new();
        rules::not_null(
            &mut errors,
            "requestId",
            self.request_id.as_ref(),
            "requestId is required",
        );
        match &self.lines {
            None => errors.push((
                "lines".into(),
                "At least one receipt line is required".into(),
            )),
            Some(lines) if lines.is_empty() => {
                errors.push((
                    "lines".into(),
                    "At least one receipt line is required".into(),
                ));
            }
            Some(lines) => {
                for (index, line) in lines.iter().enumerate() {
                    let Some(line) = line else { continue };
                    rules::not_null(
                        &mut errors,
                        &format!("lines[{index}].productId"),
                        line.product_id.as_ref(),
                        "Product ID is required",
                    );
                    match line.quantity {
                        None => errors.push((
                            format!("lines[{index}].quantity"),
                            "Quantity is required".into(),
                        )),
                        Some(q) if q < 1 => errors.push((
                            format!("lines[{index}].quantity"),
                            "Quantity must be at least 1".into(),
                        )),
                        Some(_) => {}
                    }
                }
            }
        }
        rules::finish(errors)
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SupplierDto {
    pub id: i64,
    pub name: String,
    pub email: String,
    pub lead_time_days: i32,
    #[serde(with = "ldt")]
    pub created_at: NaiveDateTime,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PurchaseOrderLineDto {
    pub product_id: i64,
    pub product_name: String,
    pub ordered_quantity: i32,
    pub received_quantity: i32,
    pub outstanding_quantity: i32,
    #[serde(with = "rust_decimal::serde::arbitrary_precision")]
    pub unit_cost: Decimal,
    #[serde(with = "rust_decimal::serde::arbitrary_precision")]
    pub line_total: Decimal,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PurchaseOrderDto {
    pub id: i64,
    pub supplier_id: i64,
    pub supplier_name: String,
    pub status: PurchaseOrderStatus,
    pub note: Option<String>,
    pub created_by: String,
    #[serde(with = "rust_decimal::serde::arbitrary_precision")]
    pub total_cost: Decimal,
    pub lines: Vec<PurchaseOrderLineDto>,
    #[serde(with = "ldt")]
    pub created_at: NaiveDateTime,
    #[serde(with = "ldt")]
    pub updated_at: NaiveDateTime,
    #[serde(with = "ldt_opt")]
    pub submitted_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub expected_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub received_at: Option<NaiveDateTime>,
    #[serde(with = "ldt_opt")]
    pub cancelled_at: Option<NaiveDateTime>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReorderSuggestionDto {
    pub product_id: i64,
    pub product_name: Option<String>,
    pub category: Option<String>,
    // 64-bit so that the sums below cannot overflow; the JSON numbers are the same.
    pub stock_quantity: i64,
    pub incoming_quantity: i64,
    pub suggested_quantity: i64,
}

/// The largest threshold whose suggested quantity (`4 × threshold`) fits an `int`.
pub const MAX_REORDER_THRESHOLD: i32 = i32::MAX / REORDER_MULTIPLIER;

/// The suggestion for one product, when its projected stock is at or below `threshold`.
#[must_use]
pub fn suggestion(product: Product, incoming: i64, threshold: i32) -> Option<ReorderSuggestionDto> {
    let stock = i64::from(product.stock_quantity);
    let projected = stock + incoming;
    let threshold = i64::from(threshold);
    (projected <= threshold).then(|| ReorderSuggestionDto {
        product_id: product.id,
        product_name: product.name,
        category: product.category,
        stock_quantity: stock,
        incoming_quantity: incoming,
        suggested_quantity: i64::from(REORDER_MULTIPLIER) * threshold - projected,
    })
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct SupplierRow {
    id: i64,
    name: String,
    email: String,
    lead_time_days: i32,
    created_at: NaiveDateTime,
}

/// The column list as a literal, so queries can be built with `concat!` as `&'static str`.
macro_rules! po_columns {
    () => {
        "p.id, p.supplier_id, s.name AS supplier_name, s.lead_time_days, p.status, p.note, \
    p.created_by, p.version, p.created_at, p.updated_at, p.submitted_at, p.expected_at, p.received_at, p.cancelled_at"
    };
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct PoRow {
    id: i64,
    supplier_id: i64,
    supplier_name: String,
    lead_time_days: i32,
    status: PurchaseOrderStatus,
    note: Option<String>,
    created_by: String,
    version: i64,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    submitted_at: Option<NaiveDateTime>,
    expected_at: Option<NaiveDateTime>,
    received_at: Option<NaiveDateTime>,
    cancelled_at: Option<NaiveDateTime>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct PoLine {
    id: i64,
    purchase_order_id: i64,
    product_id: i64,
    product_name: String,
    ordered_quantity: i32,
    received_quantity: i32,
    unit_cost: Decimal,
}

struct PurchaseOrder {
    row: PoRow,
    lines: Vec<PoLine>,
}

fn supplier_dto(row: SupplierRow) -> SupplierDto {
    SupplierDto {
        id: row.id,
        name: row.name,
        email: row.email,
        lead_time_days: row.lead_time_days,
        created_at: row.created_at,
    }
}

fn dto(po: &PurchaseOrder) -> PurchaseOrderDto {
    let lines: Vec<PurchaseOrderLineDto> = po
        .lines
        .iter()
        .map(|line| PurchaseOrderLineDto {
            product_id: line.product_id,
            product_name: line.product_name.clone(),
            ordered_quantity: line.ordered_quantity,
            received_quantity: line.received_quantity,
            outstanding_quantity: line.ordered_quantity - line.received_quantity,
            unit_cost: line.unit_cost,
            line_total: line.unit_cost * Decimal::from(line.ordered_quantity),
        })
        .collect();
    let row = &po.row;
    PurchaseOrderDto {
        id: row.id,
        supplier_id: row.supplier_id,
        supplier_name: row.supplier_name.clone(),
        status: row.status,
        note: row.note.clone(),
        created_by: row.created_by.clone(),
        total_cost: lines
            .iter()
            .fold(Decimal::ZERO, |sum, line| sum + line.line_total),
        lines,
        created_at: row.created_at,
        updated_at: row.updated_at,
        submitted_at: row.submitted_at,
        expected_at: row.expected_at,
        received_at: row.received_at,
        cancelled_at: row.cancelled_at,
    }
}

fn not_found() -> ApiError {
    ApiError::not_found("Purchase order not found")
}

/// # Errors
/// Database failures.
pub async fn suppliers(state: &AppState) -> ApiResult<Vec<SupplierDto>> {
    let rows: Vec<SupplierRow> = sqlx::query_as(
        "SELECT id, name, email, lead_time_days, created_at FROM suppliers ORDER BY name",
    )
    .fetch_all(&state.pool)
    .await?;
    Ok(rows.into_iter().map(supplier_dto).collect())
}

async fn name_taken(conn: &mut PgConnection, name: &str) -> ApiResult<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM suppliers WHERE upper(name) = upper($1))")
            .bind(name)
            .fetch_one(conn)
            .await?,
    )
}

async fn insert_supplier(
    conn: &mut PgConnection,
    name: &str,
    email: &str,
    lead_time_days: i32,
    now: NaiveDateTime,
) -> ApiResult<SupplierRow> {
    Ok(sqlx::query_as(
        "INSERT INTO suppliers (name, email, lead_time_days, created_at) VALUES ($1, $2, $3, $4) \
         RETURNING id, name, email, lead_time_days, created_at",
    )
    .bind(name)
    .bind(email)
    .bind(lead_time_days)
    .bind(now)
    .fetch_one(conn)
    .await?)
}

/// # Errors
/// 409 "Supplier name already exists".
pub async fn create_supplier(
    state: &AppState,
    request: &SupplierRequest,
) -> ApiResult<SupplierDto> {
    let name = request.name.as_deref().unwrap_or("").trim().to_owned();
    let email = request.email.as_deref().unwrap_or("").trim().to_owned();
    let mut tx = state.pool.begin().await?;
    let result: TxResult<SupplierDto> = async {
        if name_taken(&mut tx, &name).await? {
            return Err(ApiError::conflict("Supplier name already exists").into());
        }
        let row = insert_supplier(
            &mut tx,
            &name,
            &email,
            request.lead_time_days.unwrap_or(0),
            state.clock.now(),
        )
        .await?;
        Ok(supplier_dto(row))
    }
    .await;
    finish(tx, result).await
}

/// Seeds the demo suppliers and the demo location split (idempotent).
///
/// # Errors
/// Database failures.
pub async fn seed_demo_data(state: &AppState) -> ApiResult<()> {
    let mut tx = state.pool.begin().await?;
    for (name, email, days) in [
        ("Nordic Electronics", "orders@nordic-electronics.test", 7),
        ("Baltic Gadgets", "purchasing@baltic-gadgets.test", 14),
    ] {
        if !name_taken(&mut tx, name).await? {
            insert_supplier(&mut tx, name, email, days, state.clock.now()).await?;
            tracing::info!("Seeded demo supplier {name}");
        }
    }
    for category in ["Books", "Home & Kitchen", "Wearables"] {
        for (location, role) in [("GDN", "PRIMARY"), ("KRK", "BACKUP")] {
            let inserted = sqlx::query(
                "INSERT INTO location_products (location_code, category, role) SELECT $1, $2, $3 \
                 WHERE NOT EXISTS (SELECT 1 FROM location_products WHERE location_code = $1 AND category = $2)",
            )
            .bind(location)
            .bind(category)
            .bind(role)
            .execute(&mut *tx)
            .await?;
            if inserted.rows_affected() > 0 {
                tracing::info!("Seeded demo stocking: {location} {role} {category}");
            }
        }
    }
    tx.commit().await?;
    Ok(())
}

async fn lines_of(conn: &mut PgConnection, ids: &[i64]) -> ApiResult<HashMap<i64, Vec<PoLine>>> {
    let mut lines: HashMap<i64, Vec<PoLine>> = HashMap::new();
    for line in sqlx::query_as::<_, PoLine>(
        "SELECT id, purchase_order_id, product_id, product_name, ordered_quantity, received_quantity, unit_cost \
         FROM purchase_order_lines WHERE purchase_order_id = ANY($1) ORDER BY id",
    )
    .bind(ids)
    .fetch_all(conn)
    .await?
    {
        lines.entry(line.purchase_order_id).or_default().push(line);
    }
    Ok(lines)
}

async fn load(conn: &mut PgConnection, id: i64, lock: bool) -> ApiResult<Option<PurchaseOrder>> {
    if lock {
        let locked: Option<i64> =
            sqlx::query_scalar("SELECT id FROM purchase_orders WHERE id = $1 FOR UPDATE")
                .bind(id)
                .fetch_optional(&mut *conn)
                .await?;
        if locked.is_none() {
            return Ok(None);
        }
    }
    let row: Option<PoRow> = sqlx::query_as(concat!(
        "SELECT ",
        po_columns!(),
        " FROM purchase_orders p JOIN suppliers s ON s.id = p.supplier_id WHERE p.id = $1"
    ))
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let lines = lines_of(conn, &[id]).await?.remove(&id).unwrap_or_default();
    Ok(Some(PurchaseOrder { row, lines }))
}

/// Purchase orders newest first (id desc), optionally by status.
///
/// # Errors
/// Database failures.
pub async fn list(
    state: &AppState,
    status: Option<PurchaseOrderStatus>,
    page: i64,
    size: i64,
) -> ApiResult<PageDto<PurchaseOrderDto>> {
    let mut conn = state.pool.acquire().await?;
    let rows = sqlx::query_as::<_, PoRow>(concat!(
        "SELECT ",
        po_columns!(),
        " FROM purchase_orders p JOIN suppliers s ON s.id = p.supplier_id \
         WHERE ($3::text IS NULL OR p.status = $3) ORDER BY p.id DESC LIMIT $1 OFFSET $2"
    ))
    .bind(size)
    .bind(page * size)
    .bind(status)
    .fetch_all(&mut *conn)
    .await?;
    let total = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM purchase_orders p WHERE ($1::text IS NULL OR p.status = $1)",
    )
    .bind(status)
    .fetch_one(&mut *conn)
    .await?;
    let ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
    let mut lines = lines_of(&mut conn, &ids).await?;
    let content = rows
        .into_iter()
        .map(|row| {
            let po = PurchaseOrder {
                lines: lines.remove(&row.id).unwrap_or_default(),
                row,
            };
            dto(&po)
        })
        .collect();
    Ok(PageDto::new(content, page, size, total))
}

/// # Errors
/// 404 "Purchase order not found".
pub async fn get(state: &AppState, id: i64) -> ApiResult<PurchaseOrderDto> {
    let mut conn = state.pool.acquire().await?;
    load(&mut conn, id, false)
        .await?
        .as_ref()
        .map(dto)
        .ok_or_else(not_found)
}

/// Supplier and product snapshots for a draft, resolved before anything local changes (the
/// products are read from the backend with no connection held).
struct Draft {
    supplier: SupplierRow,
    note: Option<String>,
    lines: Vec<(i64, i32, Decimal)>,
    products: HashMap<i64, Product>,
}

async fn resolve_draft(state: &AppState, request: &PurchaseOrderRequest) -> ApiResult<Draft> {
    let supplier: SupplierRow = sqlx::query_as(
        "SELECT id, name, email, lead_time_days, created_at FROM suppliers WHERE id = $1",
    )
    .bind(request.supplier_id.unwrap_or_default())
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| ApiError::not_found("Supplier not found"))?;
    let mut lines = Vec::new();
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for line in request.lines.iter().flatten().flatten() {
        let product_id = line.product_id.unwrap_or_default();
        if !seen.insert(product_id) {
            return Err(ApiError::bad_request(format!(
                "Product {product_id} is listed more than once"
            )));
        }
        ids.push(product_id);
        lines.push((
            product_id,
            line.quantity.unwrap_or_default(),
            line.unit_cost.unwrap_or_default(),
        ));
    }
    let mut products = HashMap::new();
    for product in state.backend.get_products(&ids).await? {
        products.entry(product.id).or_insert(product);
    }
    if !ids.iter().all(|id| products.contains_key(id)) {
        return Err(ApiError::not_found("Product not found"));
    }
    let note = request
        .note
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(str::to_owned);
    Ok(Draft {
        supplier,
        note,
        lines,
        products,
    })
}

async fn insert_lines(
    conn: &mut PgConnection,
    purchase_order_id: i64,
    draft: &Draft,
) -> ApiResult<Vec<PoLine>> {
    let mut stored = Vec::new();
    for (product_id, quantity, unit_cost) in &draft.lines {
        let name = draft.products[product_id].name.clone().unwrap_or_default();
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO purchase_order_lines (purchase_order_id, product_id, product_name, ordered_quantity, received_quantity, unit_cost) \
             VALUES ($1, $2, $3, $4, 0, $5) RETURNING id",
        )
        .bind(purchase_order_id)
        .bind(product_id)
        .bind(&name)
        .bind(quantity)
        .bind(unit_cost)
        .fetch_one(&mut *conn)
        .await?;
        // The response echoes the request's decimal scale for the line just written.
        stored.push(PoLine {
            id,
            purchase_order_id,
            product_id: *product_id,
            product_name: name,
            ordered_quantity: *quantity,
            received_quantity: 0,
            unit_cost: *unit_cost,
        });
    }
    Ok(stored)
}

/// Creates a DRAFT purchase order.
///
/// # Errors
/// 400/404/503.
pub async fn create(
    state: &AppState,
    request: &PurchaseOrderRequest,
    actor: &str,
) -> ApiResult<PurchaseOrderDto> {
    let draft = resolve_draft(state, request).await?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<PurchaseOrderDto> = async {
        let now = state.clock.now();
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO purchase_orders (supplier_id, status, note, created_by, version, created_at, updated_at) \
             VALUES ($1, 'DRAFT', $2, $3, 0, $4, $4) RETURNING id",
        )
        .bind(draft.supplier.id)
        .bind(&draft.note)
        .bind(actor)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        let lines = insert_lines(&mut tx, id, &draft).await?;
        let po = PurchaseOrder {
            row: PoRow {
                id,
                supplier_id: draft.supplier.id,
                supplier_name: draft.supplier.name.clone(),
                lead_time_days: draft.supplier.lead_time_days,
                status: PurchaseOrderStatus::Draft,
                note: draft.note.clone(),
                created_by: actor.to_owned(),
                version: 0,
                created_at: now,
                updated_at: now,
                submitted_at: None,
                expected_at: None,
                received_at: None,
                cancelled_at: None,
            },
            lines,
        };
        Ok(dto(&po))
    }
    .await;
    finish(tx, result).await
}

async fn save(
    conn: &mut PgConnection,
    po: &mut PurchaseOrder,
    now: NaiveDateTime,
) -> ApiResult<()> {
    let row = &mut po.row;
    sqlx::query(
        "UPDATE purchase_orders SET supplier_id = $2, status = $3, note = $4, version = version + 1, updated_at = $5, \
         submitted_at = $6, expected_at = $7, received_at = $8, cancelled_at = $9 WHERE id = $1",
    )
    .bind(row.id)
    .bind(row.supplier_id)
    .bind(row.status)
    .bind(&row.note)
    .bind(now)
    .bind(row.submitted_at)
    .bind(row.expected_at)
    .bind(row.received_at)
    .bind(row.cancelled_at)
    .execute(conn)
    .await?;
    row.version += 1;
    row.updated_at = now;
    Ok(())
}

/// Replaces the supplier, note and lines of a DRAFT purchase order.
///
/// # Errors
/// 400/404/409/503.
pub async fn update(
    state: &AppState,
    id: i64,
    request: &PurchaseOrderRequest,
) -> ApiResult<PurchaseOrderDto> {
    let editable = |po: &PurchaseOrder| {
        if po.row.status == PurchaseOrderStatus::Draft {
            Ok(())
        } else {
            Err(ApiError::conflict(
                "Only draft purchase orders can be edited",
            ))
        }
    };
    {
        let mut conn = state.pool.acquire().await?;
        editable(&load(&mut conn, id, false).await?.ok_or_else(not_found)?)?;
    }
    let draft = resolve_draft(state, request).await?;
    let mut tx = state.pool.begin().await?;
    let result: TxResult<PurchaseOrderDto> = async {
        let mut po = load(&mut tx, id, true).await?.ok_or_else(not_found)?;
        editable(&po)?;
        sqlx::query("DELETE FROM purchase_order_lines WHERE purchase_order_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        po.row.supplier_id = draft.supplier.id;
        po.row.supplier_name.clone_from(&draft.supplier.name);
        po.row.lead_time_days = draft.supplier.lead_time_days;
        po.row.note.clone_from(&draft.note);
        po.lines = insert_lines(&mut tx, id, &draft).await?;
        save(&mut tx, &mut po, state.clock.now()).await?;
        Ok(dto(&po))
    }
    .await;
    finish(tx, result).await
}

async fn change(
    state: &AppState,
    id: i64,
    apply: impl FnOnce(&mut PurchaseOrder) -> ApiResult<()>,
) -> ApiResult<PurchaseOrderDto> {
    let mut tx = state.pool.begin().await?;
    let result: TxResult<PurchaseOrderDto> = async {
        let mut po = load(&mut tx, id, true).await?.ok_or_else(not_found)?;
        apply(&mut po)?;
        save(&mut tx, &mut po, state.clock.now()).await?;
        Ok(dto(&po))
    }
    .await;
    finish(tx, result).await
}

/// DRAFT to SUBMITTED; `expectedAt` is the submission plus the supplier's lead time.
///
/// # Errors
/// 400/404/409.
pub async fn submit(state: &AppState, id: i64) -> ApiResult<PurchaseOrderDto> {
    let now = state.clock.now();
    change(state, id, |po| {
        if po.row.status != PurchaseOrderStatus::Draft {
            return Err(ApiError::conflict(
                "Only draft purchase orders can be submitted",
            ));
        }
        if po.lines.is_empty() {
            return Err(ApiError::bad_request(
                "A purchase order needs at least one line",
            ));
        }
        po.row.status = PurchaseOrderStatus::Submitted;
        po.row.submitted_at = Some(now);
        // Bug mode B34.
        if crate::bugs::on(Bug::B34) {
            po.row.expected_at =
                Some(now + chrono::TimeDelta::hours(i64::from(po.row.lead_time_days)));
            return Ok(());
        }
        po.row.expected_at = Some(now + chrono::TimeDelta::days(i64::from(po.row.lead_time_days)));
        Ok(())
    })
    .await
}

/// Cancels a DRAFT or SUBMITTED purchase order.
///
/// # Errors
/// 404/409.
pub async fn cancel(state: &AppState, id: i64) -> ApiResult<PurchaseOrderDto> {
    let now = state.clock.now();
    change(state, id, |po| {
        if !matches!(
            po.row.status,
            PurchaseOrderStatus::Draft | PurchaseOrderStatus::Submitted
        ) {
            return Err(ApiError::conflict(
                "Only draft or submitted purchase orders can be cancelled",
            ));
        }
        po.row.status = PurchaseOrderStatus::Cancelled;
        po.row.cancelled_at = Some(now);
        Ok(())
    })
    .await
}

/// SHA-256 hex of `productId:quantity,...` in product id order.
#[must_use]
pub fn fingerprint(quantities: &BTreeMap<i64, i32>) -> String {
    let canonical = quantities
        .iter()
        .map(|(product, quantity)| format!("{product}:{quantity}"))
        .collect::<Vec<_>>()
        .join(",");
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// The request id of a receipt's ledger movements, distinct per purchase order.
#[must_use]
pub fn ledger_request_id(purchase_order_id: i64, request_id: Uuid) -> Uuid {
    name_uuid_from_bytes(format!("purchase-order-{purchase_order_id}-{request_id}").as_bytes())
}

/// Books received goods: one `PURCHASE_RECEIVED` movement per product and the receipt, in one
/// transaction under the purchase order's row lock. A repeated `requestId` with the same lines
/// returns the current purchase order.
///
/// # Errors
/// 400/404/409/503.
#[expect(
    clippy::too_many_lines,
    reason = "validate, book and persist one receipt in one transaction"
)]
pub async fn receive(
    state: &AppState,
    id: i64,
    request: &ReceiptRequest,
    actor: &str,
) -> ApiResult<PurchaseOrderDto> {
    let request_id = request.request_id.unwrap_or_default();
    let mut tx = state.pool.begin().await?;
    let result: TxResult<PurchaseOrderDto> = async {
        let mut po = load(&mut tx, id, true).await?.ok_or_else(not_found)?;
        let mut quantities = BTreeMap::new();
        for line in request.lines.iter().flatten().flatten() {
            let product_id = line.product_id.unwrap_or_default();
            if quantities.insert(product_id, line.quantity.unwrap_or_default()).is_some() {
                return Err(ApiError::bad_request(format!("Product {product_id} is listed more than once")).into());
            }
        }
        let fingerprint = fingerprint(&quantities);
        let previous: Option<String> = sqlx::query_scalar(
            "SELECT lines_fingerprint FROM purchase_receipts WHERE purchase_order_id = $1 AND request_id = $2",
        )
        .bind(id)
        .bind(request_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(previous) = previous {
            if previous != fingerprint {
                return Err(ApiError::conflict("requestId already used with different lines").into());
            }
            return Ok(dto(&po));
        }
        if !po.row.status.is_open_for_receipt() {
            return Err(ApiError::conflict(format!(
                "Cannot receive goods for a purchase order in status {}",
                po.row.status
            ))
            .into());
        }
        for (product_id, quantity) in &quantities {
            let line = po
                .lines
                .iter()
                .find(|l| l.product_id == *product_id)
                .ok_or_else(|| ApiError::bad_request(format!("Product {product_id} is not on this purchase order")))?;
            let outstanding = line.ordered_quantity - line.received_quantity;
            // Bug mode B33.
            let exceeds = if crate::bugs::on(Bug::B33) {
                *quantity >= outstanding
            } else {
                *quantity > outstanding
            };
            if exceeds {
                return Err(ApiError::conflict(format!(
                    "Receiving {quantity} units of product {product_id} exceeds the outstanding quantity of {outstanding}"
                ))
                .into());
            }
        }
        let now = state.clock.now();
        ledger::receive(
            &mut tx,
            &state.readiness,
            &quantities,
            InventoryMovementType::PurchaseReceived,
            None,
            &format!("Purchase order #{id}"),
            ledger_request_id(id, request_id),
            now,
        )
        .await?;
        for line in &mut po.lines {
            if let Some(quantity) = quantities.get(&line.product_id) {
                line.received_quantity += quantity;
                sqlx::query("UPDATE purchase_order_lines SET received_quantity = $2 WHERE id = $1")
                    .bind(line.id)
                    .bind(line.received_quantity)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        let complete = po.lines.iter().all(|l| l.ordered_quantity == l.received_quantity);
        po.row.status = if complete {
            PurchaseOrderStatus::Received
        } else {
            PurchaseOrderStatus::PartiallyReceived
        };
        if complete {
            po.row.received_at = Some(state.clock.now());
        }
        sqlx::query(
            "INSERT INTO purchase_receipts (purchase_order_id, request_id, lines_fingerprint, received_by, created_at) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(id)
        .bind(request_id)
        .bind(&fingerprint)
        .bind(actor)
        .bind(state.clock.now())
        .execute(&mut *tx)
        .await?;
        save(&mut tx, &mut po, state.clock.now()).await?;
        Ok(dto(&po))
    }
    .await;
    let outcome = finish(tx, result).await;
    state.trigger_levels();
    outcome
}

/// Products whose stock plus units outstanding on open purchase orders is at or below the
/// threshold.
///
/// # Errors
/// 400 `{"error": ...}` for a threshold below 1 or above [`MAX_REORDER_THRESHOLD`]; 503.
pub async fn reorder_suggestions(
    state: &AppState,
    threshold: i32,
) -> ApiResult<Vec<ReorderSuggestionDto>> {
    if threshold < 1 {
        return Err(ApiError::IllegalArgument(
            "lowStockThreshold must be at least 1".into(),
        ));
    }
    if threshold > MAX_REORDER_THRESHOLD {
        return Err(ApiError::IllegalArgument(format!(
            "lowStockThreshold must be at most {MAX_REORDER_THRESHOLD}"
        )));
    }
    let incoming: HashMap<i64, i64> = sqlx::query_as::<_, (i64, i64)>(
        "SELECT l.product_id, sum(l.ordered_quantity - l.received_quantity)::bigint FROM purchase_order_lines l \
         JOIN purchase_orders p ON p.id = l.purchase_order_id WHERE p.status IN ('SUBMITTED', 'PARTIALLY_RECEIVED') \
         GROUP BY l.product_id",
    )
    .fetch_all(&state.pool)
    .await?
    .into_iter()
    .collect();
    let mut suggestions: Vec<ReorderSuggestionDto> = state
        .backend
        .get_all_products()
        .await?
        .into_iter()
        .filter_map(|product| {
            let incoming = incoming.get(&product.id).copied().unwrap_or(0);
            suggestion(product, incoming, threshold)
        })
        .collect();
    suggestions.sort_by_key(|s| (s.stock_quantity + s.incoming_quantity, s.product_id));
    Ok(suggestions)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprints_are_the_sha256_of_the_sorted_lines() {
        let quantities = BTreeMap::from([(3, 20), (1, 5)]);
        assert_eq!(
            fingerprint(&quantities),
            hex::encode(Sha256::digest(b"1:5,3:20"))
        );
        // Stored in purchase_receipts.lines_fingerprint: captured before the sha2 0.11 upgrade.
        assert_eq!(
            fingerprint(&quantities),
            "c142e2b901c16cef53cfd8eb2aac2fcca024381107914d07f383ef82abe04422"
        );
    }

    #[test]
    fn suggestions_do_not_overflow_at_the_limits() {
        let product = |stock: i32| Product {
            id: 1,
            name: None,
            category: None,
            price: None,
            stock_quantity: stock,
        };
        let top = suggestion(product(0), 0, MAX_REORDER_THRESHOLD).unwrap();
        assert_eq!(top.suggested_quantity, 4 * i64::from(MAX_REORDER_THRESHOLD));
        assert!(i32::try_from(top.suggested_quantity).is_ok());
        let crowded = suggestion(
            product(i32::MAX),
            i64::from(i32::MAX),
            MAX_REORDER_THRESHOLD,
        );
        assert!(crowded.is_none(), "projected stock above the threshold");
        let low = suggestion(product(1), 2, 5).unwrap();
        assert_eq!((low.incoming_quantity, low.suggested_quantity), (2, 17));
    }

    #[test]
    fn email_and_digit_rules() {
        assert!(valid_email("orders@nordic.example"));
        assert!(valid_email("a@b"));
        assert!(!valid_email("no-at-sign"));
        assert!(!valid_email("two words@x.test"));
        assert!(digits_within(
            Decimal::from_str("12345678.99").unwrap(),
            8,
            2
        ));
        assert!(!digits_within(
            Decimal::from_str("123456789").unwrap(),
            8,
            2
        ));
        assert!(!digits_within(Decimal::from_str("1.234").unwrap(), 8, 2));
        assert!(digits_within(Decimal::from_str("640.00").unwrap(), 8, 2));
    }

    fn errors<T>(result: ApiResult<T>) -> Vec<(String, String)> {
        match result {
            Ok(_) => Vec::new(),
            Err(ApiError::Validation(errors)) => errors,
            Err(other) => panic!("not a validation error: {other:?}"),
        }
    }

    fn pair(field: &str, message: &str) -> (String, String) {
        (field.to_owned(), message.to_owned())
    }

    fn supplier(name: Option<&str>, email: Option<&str>, days: Option<i32>) -> ApiResult<()> {
        SupplierRequest {
            name: name.map(str::to_owned),
            email: email.map(str::to_owned),
            lead_time_days: days,
        }
        .validate()
    }

    #[test]
    fn suppliers_need_a_name_an_email_and_a_lead_time() {
        assert!(supplier(Some("Nordic"), Some("orders@nordic.example"), Some(0)).is_ok());
        assert!(supplier(Some("Nordic"), Some("orders@nordic.example"), Some(365)).is_ok());
        assert_eq!(
            errors(supplier(None, None, None)),
            [
                pair("name", "Supplier name is required"),
                pair("email", "Supplier email is required"),
                pair("leadTimeDays", "Lead time is required"),
            ]
        );
        assert_eq!(
            errors(supplier(Some(""), Some(""), Some(-1))),
            [
                pair("name", "Supplier name is required"),
                pair("name", "Supplier name must be between 2 and 120 characters"),
                pair("email", "Supplier email is required"),
                pair("leadTimeDays", "Lead time must be between 0 and 365 days"),
            ]
        );
        assert_eq!(
            errors(supplier(Some("N"), Some("x@y"), Some(366))),
            [
                pair("name", "Supplier name must be between 2 and 120 characters"),
                pair("leadTimeDays", "Lead time must be between 0 and 365 days"),
            ]
        );
        assert!(supplier(Some(&"ż".repeat(120)), Some("x@y"), Some(1)).is_ok());
        assert_eq!(
            errors(supplier(Some(&"n".repeat(121)), Some("x@y"), Some(1))).len(),
            1
        );
        assert_eq!(
            errors(supplier(Some("Nordic"), Some("not an email"), Some(1))),
            [pair("email", "Invalid email format")]
        );
    }

    #[test]
    fn email_edge_cases() {
        for valid in [
            "",
            "first.last@example.com",
            "a+tag@sub.example.co.uk",
            "o'brien@example.ie",
            "zażółć@example.pl",
            "a@b-c.d",
        ] {
            assert!(valid_email(valid), "{valid:?}");
        }
        let long_local = format!("{}@example.com", "a".repeat(65));
        for invalid in [
            "@example.com",
            "a@",
            "a@@b",
            ".a@b",
            "a.@b",
            "a..b@c",
            "a@b..c",
            "a@-b.c",
            "a@b-.c",
            "a@b_c.d",
            "a b@c",
            "a@b c",
            long_local.as_str(),
        ] {
            assert!(!valid_email(invalid), "{invalid:?}");
        }
        assert!(valid_email(&format!("{}@example.com", "a".repeat(64))));
    }

    fn purchase_order(body: &str) -> ApiResult<()> {
        serde_json::from_str::<PurchaseOrderRequest>(body)
            .unwrap()
            .validate()
    }

    #[test]
    fn purchase_orders_need_a_supplier_and_valid_lines() {
        assert!(
            purchase_order(
                r#"{"supplierId":1,"note":"rush","lines":[{"productId":1,"quantity":100000,"unitCost":99999999.99}]}"#
            )
            .is_ok()
        );
        assert!(
            purchase_order(r#"{"supplierId":1}"#).is_ok(),
            "lines are optional"
        );
        assert!(purchase_order(r#"{"supplierId":1,"lines":[null]}"#).is_ok());
        assert_eq!(
            errors(purchase_order("{}")),
            [pair("supplierId", "Supplier ID is required")]
        );
        assert_eq!(
            errors(purchase_order(
                r#"{"supplierId":1,"lines":[{},{"productId":1,"quantity":0,"unitCost":0},{"productId":2,"quantity":100001,"unitCost":0.001}]}"#
            )),
            [
                pair("lines[0].productId", "Product ID is required"),
                pair("lines[0].quantity", "Quantity is required"),
                pair("lines[0].unitCost", "Unit cost is required"),
                pair("lines[1].quantity", "Quantity must be between 1 and 100000"),
                pair("lines[1].unitCost", "Unit cost must be greater than 0"),
                pair("lines[2].quantity", "Quantity must be between 1 and 100000"),
                pair(
                    "lines[2].unitCost",
                    "Unit cost must have at most 8 digits and 2 decimals"
                ),
                pair("lines[2].unitCost", "Unit cost must be greater than 0"),
            ]
        );
    }

    #[test]
    fn purchase_orders_have_at_most_200_lines_and_500_character_notes() {
        let line = r#"{"productId":1,"quantity":1,"unitCost":1.00}"#;
        let body = |lines: usize, note: usize| {
            format!(
                r#"{{"supplierId":1,"note":"{}","lines":[{}]}}"#,
                "n".repeat(note),
                vec![line; lines].join(",")
            )
        };
        assert!(purchase_order(&body(200, 500)).is_ok());
        assert_eq!(
            errors(purchase_order(&body(201, 501))),
            [
                pair("note", "Note cannot exceed 500 characters"),
                pair("lines", "A purchase order can have at most 200 lines"),
            ]
        );
    }

    #[test]
    fn digit_limits_ignore_trailing_zeros_and_the_sign() {
        let within = |text: &str| digits_within(Decimal::from_str(text).unwrap(), 8, 2);
        assert!(within("0.01"));
        assert!(within("1.10000"));
        assert!(within("-12345678.99"));
        assert!(within("100"));
        assert!(within("0"));
        assert!(!within("100000000"));
        assert!(!within("0.011"));
        assert!(!within("-0.001"));
    }

    #[test]
    fn receipts_need_a_request_id_and_positive_lines() {
        let receipt = |body: &str| {
            serde_json::from_str::<ReceiptRequest>(body)
                .unwrap()
                .validate()
        };
        let request_id = "7c9e6679-7425-40de-944b-e07fc1f90ae7";
        assert!(
            receipt(&format!(
                r#"{{"requestId":"{request_id}","lines":[{{"productId":1,"quantity":1}}]}}"#
            ))
            .is_ok()
        );
        assert_eq!(
            errors(receipt("{}")),
            [
                pair("requestId", "requestId is required"),
                pair("lines", "At least one receipt line is required"),
            ]
        );
        assert_eq!(
            errors(receipt(&format!(
                r#"{{"requestId":"{request_id}","lines":[null,{{"quantity":0}},{{"productId":1}}]}}"#
            ))),
            [
                pair("lines[1].productId", "Product ID is required"),
                pair("lines[1].quantity", "Quantity must be at least 1"),
                pair("lines[2].quantity", "Quantity is required"),
            ]
        );
    }

    #[test]
    fn suggestions_start_at_the_threshold_and_fill_up_to_four_times_it() {
        let product = |stock: i32| Product {
            id: 3,
            name: Some("Toaster".into()),
            category: Some("Home".into()),
            price: None,
            stock_quantity: stock,
        };
        let at_threshold = suggestion(product(4), 1, 5).unwrap();
        assert_eq!(at_threshold.suggested_quantity, 15);
        assert_eq!(at_threshold.product_name.as_deref(), Some("Toaster"));
        assert!(suggestion(product(5), 1, 5).is_none());
        let oversold = suggestion(product(-3), 0, 0).unwrap();
        assert_eq!(oversold.suggested_quantity, 3);
        assert!(suggestion(product(0), 0, -1).is_none());
        assert_eq!(MAX_REORDER_THRESHOLD, 536_870_911);
    }

    #[test]
    fn empty_receipts_have_the_fingerprint_of_the_empty_string() {
        assert_eq!(
            fingerprint(&BTreeMap::new()),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_ne!(
            fingerprint(&BTreeMap::from([(1, 2)])),
            fingerprint(&BTreeMap::from([(1, 3)]))
        );
    }

    #[test]
    fn ledger_request_ids_differ_per_purchase_order() {
        let request = Uuid::parse_str("6f9619ff-8b86-d011-b42d-00cf4fc964ff").unwrap();
        assert_eq!(
            ledger_request_id(12, request).to_string(),
            "6eb6bfb4-7834-31d0-8665-1ecf6cfab5a4"
        );
        assert_ne!(
            ledger_request_id(13, request),
            ledger_request_id(12, request)
        );
        assert_eq!(
            ledger_request_id(12, request),
            ledger_request_id(12, request)
        );
    }

    fn at(text: &str) -> NaiveDateTime {
        crate::json::parse_local_date_time(text).unwrap()
    }

    #[test]
    fn purchase_order_views_total_the_lines() {
        let line = |product_id: i64, ordered: i32, received: i32, cost: &str| PoLine {
            id: product_id,
            purchase_order_id: 1,
            product_id,
            product_name: format!("P{product_id}"),
            ordered_quantity: ordered,
            received_quantity: received,
            unit_cost: Decimal::from_str(cost).unwrap(),
        };
        let po = PurchaseOrder {
            row: PoRow {
                id: 1,
                supplier_id: 2,
                supplier_name: "Nordic".into(),
                lead_time_days: 3,
                status: PurchaseOrderStatus::PartiallyReceived,
                note: None,
                created_by: "admin".into(),
                version: 4,
                created_at: at("2026-11-10T12:00:00"),
                updated_at: at("2026-11-11T12:00:00"),
                submitted_at: Some(at("2026-11-10T13:00:00")),
                expected_at: Some(at("2026-11-13T13:00:00")),
                received_at: None,
                cancelled_at: None,
            },
            lines: vec![line(1, 10, 4, "2.50"), line(2, 3, 3, "0.10")],
        };
        let body = serde_json::to_value(dto(&po)).unwrap();
        assert_eq!(body["totalCost"].to_string(), "25.30");
        assert_eq!(body["lines"][0]["lineTotal"].to_string(), "25.00");
        assert_eq!(body["lines"][0]["outstandingQuantity"], 6);
        assert_eq!(body["lines"][1]["outstandingQuantity"], 0);
        assert_eq!(body["status"], "PARTIALLY_RECEIVED");
        assert_eq!(body["expectedAt"], "2026-11-13T13:00:00");
        assert!(body["receivedAt"].is_null());
        assert_eq!(not_found().message(), "Purchase order not found");
        let supplier = supplier_dto(SupplierRow {
            id: 2,
            name: "Nordic".into(),
            email: "orders@nordic.example".into(),
            lead_time_days: 3,
            created_at: at("2026-11-10T12:00:00"),
        });
        assert_eq!(
            serde_json::to_value(supplier).unwrap(),
            serde_json::json!({"id": 2, "name": "Nordic", "email": "orders@nordic.example",
                "leadTimeDays": 3, "createdAt": "2026-11-10T12:00:00"})
        );
    }
}
