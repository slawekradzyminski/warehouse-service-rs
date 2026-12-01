//! Request binding, validation and error bodies through the real router: what a caller sees
//! for a malformed or invalid request, an unknown record or an unsupported method.

mod common;

use common::{TestApp, admin, client, operator};
use serde_json::{Value, json};

macro_rules! app {
    () => {
        match TestApp::start().await {
            Some(app) => app,
            None => return,
        }
    };
}

/// A POST with a raw body and an optional content type.
async fn raw(
    app: &TestApp,
    path: &str,
    content_type: Option<&str>,
    body: &'static str,
) -> (u16, Value) {
    let mut request = app
        .http
        .post(format!("{}{path}", app.base))
        .header("Authorization", format!("Bearer {}", operator()))
        .body(body);
    if let Some(content_type) = content_type {
        request = request.header("Content-Type", content_type);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    let text = response.text().await.unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

fn keys(body: &Value) -> Vec<&str> {
    body.as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

#[tokio::test]
async fn bodies_are_bound_like_spring_mvc() {
    let app = app!();
    let path = "/api/v1/warehouse/shipments";
    for (content_type, body, status) in [
        (Some("application/json"), "", 400),
        (Some("application/json"), "null", 400),
        (Some("application/json"), "{", 400),
        (Some("application/json"), r#"{"orderId":"x"}"#, 400),
        (Some("text/plain"), r#"{"orderId":1}"#, 415),
        (None, r#"{"orderId":1}"#, 415),
    ] {
        let (actual, reply) = raw(&app, path, content_type, body).await;
        assert_eq!(actual, status, "{content_type:?} {body:?}: {reply}");
        assert_eq!(reply["status"], status, "a Spring Boot error page");
        assert_eq!(reply["path"], path);
        assert!(reply["timestamp"].is_string());
    }
    let (status, reply) = raw(&app, path, Some("application/json"), "{}").await;
    assert_eq!(
        (status, reply),
        (400, json!({"orderId": "Order ID is required"}))
    );
}

#[tokio::test]
async fn bodies_are_validated_before_the_role_check() {
    let app = app!();
    let pack = app
        .post(
            "/api/v1/warehouse/shipments/1/pack",
            &client("client"),
            json!({"weightKg": 0}),
        )
        .await;
    assert_eq!(
        (pack.status, pack.body),
        (
            400,
            json!({"weightKg": "Package weight must be between 0.01 and 30.00 kg"})
        )
    );
    let valid = app
        .post(
            "/api/v1/warehouse/shipments/1/pack",
            &client("client"),
            json!({"weightKg": 1.5}),
        )
        .await;
    assert_eq!(
        (valid.status, valid.body),
        (403, json!({"message": "Access denied"}))
    );
}

#[tokio::test]
async fn operator_commands_validate_their_bodies() {
    let app = app!();
    let ship = app
        .post(
            "/api/v1/warehouse/shipments/1/ship",
            &operator(),
            json!({"trackingNumber": " "}),
        )
        .await;
    assert_eq!(ship.status, 400);
    assert_eq!(keys(&ship.body), ["carrier", "trackingNumber"]);
    assert_eq!(ship.body["carrier"], "Carrier is required");
    let unknown_carrier = app
        .post(
            "/api/v1/warehouse/shipments/1/ship",
            &operator(),
            json!({"carrier": "FEDEX"}),
        )
        .await;
    assert_eq!(unknown_carrier.status, 400);
    assert_eq!(unknown_carrier.body["error"], "Bad Request");
    let short_pick = app
        .post(
            "/api/v1/warehouse/shipments/1/short-pick",
            &operator(),
            json!({"missingQuantity": 0}),
        )
        .await;
    assert_eq!(
        (short_pick.status, short_pick.body),
        (
            400,
            json!({"productId": "Product ID is required", "missingQuantity": "Missing quantity must be at least 1"})
        )
    );
    let reallocate = app
        .post(
            "/api/v1/warehouse/shipments/1/reallocate",
            &operator(),
            json!({"targetLocation": "GDN-1"}),
        )
        .await;
    assert_eq!(
        (reallocate.status, reallocate.body),
        (
            400,
            json!({"targetLocation": "Target location must be a location code"})
        )
    );
    let location = app
        .call(
            "PUT",
            "/api/v1/warehouse/locations/KRK",
            Some(&operator()),
            Some(json!({})),
        )
        .await;
    assert_eq!(
        (location.status, location.body),
        (400, json!({"active": "active is required"}))
    );
}

#[tokio::test]
async fn path_and_query_values_report_conversion_errors() {
    let app = app!();
    let shipment = app
        .get("/api/v1/warehouse/shipments/abc", &operator())
        .await;
    assert_eq!(
        (shipment.status, shipment.body),
        (400, json!({"error": "For input string: \"abc\""}))
    );
    let status = app
        .get("/api/v1/warehouse/shipments?status=picked", &operator())
        .await;
    assert_eq!(
        (status.status, status.body),
        (
            400,
            json!({"error": "No enum constant com.awesome.warehouse.entity.fulfilment.ShipmentStatus.picked"})
        )
    );
    let page = app
        .get("/api/v1/warehouse/queue?page=first", &operator())
        .await;
    assert_eq!(
        (page.status, page.body),
        (400, json!({"error": "For input string: \"first\""}))
    );
    let release = app
        .stock("POST", "/reservations/not-a-uuid/release", None)
        .await;
    assert_eq!(
        (release.status, release.body),
        (400, json!({"error": "Invalid UUID string: not-a-uuid"}))
    );
    let movements = app.stock("GET", "/movements", None).await;
    assert_eq!(movements.status, 400);
    assert_eq!(movements.body["error"], "Bad Request");
    let returns = app.get("/api/v1/admin/returns?status=OPEN", &admin()).await;
    assert_eq!(
        returns.body,
        json!({"error": "No enum constant com.awesome.warehouse.entity.returns.ReturnStatus.OPEN"})
    );
    let threshold = app
        .get(
            "/api/v1/admin/inventory/reorder-suggestions?lowStockThreshold=1e3",
            &admin(),
        )
        .await;
    assert_eq!(
        (threshold.status, threshold.body),
        (400, json!({"error": "For input string: \"1e3\""}))
    );
}

#[tokio::test]
async fn unknown_records_answer_404_with_their_message() {
    let app = app!();
    for (path, token, message) in [
        (
            "/api/v1/warehouse/shipments/999999",
            operator(),
            "Shipment not found",
        ),
        ("/api/v1/admin/returns/999999", admin(), "Return not found"),
        (
            "/api/v1/returns/999999",
            client("client"),
            "Return not found",
        ),
        (
            "/api/v1/admin/purchase-orders/999999",
            admin(),
            "Purchase order not found",
        ),
    ] {
        let reply = app.get(path, &token).await;
        assert_eq!(
            (reply.status, reply.body),
            (404, json!({"message": message})),
            "{path}"
        );
    }
    let location = app
        .call(
            "PUT",
            "/api/v1/warehouse/locations/xyz",
            Some(&operator()),
            Some(json!({"active": false})),
        )
        .await;
    assert_eq!(
        (location.status, location.body),
        (404, json!({"message": "Warehouse location not found"}))
    );
    let reallocate = app
        .call(
            "POST",
            "/api/v1/warehouse/shipments/999999/reallocate",
            Some(&operator()),
            None,
        )
        .await;
    assert_eq!(
        (reallocate.status, reallocate.body),
        (404, json!({"message": "Shipment not found"})),
        "the target is optional"
    );
}

#[tokio::test]
async fn multi_field_errors_are_one_object_in_java_hash_map_order() {
    let app = app!();
    let supplier = app
        .post("/api/v1/admin/suppliers", &admin(), json!({}))
        .await;
    assert_eq!(supplier.status, 400);
    assert_eq!(keys(&supplier.body), ["name", "leadTimeDays", "email"]);
    assert_eq!(supplier.body["email"], "Supplier email is required");
    let blank_name = app
        .post(
            "/api/v1/admin/suppliers",
            &admin(),
            json!({"name": "", "email": "orders@nordic.example", "leadTimeDays": 1}),
        )
        .await;
    assert_eq!(
        blank_name.body,
        json!({"name": "Supplier name must be between 2 and 120 characters"}),
        "the size rule is reported for an empty name"
    );
    let reserve = app
        .stock(
            "POST",
            "/reservations",
            Some(json!({"lines": [{"quantity": 1}]})),
        )
        .await;
    assert_eq!(reserve.status, 400);
    assert_eq!(
        keys(&reserve.body),
        ["reservationId", "lines[0].productId", "username"]
    );
    let order = app
        .post(
            "/api/v1/orders/1/returns",
            &client("client"),
            json!({"items": []}),
        )
        .await;
    assert_eq!(
        (order.status, order.body),
        (
            400,
            json!({"reason": "Reason is required", "items": "At least one item is required"})
        )
    );
}

#[tokio::test]
async fn unsupported_methods_answer_the_405_page() {
    let app = app!();
    let reply = app
        .call(
            "DELETE",
            "/api/v1/warehouse/locations",
            Some(&operator()),
            None,
        )
        .await;
    assert_eq!(reply.status, 405);
    assert_eq!(reply.body["error"], "Method Not Allowed");
    assert_eq!(reply.body["path"], "/api/v1/warehouse/locations");
}
