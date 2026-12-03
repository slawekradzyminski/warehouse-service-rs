//! Bug mode (`APP_BUG_MODE`): the planted training defects, against PostgreSQL and the fake
//! backend. A separate test binary, so the process-wide switch is on for every test here only.

mod common;

use common::{TestApp, admin, client, operator};
use serde_json::{Value, json};
use warehouse_service_rs::{bugs, events};

macro_rules! app {
    () => {{
        bugs::init(true);
        match TestApp::start().await {
            Some(app) => app,
            None => return,
        }
    }};
}

async fn set_stock(app: &TestApp, product: i64, quantity: i32) {
    let reply = app
        .stock(
            "PUT",
            &format!("/items/{product}"),
            Some(json!({"initialQuantity": quantity, "actor": "admin"})),
        )
        .await;
    assert!(reply.status == 200 || reply.status == 201, "{}", reply.body);
}

async fn quantity(app: &TestApp, product: i64) -> i64 {
    app.stock("GET", &format!("/items/{product}"), None)
        .await
        .body["quantity"]
        .as_i64()
        .unwrap()
}

async fn deliver_order(app: &TestApp, order: i64) {
    let released = app
        .post(
            "/api/v1/warehouse/shipments",
            &operator(),
            json!({"orderId": order}),
        )
        .await;
    assert_eq!(released.status, 201, "{}", released.body);
    let id = released.body["id"].as_i64().unwrap();
    for (step, body) in [
        ("pick", json!({})),
        ("pack", json!({"weightKg": 1})),
        (
            "ship",
            json!({"carrier": "DHL", "trackingNumber": "1234567890"}),
        ),
        ("deliver", json!({})),
    ] {
        let reply = app
            .post(
                &format!("/api/v1/warehouse/shipments/{id}/{step}"),
                &operator(),
                body,
            )
            .await;
        assert_eq!(reply.status, 200, "{step}: {}", reply.body);
    }
}

async fn create_return(app: &TestApp, order: i64, product: i64, quantity: i32) -> Value {
    let reply = app
        .post(
            &format!("/api/v1/orders/{order}/returns"),
            &client("client"),
            json!({"reason": "DAMAGED", "items": [{"productId": product, "quantity": quantity}]}),
        )
        .await;
    assert_eq!(reply.status, 201, "{}", reply.body);
    reply.body
}

async fn purchase_order(app: &TestApp, quantity: i32) -> Value {
    let created = app
        .post(
            "/api/v1/admin/purchase-orders",
            &admin(),
            json!({"supplierId": 1, "lines": [{"productId": 1, "quantity": quantity, "unitCost": 640}]}),
        )
        .await;
    assert_eq!(created.status, 201, "{}", created.body);
    let id = created.body["id"].as_i64().unwrap();
    let submitted = app
        .post(
            &format!("/api/v1/admin/purchase-orders/{id}/submit"),
            &admin(),
            json!({}),
        )
        .await;
    assert_eq!(submitted.status, 200, "{}", submitted.body);
    submitted.body
}

#[tokio::test]
async fn b28_the_last_unit_cannot_be_reserved() {
    let app = app!();
    set_stock(&app, 1, 3).await;
    let all = app
        .stock(
            "POST",
            "/reservations",
            Some(
                json!({"reservationId": "6f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6",
        "username": "alice", "lines": [{"productId": 1, "quantity": 3}]}),
            ),
        )
        .await;
    assert_eq!(
        (all.status, all.body),
        (
            409,
            json!({"message": "Insufficient stock for product 1", "productId": 1})
        )
    );
    let fewer = app
        .stock(
            "POST",
            "/reservations",
            Some(
                json!({"reservationId": "7f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6",
        "username": "alice", "lines": [{"productId": 1, "quantity": 2}]}),
            ),
        )
        .await;
    assert_eq!(fewer.status, 201, "{}", fewer.body);
    assert_eq!(fewer.body["lines"][0]["quantityAfter"], 1);
}

#[tokio::test]
async fn b29_a_released_reservation_restores_one_unit() {
    let app = app!();
    set_stock(&app, 1, 20).await;
    let id = "6f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6";
    app.stock(
        "POST",
        "/reservations",
        Some(json!({"reservationId": id, "username": "alice",
        "lines": [{"productId": 1, "quantity": 3}]})),
    )
    .await;
    assert_eq!(quantity(&app, 1).await, 17);
    let released = app
        .stock("POST", &format!("/reservations/{id}/release"), None)
        .await;
    assert_eq!(released.status, 200, "{}", released.body);
    assert_eq!(quantity(&app, 1).await, 18);
    let movements = app
        .stock("GET", "/movements?productId=1&size=1", None)
        .await;
    assert_eq!(movements.body["content"][0]["type"], "ORDER_RESTORED");
    assert_eq!(movements.body["content"][0]["delta"], 1);
}

#[tokio::test]
async fn b29_a_cancelled_order_restores_one_unit() {
    let app = app!();
    set_stock(&app, 1, 20).await;
    let id = "6f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6";
    app.stock(
        "POST",
        "/reservations",
        Some(json!({"reservationId": id, "username": "alice",
        "lines": [{"productId": 1, "quantity": 3}]})),
    )
    .await;
    let confirmed = app
        .stock(
            "POST",
            &format!("/reservations/{id}/confirm"),
            Some(json!({"orderId": 999})),
        )
        .await;
    assert_eq!(confirmed.status, 200, "{}", confirmed.body);
    app.backend.lock().unwrap().events.push(
        json!({"sequence": 1, "id": "3c9a1f6e-2b7d-4e8a-9f10-6d5e4c3b2a19",
        "type": "stock.restore-requested", "orderId": 999,
        "data": {"orderId": 999, "actor": "alice", "lines": [{"productId": 1, "quantity": 3}]}}),
    );
    events::poll(&app.state).await.unwrap();
    assert_eq!(quantity(&app, 1).await, 18);
    let movements = app
        .stock("GET", "/movements?productId=1&size=1", None)
        .await;
    assert_eq!(movements.body["content"][0]["type"], "ORDER_RESTORED");
    assert_eq!(movements.body["content"][0]["delta"], 1);
}

#[tokio::test]
async fn b30_the_same_item_can_be_returned_twice() {
    let app = app!();
    set_stock(&app, 1, 5).await;
    app.paid_order(13, "client", &[(1, 1)]);
    deliver_order(&app, 13).await;
    create_return(&app, 13, 1, 1).await;
    let second = create_return(&app, 13, 1, 1).await;
    assert_eq!(second["status"], "REQUESTED");
}

#[tokio::test]
async fn b31_damaged_items_are_restocked() {
    let app = app!();
    set_stock(&app, 1, 5).await;
    app.paid_order(13, "client", &[(1, 1)]);
    deliver_order(&app, 13).await;
    let id = create_return(&app, 13, 1, 1).await["id"].as_i64().unwrap();
    let approved = app
        .post(
            &format!("/api/v1/admin/returns/{id}/approve"),
            &admin(),
            json!({}),
        )
        .await;
    assert_eq!(approved.status, 200, "{}", approved.body);
    let before = quantity(&app, 1).await;
    let received = app
        .post(
            &format!("/api/v1/admin/returns/{id}/receive"),
            &admin(),
            json!({"items": [{"productId": 1, "condition": "DAMAGED"}]}),
        )
        .await;
    assert_eq!(received.status, 200, "{}", received.body);
    assert_eq!(quantity(&app, 1).await, before + 1);
    let movements = app
        .stock("GET", "/movements?productId=1&size=1", None)
        .await;
    assert_eq!(movements.body["content"][0]["type"], "RETURN_RESTOCKED");
}

#[tokio::test]
async fn b32_the_refund_ignores_the_coupon() {
    let app = app!();
    set_stock(&app, 1, 5).await;
    app.paid_order(13, "client", &[(1, 2)]);
    app.set_order(13, "subtotalAmount", json!(1999.98));
    app.set_order(13, "totalAmount", json!(1799.98));
    deliver_order(&app, 13).await;
    let created = create_return(&app, 13, 1, 1).await;
    assert_eq!(created["estimatedRefund"].to_string(), "999.99");
    let id = created["id"].as_i64().unwrap();
    app.post(
        &format!("/api/v1/admin/returns/{id}/approve"),
        &admin(),
        json!({}),
    )
    .await;
    app.post(
        &format!("/api/v1/admin/returns/{id}/receive"),
        &admin(),
        json!({"items": [{"productId": 1, "condition": "RESELLABLE"}]}),
    )
    .await;
    let refunded = app
        .post(
            &format!("/api/v1/admin/returns/{id}/refund"),
            &admin(),
            json!({}),
        )
        .await;
    assert_eq!(refunded.status, 200, "{}", refunded.body);
    assert_eq!(refunded.body["refundAmount"].to_string(), "999.99");
}

#[tokio::test]
async fn b33_the_full_outstanding_quantity_cannot_be_received() {
    let app = app!();
    set_stock(&app, 1, 2).await;
    let id = purchase_order(&app, 10).await["id"].as_i64().unwrap();
    let full = app.post(&format!("/api/v1/admin/purchase-orders/{id}/receipts"), &admin(),
        json!({"requestId": "2f1c8a8e-3b0e-4d39-9d43-0a6d6f7f0a11", "lines": [{"productId": 1, "quantity": 10}]})).await;
    assert_eq!(full.status, 409, "{}", full.body);
    assert_eq!(
        full.body["message"],
        "Receiving 10 units of product 1 exceeds the outstanding quantity of 10"
    );
    let partial = app.post(&format!("/api/v1/admin/purchase-orders/{id}/receipts"), &admin(),
        json!({"requestId": "3f1c8a8e-3b0e-4d39-9d43-0a6d6f7f0a11", "lines": [{"productId": 1, "quantity": 9}]})).await;
    assert_eq!(partial.body["status"], "PARTIALLY_RECEIVED");
    assert_eq!(quantity(&app, 1).await, 11);
}

#[tokio::test]
async fn b34_the_expected_date_adds_the_lead_time_in_hours() {
    let app = app!();
    let submitted = purchase_order(&app, 10).await;
    let at = |field: &str| {
        chrono::NaiveDateTime::parse_from_str(
            submitted[field].as_str().unwrap(),
            "%Y-%m-%dT%H:%M:%S%.f",
        )
        .unwrap()
    };
    // Supplier 1 (Nordic Electronics) has a lead time of 7 days.
    assert_eq!(
        at("expectedAt") - at("submittedAt"),
        chrono::TimeDelta::hours(7)
    );
}
