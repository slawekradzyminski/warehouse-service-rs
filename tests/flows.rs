//! End-to-end flows against PostgreSQL and a fake backend: fulfilment across locations, the
//! event feed, tracking, returns, purchasing, the stock API and ledger, the connection pool
//! and correlation ids.

mod common;

use std::time::Duration;

use common::{TestApp, admin, client, forged_token, operator, token, token_without_expiry};
use serde_json::{Value, json};
use warehouse_service_rs::{events, notifications, stock, tracking};

macro_rules! app {
    () => {
        match TestApp::start().await {
            Some(app) => app,
            None => return,
        }
    };
}

async fn release(app: &TestApp, order: i64) -> Value {
    let reply = app
        .post(
            "/api/v1/warehouse/shipments",
            &operator(),
            json!({"orderId": order}),
        )
        .await;
    assert_eq!(reply.status, 201, "{}", reply.body);
    reply.body
}

#[tokio::test]
async fn security_chains_separate_service_token_and_jwt() {
    let app = app!();
    let anonymous = app
        .call("GET", "/api/v1/warehouse/locations", None, None)
        .await;
    assert_eq!(
        (anonymous.status, anonymous.body.clone()),
        (401, json!({"message": "Unauthorized"}))
    );
    assert!(
        anonymous.headers.get("x-request-id").is_some(),
        "rejected requests get a request id too"
    );
    let forbidden = app
        .get("/api/v1/warehouse/locations", &client("client"))
        .await;
    assert_eq!(
        (forbidden.status, forbidden.body),
        (403, json!({"message": "Access denied"}))
    );
    let forged = app
        .get(
            "/api/v1/warehouse/locations",
            &forged_token("admin", &["ROLE_ADMIN"]),
        )
        .await;
    assert_eq!(
        (forged.status, forged.body),
        (401, json!({"message": "Invalid or expired token"}))
    );
    let no_roles = app
        .get("/api/v1/warehouse/locations", &token("x", &["SCOPE_read"]))
        .await;
    assert_eq!(no_roles.status, 401);
    let never_expires = app
        .get(
            "/api/v1/warehouse/locations",
            &token_without_expiry("admin", &["ROLE_ADMIN"]),
        )
        .await;
    assert_eq!(
        (never_expires.status, never_expires.body),
        (401, json!({"message": "Invalid or expired token"}))
    );
    let user_on_stock = app.get("/internal/v1/stock/items/1", &admin()).await;
    assert_eq!(
        (user_on_stock.status, user_on_stock.body),
        (401, json!({"message": "Invalid service token"}))
    );
    let public = app
        .call("GET", "/api/v1/tracking/1234567890", None, None)
        .await;
    assert_eq!(
        (public.status, public.body),
        (404, json!({"message": "Tracking number not found"}))
    );
    let echoed = app
        .http
        .get(format!("{}/actuator/health", app.base))
        .header("X-Request-Id", "flow-1")
        .send()
        .await
        .unwrap();
    assert_eq!(echoed.headers()["x-request-id"], "flow-1");
    let unknown = app.get("/api/v1/nothing", &admin()).await;
    assert_eq!(
        (unknown.status, unknown.body["error"].clone()),
        (404, json!("Not Found"))
    );
}

/// An RS256 token for `admin` (expiring in 2100) signed with `tests/fixtures/test-signing-key.pem`
/// by `openssl dgst -sha256 -sign`, not by `jsonwebtoken`: verification keeps accepting a token
/// made outside the crate across `jsonwebtoken` and `rsa` upgrades.
const OPENSSL_SIGNED_ADMIN: &str = "eyJhbGciOiJSUzI1NiIsImtpZCI6InRlc3Qta2V5IiwidHlwIjoiSldUIn0.eyJzdWIiOiJhZG1pbiIsImF1dGgiOlt7ImF1dGhvcml0eSI6IlJPTEVfQURNSU4ifV0sImV4cCI6NDEwMjQ0NDgwMH0.a_Nj_G6fvyqoooiq6BVdyk_hI3lDxppYt3r-4VAYZftTGo9dGEYFHcCNWG3oiSoCQ07B5sy0B-0SuNjR5LfnxzOO8XfEbOkUxQ-OgX6x0u3ZgUhy_WLH39jeqi6mY-DxOE2cdH75Ztq4xMMdRYZJZHg2Ha_Ov5L5-HFCk9BNaHW-UHvZrAoYRhR5lPDW1IYZDHacyGRR6x89Cy61qJZ0YbTzrzKRLP8LpvI6hDZN3yplAlreHCsUrJS11ZPRs1NqbEoAida9xuWev5Kn3inyt47V5iVdQ8I1HS5UnUK8bo47OHXRa3XFqSl7FeT3VLH4yVgGwx9Ip_o5Iyxggn8Feg";

#[tokio::test]
async fn a_token_signed_outside_the_crate_is_verified() {
    let app = app!();
    let accepted = app
        .get("/api/v1/warehouse/locations", OPENSSL_SIGNED_ADMIN)
        .await;
    assert_eq!(accepted.status, 200, "{}", accepted.body);
    // The same token with the last signature character changed.
    let tampered = format!(
        "{}A",
        &OPENSSL_SIGNED_ADMIN[..OPENSSL_SIGNED_ADMIN.len() - 1]
    );
    let rejected = app.get("/api/v1/warehouse/locations", &tampered).await;
    assert_eq!(
        (rejected.status, rejected.body),
        (401, json!({"message": "Invalid or expired token"}))
    );
}

#[expect(clippy::too_many_lines, reason = "one flow end to end")]
#[tokio::test]
async fn an_operator_drives_an_order_from_queue_to_delivery() {
    let app = app!();
    app.paid_order(42, "client", &[(1, 1), (1, 1)]);
    let queue = app.get("/api/v1/warehouse/queue", &operator()).await;
    assert_eq!(queue.body["content"][0]["id"], 42);
    let shipment = release(&app, 42).await;
    assert_eq!(shipment["locationCode"], "KRK");
    assert_eq!(shipment["totalUnits"], 2);
    assert_eq!(shipment["parcelCount"], 1);
    assert_eq!(
        shipment["lines"][0]["quantity"], 2,
        "items are merged by product"
    );
    assert_eq!(app.fulfilment_of(42), "AWAITING_PICK");
    let id = shipment["id"].as_i64().unwrap();
    let again = app
        .post(
            "/api/v1/warehouse/shipments",
            &operator(),
            json!({"orderId": 42}),
        )
        .await;
    assert_eq!(
        (again.status, again.body),
        (409, json!({"message": "Order already has a shipment"}))
    );

    let pick_list = app
        .get(
            &format!("/api/v1/warehouse/shipments/{id}/pick-list"),
            &operator(),
        )
        .await;
    assert_eq!(pick_list.body["items"][0]["category"], "Electronics");
    assert_eq!(pick_list.body["shippingAddress"]["city"], "Krakow");
    let early = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/pack"),
            &operator(),
            json!({"weightKg": 1.5}),
        )
        .await;
    assert_eq!(
        (early.status, early.body),
        (
            409,
            json!({"message": "Cannot pack a shipment in status AWAITING_PICK"})
        )
    );
    assert_eq!(
        app.post(
            &format!("/api/v1/warehouse/shipments/{id}/pick"),
            &operator(),
            json!({})
        )
        .await
        .status,
        200
    );
    let packed = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/pack"),
            &operator(),
            json!({"weightKg": 1.5}),
        )
        .await;
    assert_eq!(
        packed.body["weightKg"].to_string(),
        "1.5",
        "the response echoes the request's scale"
    );
    let stored = app
        .get(&format!("/api/v1/warehouse/shipments/{id}"), &operator())
        .await;
    assert_eq!(
        stored.body["weightKg"].to_string(),
        "1.50",
        "the column has two decimals"
    );
    let bad = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/ship"),
            &operator(),
            json!({"carrier": "DHL", "trackingNumber": "12"}),
        )
        .await;
    assert_eq!(
        (bad.status, bad.body),
        (
            400,
            json!({"message": "Tracking number for DHL must be 10 digits"})
        )
    );
    let shipped = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/ship"),
            &operator(),
            json!({"carrier": "DHL", "trackingNumber": " 1234567890 "}),
        )
        .await;
    assert_eq!(shipped.body["trackingNumber"], "1234567890");
    assert_eq!(app.fulfilment_of(42), "SHIPPED");
    let delivered = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/deliver"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(delivered.body["status"], "DELIVERED");
    assert_eq!(app.fulfilment_of(42), "DELIVERED");
    let calls: Vec<String> = app
        .backend
        .lock()
        .unwrap()
        .fulfilment_calls
        .iter()
        .map(|(_, s)| s.clone())
        .collect();
    assert_eq!(
        calls,
        ["AWAITING_PICK", "PICKED", "PACKED", "SHIPPED", "DELIVERED"]
    );

    let tracking = app
        .get("/api/v1/orders/42/shipment/tracking", &client("client"))
        .await;
    let statuses: Vec<&str> = tracking.body["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses, ["LABEL_CREATED", "DELIVERED"]);
    assert_eq!(
        app.get("/api/v1/orders/42/shipments", &client("intruder"))
            .await
            .status,
        404
    );

    notifications::dispatch_due(&app.state).await.unwrap();
    let templates: Vec<String> = app
        .backend
        .lock()
        .unwrap()
        .notifications
        .iter()
        .map(|n| n["template"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(templates, ["ORDER_SHIPPED", "ORDER_DELIVERED"]);
}

#[tokio::test]
async fn a_mixed_cart_ships_in_two_parcels_and_the_backend_sees_the_forward_aggregate() {
    let app = app!();
    app.paid_order(7, "client", &[(2, 1), (1, 1)]);
    release(&app, 7).await;
    let parcels = app
        .get("/api/v1/orders/7/shipments", &client("client"))
        .await
        .body;
    let locations: Vec<&str> = parcels
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["locationCode"].as_str().unwrap())
        .collect();
    assert_eq!(
        locations,
        ["KRK", "GDN"],
        "Books ship from Gdansk with the demo split"
    );
    let first = parcels[0]["id"].as_i64().unwrap();
    let second = parcels[1]["id"].as_i64().unwrap();
    app.post(
        &format!("/api/v1/warehouse/shipments/{first}/pick"),
        &operator(),
        json!({}),
    )
    .await;
    assert_eq!(app.fulfilment_of(7), "PICKED");
    app.post(
        &format!("/api/v1/warehouse/shipments/{second}/pick"),
        &operator(),
        json!({}),
    )
    .await;
    app.post(
        &format!("/api/v1/warehouse/shipments/{first}/pack"),
        &operator(),
        json!({"weightKg": 1}),
    )
    .await;
    assert_eq!(
        app.fulfilment_of(7),
        "PICKED",
        "the slowest parcel holds the aggregate back"
    );
    let refused = app
        .post(
            &format!("/api/v1/warehouse/shipments/{second}/cancel"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(refused.status, 409);
    assert_eq!(
        refused.body["message"],
        "Cannot cancel order 7: its parcel from KRK is already PACKED"
    );
    let picked_calls = app
        .backend
        .lock()
        .unwrap()
        .fulfilment_calls
        .iter()
        .filter(|(_, s)| s == "PICKED")
        .count();
    assert_eq!(picked_calls, 1);
}

#[tokio::test]
async fn reallocation_and_short_picks_move_lines_between_locations() {
    let app = app!();
    app.paid_order(8, "client", &[(1, 3)]);
    let parcel = release(&app, 8).await;
    let id = parcel["id"].as_i64().unwrap();
    let short = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/short-pick"),
            &operator(),
            json!({"productId": 1, "missingQuantity": 1}),
        )
        .await;
    assert_eq!(short.status, 200, "{}", short.body);
    assert_eq!(short.body["locationCode"], "GDN");
    assert_eq!(short.body["totalUnits"], 1);
    let too_many = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/short-pick"),
            &operator(),
            json!({"productId": 1, "missingQuantity": 5}),
        )
        .await;
    assert_eq!(
        too_many.body["message"],
        "Missing quantity exceeds the 2 units of the product in this shipment"
    );
    let merged = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/reallocate"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(merged.status, 200, "{}", merged.body);
    assert_eq!(merged.body["locationCode"], "GDN");
    assert_eq!(merged.body["totalUnits"], 3);
    assert_eq!(
        app.get(&format!("/api/v1/warehouse/shipments/{id}"), &operator())
            .await
            .status,
        404,
        "the moved parcel is removed"
    );
    let same = app
        .post(
            &format!(
                "/api/v1/warehouse/shipments/{}/reallocate",
                merged.body["id"]
            ),
            &operator(),
            json!({"targetLocation": "gdn"}),
        )
        .await;
    assert_eq!(same.body["message"], "Shipment is already at GDN");
}

#[tokio::test]
async fn a_customer_cancellation_arrives_through_the_feed_and_is_handled_once() {
    let app = app!();
    app.paid_order(9, "client", &[(1, 1)]);
    release(&app, 9).await;
    app.set_order(9, "fulfilmentState", json!("CANCELLED"));
    {
        let mut backend = app.backend.lock().unwrap();
        for sequence in [1, 2] {
            backend.events.push(json!({"sequence": sequence, "id": "7c9e6679-7425-40de-944b-e07fc1f90ae7", "type": "order.cancelled",
                "occurredAt": "2026-11-15T10:00:00.000Z", "orderId": 9, "username": "client", "data": {"orderId": 9},
                "requestId": "feed-request", "traceId": "0af7651916cd43dd8448eb211c80319c", "spanId": "b7ad6b7169203331"}));
        }
        backend.events.push(json!({"sequence": 3, "id": "8c9e6679-7425-40de-944b-e07fc1f90ae7", "type": "order.cancelled", "data": {}}));
    }
    assert_eq!(
        events::poll(&app.state).await.unwrap(),
        1,
        "the repeated event is seen, the poison one parked"
    );
    assert_eq!(events::cursor(&app.state).await.unwrap(), 3);
    let parcel = &app.get("/api/v1/orders/9/shipments", &admin()).await.body[0];
    assert_eq!(parcel["status"], "CANCELLED");
    assert_eq!(parcel["lastActor"], "system");
    assert_eq!(
        app.sql_i64("SELECT count(*) FROM processed_events").await,
        2
    );
    assert_eq!(
        app.sql_i64(
            "SELECT count(*) FROM parked_events WHERE event_id = '8c9e6679-7425-40de-944b-e07fc1f90ae7' \
             AND sequence = 3 AND type = 'order.cancelled' AND data = '{}' AND reason LIKE '%has no orderId%'"
        )
        .await,
        1,
        "the poison event is parked with its reason"
    );
}

#[tokio::test]
async fn a_refused_transition_of_a_cancelled_order_cancels_the_parcels_and_answers_409() {
    let app = app!();
    app.paid_order(10, "client", &[(1, 1)]);
    let id = release(&app, 10).await["id"].as_i64().unwrap();
    app.set_order(10, "fulfilmentState", json!("CANCELLED"));
    let pick = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/pick"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(
        (pick.status, pick.body),
        (
            409,
            json!({"message": "Order was cancelled by the customer"})
        )
    );
    let stored = app
        .get(&format!("/api/v1/warehouse/shipments/{id}"), &operator())
        .await;
    assert_eq!(
        stored.body["status"], "CANCELLED",
        "committed despite the error"
    );
}

#[tokio::test]
async fn a_warehouse_cancellation_cancels_the_order_and_a_retry_succeeds() {
    let app = app!();
    app.paid_order(11, "client", &[(1, 1)]);
    let id = release(&app, 11).await["id"].as_i64().unwrap();
    let cancelled = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/cancel"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(cancelled.body["status"], "CANCELLED");
    assert_eq!(app.fulfilment_of(11), "CANCELLED");
    let again = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/cancel"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(
        again.body["message"],
        "Cannot cancel a shipment in status CANCELLED"
    );
}

#[tokio::test]
async fn the_simulated_carrier_delivers_a_parcel_scan_by_scan() {
    let app = app!();
    app.paid_order(12, "client", &[(3, 1)]);
    let id = release(&app, 12).await["id"].as_i64().unwrap();
    app.post(
        &format!("/api/v1/warehouse/shipments/{id}/pick"),
        &operator(),
        json!({}),
    )
    .await;
    app.post(
        &format!("/api/v1/warehouse/shipments/{id}/pack"),
        &operator(),
        json!({"weightKg": 2}),
    )
    .await;
    let blank = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/ship"),
            &operator(),
            json!({"carrier": "UPS", "trackingNumber": "  "}),
        )
        .await;
    assert_eq!(
        (blank.status, blank.body),
        (
            400,
            json!({"trackingNumber": "Tracking number must not be blank"})
        )
    );
    let shipped = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/ship"),
            &operator(),
            json!({"carrier": "UPS"}),
        )
        .await;
    let number = shipped.body["trackingNumber"].as_str().unwrap().to_owned();
    assert!(number.starts_with("1Z") && number.len() == 18);
    let fails = tracking::fails_first_attempt(&number);
    let expected_steps = if fails { 6 } else { 4 };
    for _ in 0..expected_steps {
        app.clock.advance(Duration::from_secs(121));
        assert_eq!(
            tracking::advance_idle(&app.state, app.state.clock.now())
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(
        tracking::advance_idle(&app.state, app.state.clock.now())
            .await
            .unwrap(),
        0
    );
    let public = app
        .call(
            "GET",
            &format!("/api/v1/tracking/{}", number.to_lowercase()),
            None,
            None,
        )
        .await;
    assert_eq!(public.body["currentStatus"], "DELIVERED");
    assert!(public.body.get("orderId").is_none());
    assert_eq!(app.fulfilment_of(12), "DELIVERED");
    let advance = app
        .post(
            &format!("/api/v1/warehouse/shipments/{id}/carrier/advance"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(
        advance.body["message"],
        "Only simulated SHIPPED shipments can be advanced"
    );
}

async fn deliver_order(app: &TestApp, order: i64) {
    let id = release(app, order).await["id"].as_i64().unwrap();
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

#[tokio::test]
async fn a_return_restocks_resellable_items_and_refunds_proportionally() {
    let app = app!();
    app.stock(
        "PUT",
        "/items/1",
        Some(json!({"initialQuantity": 5, "actor": "admin"})),
    )
    .await;
    app.paid_order(13, "client", &[(1, 2)]);
    app.set_order(13, "subtotalAmount", json!(1999.98));
    app.set_order(13, "totalAmount", json!(1799.98));
    let early = app
        .post(
            "/api/v1/orders/13/returns",
            &client("client"),
            json!({"reason": "DAMAGED", "items": [{"productId": 1, "quantity": 1}]}),
        )
        .await;
    assert_eq!(
        early.body["message"],
        "Only delivered orders can be returned"
    );
    deliver_order(&app, 13).await;
    let too_many = app
        .post(
            "/api/v1/orders/13/returns",
            &client("client"),
            json!({"reason": "DAMAGED", "items": [{"productId": 1, "quantity": 3}]}),
        )
        .await;
    assert_eq!(
        too_many.body["message"],
        "Requested quantity for product 1 exceeds the returnable quantity of 2"
    );
    let created = app.post("/api/v1/orders/13/returns", &client("client"), json!({"reason": "DAMAGED", "comment": "  ", "items": [{"productId": 1, "quantity": 1}]})).await;
    assert_eq!(created.status, 201, "{}", created.body);
    assert_eq!(created.body["comment"], Value::Null);
    assert_eq!(created.body["estimatedRefund"].to_string(), "899.99");
    let id = created.body["id"].as_i64().unwrap();
    assert_eq!(
        app.post(
            &format!("/api/v1/admin/returns/{id}/approve"),
            &admin(),
            json!({})
        )
        .await
        .status,
        200
    );
    let mismatch = app
        .post(
            &format!("/api/v1/admin/returns/{id}/receive"),
            &admin(),
            json!({"items": [{"productId": 2, "condition": "DAMAGED"}]}),
        )
        .await;
    assert_eq!(
        mismatch.body["message"],
        "Conditions must cover exactly the returned products [1]"
    );
    let received = app
        .post(
            &format!("/api/v1/admin/returns/{id}/receive"),
            &admin(),
            json!({"items": [{"productId": 1, "condition": "RESELLABLE"}]}),
        )
        .await;
    assert_eq!(received.body["items"][0]["condition"], "RESELLABLE");
    let item = app.stock("GET", "/items/1", None).await;
    assert_eq!(item.body["quantity"], 6, "restocked in the ledger");
    let refunded = app
        .post(
            &format!("/api/v1/admin/returns/{id}/refund"),
            &admin(),
            json!({}),
        )
        .await;
    assert_eq!(refunded.body["refundAmount"].to_string(), "899.99");
    let refunds = app.backend.lock().unwrap().refunds.clone();
    assert_eq!(
        refunds[0].1["requestId"],
        warehouse_service_rs::json::name_uuid_from_bytes(format!("refund-{id}").as_bytes())
            .to_string()
    );
    assert_eq!(
        app.get("/api/v1/returns?size=5", &client("client"))
            .await
            .body["totalElements"],
        1
    );
    assert_eq!(
        app.get(&format!("/api/v1/returns/{id}"), &client("other"))
            .await
            .status,
        404
    );
}

#[tokio::test]
async fn purchase_orders_book_receipts_in_the_ledger_once() {
    let app = app!();
    app.stock(
        "PUT",
        "/items/1",
        Some(json!({"initialQuantity": 2, "actor": "admin"})),
    )
    .await;
    let created = app
        .post(
            "/api/v1/admin/purchase-orders",
            &admin(),
            json!({"supplierId": 1, "lines": [{"productId": 1, "quantity": 5, "unitCost": 640}]}),
        )
        .await;
    assert_eq!(created.status, 201, "{}", created.body);
    assert_eq!(created.body["lines"][0]["unitCost"].to_string(), "640");
    let id = created.body["id"].as_i64().unwrap();
    let early = app.post(&format!("/api/v1/admin/purchase-orders/{id}/receipts"), &admin(), json!({"requestId": "2f1c8a8e-3b0e-4d39-9d43-0a6d6f7f0a11", "lines": [{"productId": 1, "quantity": 1}]})).await;
    assert_eq!(
        early.body["message"],
        "Cannot receive goods for a purchase order in status DRAFT"
    );
    app.post(
        &format!("/api/v1/admin/purchase-orders/{id}/submit"),
        &admin(),
        json!({}),
    )
    .await;
    let receipt = json!({"requestId": "2f1c8a8e-3b0e-4d39-9d43-0a6d6f7f0a11", "lines": [{"productId": 1, "quantity": 3}]});
    let partial = app
        .post(
            &format!("/api/v1/admin/purchase-orders/{id}/receipts"),
            &admin(),
            receipt.clone(),
        )
        .await;
    assert_eq!(partial.body["status"], "PARTIALLY_RECEIVED");
    assert_eq!(partial.body["lines"][0]["unitCost"].to_string(), "640.00");
    let replay = app
        .post(
            &format!("/api/v1/admin/purchase-orders/{id}/receipts"),
            &admin(),
            receipt,
        )
        .await;
    assert_eq!(replay.body["lines"][0]["receivedQuantity"], 3);
    assert_eq!(
        app.stock("GET", "/items/1", None).await.body["quantity"],
        5,
        "booked once"
    );
    let suggestions = app
        .get(
            "/api/v1/admin/inventory/reorder-suggestions?lowStockThreshold=5",
            &admin(),
        )
        .await;
    assert_eq!(suggestions.body[0]["productId"], 2);
    let huge = app
        .get(
            "/api/v1/admin/inventory/reorder-suggestions?lowStockThreshold=2147483647",
            &admin(),
        )
        .await;
    assert_eq!(
        (huge.status, huge.body),
        (
            400,
            json!({"error": "lowStockThreshold must be at most 536870911"})
        )
    );
    let taken = app
        .post(
            "/api/v1/admin/suppliers",
            &admin(),
            json!({"name": "NORDIC electronics", "email": "a@b.test", "leadTimeDays": 1}),
        )
        .await;
    assert_eq!(taken.body["message"], "Supplier name already exists");
}

#[expect(clippy::too_many_lines, reason = "one flow end to end")]
#[tokio::test]
async fn the_stock_api_reserves_confirms_releases_and_adjusts() {
    let app = app!();
    assert_eq!(
        app.stock(
            "PUT",
            "/items/1",
            Some(json!({"initialQuantity": 10, "actor": "admin"}))
        )
        .await
        .status,
        201
    );
    assert_eq!(
        app.stock(
            "PUT",
            "/items/1",
            Some(json!({"initialQuantity": 99, "actor": "admin"}))
        )
        .await
        .status,
        200
    );
    app.stock(
        "PUT",
        "/items/2",
        Some(json!({"initialQuantity": 1, "actor": "admin"})),
    )
    .await;
    let id = "6f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6";
    let short = app.stock("POST", "/reservations", Some(json!({"reservationId": id, "username": "alice", "lines": [{"productId": 2, "quantity": 5}, {"productId": 1, "quantity": 1}]}))).await;
    assert_eq!(
        (short.status, short.body),
        (
            409,
            json!({"message": "Insufficient stock for product 2", "productId": 2})
        )
    );
    let body = json!({"reservationId": id, "username": "alice", "lines": [{"productId": 2, "quantity": 1}, {"productId": 1, "quantity": 2}]});
    let reserved = app.stock("POST", "/reservations", Some(body.clone())).await;
    assert_eq!(
        reserved.body,
        json!({"reservationId": id, "lines": [{"productId": 1, "quantityAfter": 8, "ledgerVersion": 2}, {"productId": 2, "quantityAfter": 0, "ledgerVersion": 2}]})
    );
    assert_eq!(
        app.stock("POST", "/reservations", Some(body)).await.body,
        reserved.body,
        "a replay returns the stored body"
    );
    assert_eq!(
        app.stock(
            "POST",
            &format!("/reservations/{id}/confirm"),
            Some(json!({"orderId": 5}))
        )
        .await
        .status,
        200
    );
    let other = app
        .stock(
            "POST",
            &format!("/reservations/{id}/confirm"),
            Some(json!({"orderId": 6})),
        )
        .await;
    assert_eq!(
        other.body["message"],
        "Reservation already confirmed for another order"
    );
    let confirmed_release = app
        .stock("POST", &format!("/reservations/{id}/release"), None)
        .await;
    assert_eq!(
        confirmed_release.body["message"],
        "Reservation already confirmed"
    );
    let tombstone = "7f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6";
    assert_eq!(
        app.stock("POST", &format!("/reservations/{tombstone}/release"), None)
            .await
            .body,
        json!({"reservationId": tombstone, "status": "RELEASED"})
    );
    let late = app.stock("POST", "/reservations", Some(json!({"reservationId": tombstone, "username": "a", "lines": [{"productId": 1, "quantity": 1}]}))).await;
    assert_eq!(
        late.body,
        json!({"message": "Reservation already released"})
    );
    let adjustment = json!({"productId": 1, "delta": -3, "reason": "Damaged", "requestId": tombstone, "actor": "admin"});
    let adjusted = app
        .stock("POST", "/adjustments", Some(adjustment.clone()))
        .await;
    assert_eq!(
        (
            adjusted.status,
            adjusted.body["quantityAfter"].clone(),
            adjusted.body["ledgerVersion"].clone()
        ),
        (201, json!(5), json!(3))
    );
    assert_eq!(
        app.stock("POST", "/adjustments", Some(adjustment))
            .await
            .body["id"],
        adjusted.body["id"]
    );
    let movements = app
        .stock("GET", "/movements?productId=1&size=2", None)
        .await;
    assert_eq!(movements.body["totalElements"], 3);
    assert_eq!(movements.body["content"][0]["type"], "ADMIN_ADJUSTMENT");
    assert_eq!(
        movements.body["content"][1]["orderId"], 5,
        "confirm sets the order on the deduction"
    );
    assert_eq!(app.stock("DELETE", "/items/1", None).await.status, 204);
    assert_eq!(
        app.stock("GET", "/items/1", None).await.body,
        json!({"message": "Product not found"})
    );
}

#[tokio::test]
async fn the_import_keeps_movement_ids_and_levels_and_restores_reach_the_backend() {
    let app = app!();
    sqlx::query("DELETE FROM stock_items")
        .execute(&app.state.pool)
        .await
        .unwrap();
    app.backend.lock().unwrap().export.push(json!({"productId": 501, "quantity": 7, "movements": [
        {"id": 41, "orderId": null, "type": "INITIAL_STOCK", "delta": 10, "quantityAfter": 10, "actor": "admin", "reason": "Initial stock", "requestId": null, "createdAt": "2026-11-01T09:15:30.123456"},
        {"id": 42, "orderId": null, "type": "ADMIN_ADJUSTMENT", "delta": -3, "quantityAfter": 7, "actor": "admin", "reason": "Damaged", "requestId": "6f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6", "createdAt": "2026-11-02T10:00:00"}]}));
    assert_eq!(stock::jobs::import_ledger(&app.state).await.unwrap(), 1);
    let movements = app.stock("GET", "/movements?productId=501", None).await;
    assert_eq!(
        movements.body["content"][1]["createdAt"],
        "2026-11-01T09:15:30.123456"
    );
    app.backend.lock().unwrap().events.push(json!({"sequence": 1, "id": "3c9a1f6e-2b7d-4e8a-9f10-6d5e4c3b2a19", "type": "stock.restore-requested",
        "orderId": 999, "data": {"orderId": 999, "actor": "smoke", "lines": [{"productId": 501, "quantity": 1}]}}));
    events::poll(&app.state).await.unwrap();
    let adjusted = app.stock("POST", "/adjustments", Some(json!({"productId": 501, "delta": 1, "reason": "x", "requestId": "1f0f8f8e-1b2c-4d5e-8f90-a1b2c3d4e5f6", "actor": "a"}))).await;
    // 43 is the feed restore; new movements continue after the imported ids.
    assert_eq!(adjusted.body["id"], 44);
    assert_eq!(adjusted.body["quantityAfter"], 9);
    stock::jobs::dispatch_levels(&app.state).await.unwrap();
    let levels = app.backend.lock().unwrap().levels.clone();
    assert_eq!(
        levels.last().unwrap()["levels"],
        json!([{"productId": 501, "quantity": 9, "ledgerVersion": 3}])
    );
    assert_eq!(
        app.sql_i64("SELECT count(*) FROM stock_level_outbox").await,
        0
    );
}

#[tokio::test]
async fn the_reaper_releases_or_confirms_expired_reservations() {
    let app = app!();
    app.stock(
        "PUT",
        "/items/1",
        Some(json!({"initialQuantity": 5, "actor": "admin"})),
    )
    .await;
    let orphan = "11111111-1b2c-4d5e-8f90-a1b2c3d4e5f6";
    let saved = "22222222-1b2c-4d5e-8f90-a1b2c3d4e5f6";
    for id in [orphan, saved] {
        app.stock("POST", "/reservations", Some(json!({"reservationId": id, "username": "u", "lines": [{"productId": 1, "quantity": 1}]}))).await;
    }
    app.backend
        .lock()
        .unwrap()
        .reservation_orders
        .insert(saved.to_owned(), 77);
    assert_eq!(
        stock::jobs::reap(&app.state).await.unwrap(),
        0,
        "not expired yet"
    );
    app.clock.advance(Duration::from_secs(121));
    app.backend.lock().unwrap().down = true;
    assert_eq!(
        stock::jobs::reap(&app.state).await.unwrap(),
        0,
        "the run stops while the backend is down"
    );
    app.backend.lock().unwrap().down = false;
    assert_eq!(stock::jobs::reap(&app.state).await.unwrap(), 1);
    assert_eq!(app.stock("GET", "/items/1", None).await.body["quantity"], 4);
    let status: String =
        sqlx::query_scalar("SELECT status FROM stock_reservations WHERE reservation_id = $1::uuid")
            .bind(saved)
            .fetch_one(&app.state.pool)
            .await
            .unwrap();
    assert_eq!(status, "CONFIRMED");
}

#[tokio::test]
async fn notifications_the_backend_did_not_accept_are_retried_with_their_request_id() {
    let app = app!();
    app.paid_order(14, "client", &[(1, 1)]);
    deliver_order(&app, 14).await;
    app.backend.lock().unwrap().down = true;
    notifications::dispatch_due(&app.state).await.unwrap();
    assert_eq!(
        app.sql_i64("SELECT count(*) FROM notification_outbox WHERE attempts = 1")
            .await,
        2
    );
    app.backend.lock().unwrap().down = false;
    assert_eq!(
        notifications::dispatch_due(&app.state).await.unwrap(),
        0,
        "backed off"
    );
    app.clock.advance(Duration::from_secs(31));
    assert_eq!(notifications::dispatch_due(&app.state).await.unwrap(), 2);
    let metrics = app.call("GET", "/actuator/prometheus", None, None).await;
    assert!(
        metrics
            .body
            .as_str()
            .unwrap()
            .contains("\nwarehouse_outbox_pending 0.0\n")
    );
}

#[tokio::test]
async fn eight_orders_are_fulfilled_concurrently_on_three_connections() {
    let app = app!();
    for order in 100..108 {
        app.paid_order(order, "client", &[(2, 1), (1, 1)]);
    }
    let mut tasks = Vec::new();
    for order in 100..108 {
        let base = app.base.clone();
        let http = app.http.clone();
        tasks.push(tokio::spawn(async move {
            let auth = format!("Bearer {}", operator());
            let created: Value = http
                .post(format!("{base}/api/v1/warehouse/shipments"))
                .header("Authorization", &auth)
                .json(&json!({"orderId": order}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let parcels: Value = http
                .get(format!("{base}/api/v1/orders/{order}/shipments"))
                .header("Authorization", format!("Bearer {}", admin()))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(parcels.as_array().map(Vec::len), Some(2), "{created}");
            for parcel in parcels.as_array().unwrap() {
                let id = &parcel["id"];
                for (step, body) in [
                    ("pick", json!({})),
                    ("pack", json!({"weightKg": 1})),
                    (
                        "ship",
                        json!({"carrier": "DHL", "trackingNumber": "1234567890"}),
                    ),
                ] {
                    let status = http
                        .post(format!("{base}/api/v1/warehouse/shipments/{id}/{step}"))
                        .header("Authorization", &auth)
                        .json(&body)
                        .send()
                        .await
                        .unwrap()
                        .status();
                    assert_eq!(status, 200, "{step} of {id}");
                }
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    for order in 100..108 {
        assert_eq!(app.fulfilment_of(order), "SHIPPED");
    }
}

#[tokio::test]
async fn slow_backend_calls_hold_no_connection_and_the_stock_api_stays_available() {
    let app = app!();
    assert_eq!(
        app.stock(
            "PUT",
            "/items/3",
            Some(json!({"initialQuantity": 50, "actor": "admin"}))
        )
        .await
        .status,
        201
    );
    let mut parcels = Vec::new();
    for order in 200..205 {
        app.paid_order(order, "client", &[(3, 1)]);
        parcels.push(release(&app, order).await["id"].as_i64().unwrap());
    }
    // Five picks wait on the backend for 5 s each; the pool has three connections.
    app.backend.lock().unwrap().fulfilment_delay = Duration::from_secs(5);
    let mut picks = Vec::new();
    for id in parcels {
        let base = app.base.clone();
        let http = app.http.clone();
        picks.push(tokio::spawn(async move {
            http.post(format!("{base}/api/v1/warehouse/shipments/{id}/pick"))
                .header("Authorization", format!("Bearer {}", operator()))
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let started = std::time::Instant::now();
    let reservation = app
        .stock(
            "POST",
            "/reservations",
            Some(
                json!({"reservationId": uuid::Uuid::new_v4(), "username": "client",
                        "lines": [{"productId": 3, "quantity": 1}]}),
            ),
        )
        .await;
    let elapsed = started.elapsed();
    assert_eq!(reservation.status, 201, "{}", reservation.body);
    assert!(
        elapsed < Duration::from_secs(2),
        "the checkout reservation waited {elapsed:?} for a connection"
    );
    assert_eq!(
        app.sql_i64("SELECT count(*) FROM shipments WHERE status = 'PICKED'")
            .await,
        0,
        "nothing is persisted before the backend answers"
    );
    for pick in picks {
        assert_eq!(pick.await.unwrap(), 200);
    }
    for order in 200..205 {
        assert_eq!(app.fulfilment_of(order), "PICKED");
    }
    assert_eq!(app.state.order_guards.live(), 0);
}

#[tokio::test]
async fn http_metrics_label_custom_methods_as_other_and_unmatched_paths_by_pattern() {
    let app = app!();
    for method in ["FOO1", "FOO2", "BREW"] {
        app.call(method, "/actuator/health", None, None).await;
        app.call(method, &format!("/no/such/path/{method}"), None, None)
            .await;
    }
    let scrape = app.call("GET", "/actuator/prometheus", None, None).await;
    let body = scrape.body.as_str().unwrap();
    assert!(body.contains("method=\"OTHER\""), "{body}");
    for raw in ["FOO1", "FOO2", "BREW", "/no/such/path"] {
        assert!(!body.contains(raw), "{raw} leaked into a label: {body}");
    }
}

#[tokio::test]
async fn lists_filter_by_a_bound_status() {
    let app = app!();
    app.paid_order(300, "client", &[(3, 1)]);
    app.paid_order(301, "client", &[(3, 1)]);
    let first = release(&app, 300).await["id"].as_i64().unwrap();
    release(&app, 301).await;
    let picked = app
        .post(
            &format!("/api/v1/warehouse/shipments/{first}/pick"),
            &operator(),
            json!({}),
        )
        .await;
    assert_eq!(picked.status, 200, "{}", picked.body);
    for (status, expected) in [("PICKED", 1), ("AWAITING_PICK", 1), ("SHIPPED", 0)] {
        let page = app
            .get(
                &format!("/api/v1/warehouse/shipments?status={status}"),
                &operator(),
            )
            .await;
        assert_eq!(page.status, 200, "{}", page.body);
        assert_eq!(page.body["totalElements"], expected, "{status}");
        assert_eq!(page.body["content"].as_array().unwrap().len(), expected);
    }
    assert_eq!(
        app.get("/api/v1/warehouse/shipments", &operator())
            .await
            .body["totalElements"],
        2
    );
    let drafts = app
        .get("/api/v1/admin/purchase-orders?status=DRAFT", &admin())
        .await;
    assert_eq!(
        (drafts.status, drafts.body["totalElements"].clone()),
        (200, json!(0))
    );
}
