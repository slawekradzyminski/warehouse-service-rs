//! Test harness: a disposable PostgreSQL (one Docker container per test process, one database
//! per test), an in-process fake of the backend's internal API and the service's router on a
//! random port. Scheduled jobs do not run; tests drive them explicitly, as the Java flow
//! tests do.

#![allow(dead_code)] // every test binary uses a different part of the harness

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};
use warehouse_service_rs::clock::Clock;
use warehouse_service_rs::config::Config;
use warehouse_service_rs::{AppState, db, routes};

pub const BACKEND_TOKEN: &str = "test-backend-service-token";
const KEY: &str = include_str!("../fixtures/test-signing-key.pem");
const OTHER_KEY: &str = include_str!("../fixtures/other-key.pem");
/// The base64url modulus of `test-signing-key.pem` (`openssl rsa -noout -modulus`), as the JWKS serves it.
const MODULUS: &str = include_str!("../fixtures/test-signing-key.n");
pub const KID: &str = "test-key";

/// The production PostgreSQL image (as pinned in the stack's Compose files).
const POSTGRES_IMAGE: &str = "postgres:16.14-bookworm@sha256:92620daddcd947f8d5ab5ba66e848702fe443d87fed30c4cea8e389fd78dfc55";

/// Where the test databases are created.
pub struct Database {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

/// The test PostgreSQL, set up on first use; `None` without Docker.
///
/// 1. `TEST_DATABASE_URL` (`postgres://user:password@host:port`), or the older
///    `WAREHOUSE_TEST_POSTGRES_PORT` (a `postgres`/`postgres` server on 127.0.0.1).
/// 2. Otherwise a disposable container of [`POSTGRES_IMAGE`] on a random local port, named
///    after this test process and removed (`--rm` plus a stop) as soon as the process exits.
fn database() -> Option<&'static Database> {
    static DATABASE: OnceLock<Option<Database>> = OnceLock::new();
    DATABASE
        .get_or_init(|| {
            if let Ok(url) = std::env::var("TEST_DATABASE_URL") {
                return Some(parse_database_url(&url));
            }
            if let Ok(port) = std::env::var("WAREHOUSE_TEST_POSTGRES_PORT") {
                return Some(Database {
                    host: "127.0.0.1".into(),
                    port: port.trim().parse().expect("WAREHOUSE_TEST_POSTGRES_PORT"),
                    user: "postgres".into(),
                    password: "postgres".into(),
                });
            }
            start_container()
        })
        .as_ref()
}

fn parse_database_url(url: &str) -> Database {
    let rest = url
        .trim_start_matches("postgres://")
        .trim_start_matches("postgresql://");
    let (credentials, location) = rest
        .split_once('@')
        .expect("TEST_DATABASE_URL: postgres://user:password@host:port");
    let (user, password) = credentials.split_once(':').unwrap_or((credentials, ""));
    let location = location.split(['/', '?']).next().unwrap_or(location);
    let (host, port) = location.split_once(':').unwrap_or((location, "5432"));
    Database {
        host: host.into(),
        port: port.parse().expect("TEST_DATABASE_URL port"),
        user: user.into(),
        password: password.into(),
    }
}

fn start_container() -> Option<Database> {
    let name = format!("warehouse-rs-test-{}", std::process::id());
    let started = Command::new("docker")
        .args(["run", "-d", "--rm", "--name", &name])
        .args(["--tmpfs", "/var/lib/postgresql/data"])
        .args(["-e", "POSTGRES_PASSWORD=postgres", "-p", "127.0.0.1::5432"])
        .arg(POSTGRES_IMAGE)
        .args(["-c", "max_connections=400", "-c", "fsync=off"])
        .output()
        .ok()?;
    if !started.status.success() {
        eprintln!(
            "cannot start test Postgres: {}",
            String::from_utf8_lossy(&started.stderr)
        );
        return None;
    }
    // Stops (and so, with --rm, removes) the container once this process is gone, however the
    // tests end.
    let _ = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "while kill -0 {} 2>/dev/null; do sleep 1; done; docker stop -t 1 {name} >/dev/null 2>&1",
            std::process::id()
        ))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
    for _ in 0..60 {
        let ready = Command::new("docker")
            .args([
                "exec",
                &name,
                "pg_isready",
                "-U",
                "postgres",
                "-h",
                "127.0.0.1",
            ])
            .output()
            .ok()?;
        if ready.status.success() {
            break;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    let mapped = Command::new("docker")
        .args(["port", &name, "5432/tcp"])
        .output()
        .ok()?;
    let port = String::from_utf8_lossy(&mapped.stdout)
        .lines()
        .next()?
        .rsplit(':')
        .next()?
        .trim()
        .parse()
        .ok()?;
    Some(Database {
        host: "127.0.0.1".into(),
        port,
        user: "postgres".into(),
        password: "postgres".into(),
    })
}

/// Without Docker the integration tests are skipped, loudly: the message goes straight to
/// stderr (not through the captured `eprintln!`). With `CI` (or the older
/// `WAREHOUSE_TESTS_REQUIRE_DB`) set, a missing database fails the test instead.
fn skip_without_database() {
    use std::io::Write as _;
    let required = ["CI", "WAREHOUSE_TESTS_REQUIRE_DB"]
        .iter()
        .any(|name| std::env::var(name).is_ok_and(|value| !value.is_empty() && value != "false"));
    assert!(
        !required,
        "Docker is required for the integration tests on CI: cannot start {POSTGRES_IMAGE} (set TEST_DATABASE_URL to use another server)"
    );
    let _ = writeln!(
        std::io::stderr(),
        "SKIPPED {}: Docker (or TEST_DATABASE_URL) is needed for the integration tests",
        std::thread::current().name().unwrap_or("integration test")
    );
}

/// The backend as the warehouse sees it: products, orders and everything the warehouse sent.
#[derive(Default)]
pub struct Backend {
    pub products: BTreeMap<i64, Value>,
    pub orders: BTreeMap<i64, Value>,
    pub fulfilment_calls: Vec<(i64, String)>,
    pub notifications: Vec<Value>,
    pub refunds: Vec<(i64, Value)>,
    pub levels: Vec<Value>,
    pub events: Vec<Value>,
    pub export: Vec<Value>,
    pub reservation_orders: HashMap<String, i64>,
    pub request_ids: Vec<String>,
    /// While set, every call answers 503.
    pub down: bool,
    /// Fulfilment updates answer 409 for these orders (the customer cancelled meanwhile).
    pub refuse_fulfilment: Vec<i64>,
    /// How long a fulfilment update takes to answer (a slow backend).
    pub fulfilment_delay: Duration,
}

pub type Shared = Arc<Mutex<Backend>>;

fn unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(json!({"message": "down"})),
    )
        .into_response()
}

fn order_not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        axum::Json(json!({"message": "Order not found"})),
    )
        .into_response()
}

const FORWARD: [&str; 6] = [
    "NONE",
    "AWAITING_PICK",
    "PICKED",
    "PACKED",
    "SHIPPED",
    "DELIVERED",
];

#[expect(
    clippy::too_many_lines,
    reason = "one route per endpoint of the backend's internal API"
)]
fn backend_router(shared: Shared) -> Router {
    fn guard(state: &Shared, headers: &axum::http::HeaderMap) -> Option<Response> {
        let mut backend = state.lock().unwrap();
        if let Some(id) = headers.get("x-request-id").and_then(|v| v.to_str().ok()) {
            backend.request_ids.push(id.to_owned());
        }
        if headers.get("x-service-token").and_then(|v| v.to_str().ok())
            != Some("local-warehouse-token")
        {
            return Some(StatusCode::UNAUTHORIZED.into_response());
        }
        backend.down.then(unavailable)
    }
    Router::new()
        .route("/internal/v1/jwks.json", get(|| async {
            axum::Json(json!({"keys": [{"kty": "RSA", "use": "sig", "alg": "RS256", "kid": KID, "n": MODULUS.trim(), "e": "AQAB"}]}))
        }))
        .route("/internal/v1/orders", get(|State(s): State<Shared>, headers: axum::http::HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            let backend = s.lock().unwrap();
            if let Some(ids) = q.get("ids") {
                let wanted: Vec<i64> = ids.split(',').filter_map(|i| i.parse().ok()).collect();
                let list: Vec<&Value> = backend.orders.values().filter(|o| wanted.contains(&o["id"].as_i64().unwrap())).collect();
                return axum::Json(json!(list)).into_response();
            }
            let fulfilment = q.get("fulfilment").cloned().unwrap_or_default();
            let content: Vec<&Value> = backend.orders.values()
                .filter(|o| o["status"] == "PAID" && o["fulfilmentState"] == fulfilment.as_str()).collect();
            axum::Json(json!({"content": content, "pageNumber": 0, "pageSize": 20, "totalElements": content.len(), "totalPages": 1})).into_response()
        }))
        .route("/internal/v1/orders/{id}", get(|State(s): State<Shared>, headers: axum::http::HeaderMap, Path(id): Path<i64>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            s.lock().unwrap().orders.get(&id).cloned().map_or_else(order_not_found, |o| axum::Json(o).into_response())
        }))
        .route("/internal/v1/orders/{id}/fulfilment", put(|State(s): State<Shared>, headers: axum::http::HeaderMap, Path(id): Path<i64>, axum::Json(body): axum::Json<Value>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            let delay = s.lock().unwrap().fulfilment_delay;
            tokio::time::sleep(delay).await;
            let mut backend = s.lock().unwrap();
            let state = body["state"].as_str().unwrap_or("").to_owned();
            backend.fulfilment_calls.push((id, state.clone()));
            let refused = backend.refuse_fulfilment.contains(&id);
            let Some(order) = backend.orders.get_mut(&id) else { return order_not_found() };
            let current = order["fulfilmentState"].as_str().unwrap_or("NONE").to_owned();
            let from = FORWARD.iter().position(|s| *s == current);
            let to = FORWARD.iter().position(|s| *s == state);
            let repeat = current == state && state == "AWAITING_PICK";
            let forward = matches!((from, to), (Some(f), Some(t)) if t == f + 1);
            if refused || current == "CANCELLED" || !(forward || repeat) {
                return (StatusCode::CONFLICT, axum::Json(json!({"message": format!("Cannot move order from {current} to {state}")}))).into_response();
            }
            order["fulfilmentState"] = json!(state);
            if state == "SHIPPED" { order["status"] = json!("SHIPPED"); }
            if state == "DELIVERED" { order["status"] = json!("DELIVERED"); }
            axum::Json(order.clone()).into_response()
        }))
        .route("/internal/v1/orders/{id}/warehouse-cancel", post(|State(s): State<Shared>, headers: axum::http::HeaderMap, Path(id): Path<i64>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            let mut backend = s.lock().unwrap();
            let Some(order) = backend.orders.get_mut(&id) else { return order_not_found() };
            if order["fulfilmentState"] == "CANCELLED" {
                return (StatusCode::CONFLICT, axum::Json(json!({"message": "Order is already cancelled"}))).into_response();
            }
            order["fulfilmentState"] = json!("CANCELLED");
            order["status"] = json!("CANCELLED");
            axum::Json(order.clone()).into_response()
        }))
        .route("/internal/v1/orders/{id}/refunds", post(|State(s): State<Shared>, headers: axum::http::HeaderMap, Path(id): Path<i64>, axum::Json(body): axum::Json<Value>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            let mut backend = s.lock().unwrap();
            backend.refunds.push((id, body));
            backend.orders.get(&id).cloned().map_or_else(order_not_found, |o| axum::Json(o).into_response())
        }))
        .route("/internal/v1/orders/by-reservation/{id}", get(|State(s): State<Shared>, headers: axum::http::HeaderMap, Path(id): Path<String>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            s.lock().unwrap().reservation_orders.get(&id).map_or_else(order_not_found, |o| axum::Json(json!({"orderId": o})).into_response())
        }))
        .route("/internal/v1/products", get(|State(s): State<Shared>, headers: axum::http::HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            let backend = s.lock().unwrap();
            let wanted: Option<Vec<i64>> = q.get("ids").map(|ids| ids.split(',').filter_map(|i| i.parse().ok()).collect());
            let list: Vec<&Value> = backend.products.iter().filter(|(id, _)| wanted.as_ref().is_none_or(|w| w.contains(id))).map(|(_, p)| p).collect();
            axum::Json(json!(list)).into_response()
        }))
        .route("/internal/v1/notifications", post(|State(s): State<Shared>, headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            s.lock().unwrap().notifications.push(body);
            StatusCode::ACCEPTED.into_response()
        }))
        .route("/internal/v1/inventory/levels", post(|State(s): State<Shared>, headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            s.lock().unwrap().levels.push(body);
            axum::Json(json!({"applied": 1, "ignored": 0})).into_response()
        }))
        .route("/internal/v1/inventory/export", get(|State(s): State<Shared>, headers: axum::http::HeaderMap| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            axum::Json(json!({"items": s.lock().unwrap().export, "nextAfterProductId": null})).into_response()
        }))
        .route("/internal/v1/events", get(|State(s): State<Shared>, headers: axum::http::HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
            if let Some(r) = guard(&s, &headers) { return r; }
            let after: i64 = q.get("after").and_then(|a| a.parse().ok()).unwrap_or(0);
            let backend = s.lock().unwrap();
            let events: Vec<&Value> = backend.events.iter().filter(|e| e["sequence"].as_i64().unwrap() > after).collect();
            let next = events.last().map_or(after, |e| e["sequence"].as_i64().unwrap());
            axum::Json(json!({"events": events, "nextCursor": next, "hasMore": false})).into_response()
        }))
        .with_state(shared)
}

pub struct TestApp {
    pub state: AppState,
    pub backend: Shared,
    pub clock: Arc<Clock>,
    pub base: String,
    pub http: reqwest::Client,
}

pub struct Reply {
    pub status: u16,
    pub body: Value,
    pub headers: reqwest::header::HeaderMap,
}

impl TestApp {
    /// A fresh database, a fake backend and the service; `None` (test skipped) without Docker.
    pub async fn start() -> Option<TestApp> {
        Self::start_with(&[]).await
    }

    pub async fn start_with(extra: &[(&str, &str)]) -> Option<TestApp> {
        let Some(server) = database() else {
            skip_without_database();
            return None;
        };
        let database = format!("t_{}", uuid::Uuid::new_v4().simple());
        let admin_options = sqlx::postgres::PgConnectOptions::new()
            .host(&server.host)
            .port(server.port)
            .username(&server.user)
            .password(&server.password)
            .database("postgres");
        let mut admin = None;
        for _ in 0..40 {
            match sqlx::PgPool::connect_with(admin_options.clone()).await {
                Ok(pool) => {
                    admin = Some(pool);
                    break;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
            }
        }
        let admin = admin.expect("test Postgres");
        // A generated test database name, not input.
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database}")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;

        let backend: Shared = Arc::new(Mutex::new(Backend::default()));
        seed(&backend);
        let backend_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_address: SocketAddr = backend_listener.local_addr().unwrap();
        tokio::spawn(axum::serve(backend_listener, backend_router(backend.clone())).into_future());

        let backend_url = format!("http://{backend_address}");
        let mut vars: HashMap<String, String> = [
            (
                "SPRING_DATASOURCE_URL",
                format!(
                    "jdbc:postgresql://{}:{}/{database}?currentSchema=warehouse",
                    server.host, server.port
                ),
            ),
            ("SPRING_DATASOURCE_USERNAME", server.user.clone()),
            ("SPRING_DATASOURCE_PASSWORD", server.password.clone()),
            ("BACKEND_BASE_URL", backend_url),
            ("BACKEND_SERVICE_TOKEN", BACKEND_TOKEN.to_owned()),
            ("WAREHOUSE_SEED_DEMO_DATA", "true".to_owned()),
            ("WAREHOUSE_CARRIER_STEP_INTERVAL", "PT2M".to_owned()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        for (key, value) in extra {
            vars.insert((*key).to_owned(), (*value).to_owned());
        }
        let config = Config::from_vars(&vars).unwrap();
        db::migrate(&config.database).await.unwrap();
        let pool = db::pool(&config.database);
        let clock = Arc::new(Clock::new());
        let state = AppState::new(config, pool, clock.clone());
        warehouse_service_rs::purchasing::seed_demo_data(&state)
            .await
            .unwrap();
        state.readiness.mark_ready();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, routes::router(state.clone())).into_future());
        Some(TestApp {
            state,
            backend,
            clock,
            base: format!("http://{address}"),
            http: reqwest::Client::new(),
        })
    }

    pub async fn call(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> Reply {
        let mut request = self
            .http
            .request(method.parse().unwrap(), format!("{}{path}", self.base));
        if let Some(token) = token {
            request = request.header("Authorization", format!("Bearer {token}"));
        }
        if let Some(body) = body {
            request = request
                .header("Content-Type", "application/json")
                .body(body.to_string());
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let text = response.text().await.unwrap();
        let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
        Reply {
            status,
            body,
            headers,
        }
    }

    pub async fn get(&self, path: &str, token: &str) -> Reply {
        self.call("GET", path, Some(token), None).await
    }

    pub async fn post(&self, path: &str, token: &str, body: Value) -> Reply {
        self.call("POST", path, Some(token), Some(body)).await
    }

    pub async fn stock(&self, method: &str, path: &str, body: Option<Value>) -> Reply {
        self.call(
            method,
            &format!("/internal/v1/stock{path}"),
            Some(BACKEND_TOKEN),
            body,
        )
        .await
    }

    /// Adds a PAID order of `username` with `(product id, quantity)` lines.
    pub fn paid_order(&self, id: i64, username: &str, lines: &[(i64, i32)]) {
        let mut backend = self.backend.lock().unwrap();
        let items: Vec<Value> = lines.iter().map(|(product, quantity)| {
            let p = backend.products[product].clone();
            json!({"id": product * 10, "productId": product, "productName": p["name"], "category": p["category"],
                   "quantity": quantity, "unitPrice": p["price"]})
        }).collect();
        let total: f64 = lines
            .iter()
            .map(|(p, q)| backend.products[p]["price"].as_f64().unwrap() * f64::from(*q))
            .sum();
        let updated = (chrono::Utc::now().naive_utc() - chrono::TimeDelta::minutes(10))
            .format("%Y-%m-%dT%H:%M:%S")
            .to_string();
        backend.orders.insert(id, json!({
            "id": id, "username": username, "status": "PAID", "fulfilmentState": "NONE",
            "subtotalAmount": total, "discountAmount": 0, "totalAmount": total, "couponCode": null,
            "shippingAddress": {"street": "1 Main St", "city": "Krakow", "state": "MA", "zipCode": "30-001", "country": "Poland"},
            "items": items, "createdAt": updated, "updatedAt": updated
        }));
    }

    pub fn fulfilment_of(&self, order: i64) -> String {
        self.backend.lock().unwrap().orders[&order]["fulfilmentState"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    pub fn set_order(&self, order: i64, field: &str, value: Value) {
        self.backend.lock().unwrap().orders.get_mut(&order).unwrap()[field] = value;
    }

    pub async fn sql_i64(&self, sql: &str) -> i64 {
        // Test-only: the tests' own literal SQL.
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
            .fetch_one(&self.state.pool)
            .await
            .unwrap()
    }
}

fn seed(backend: &Shared) {
    let mut backend = backend.lock().unwrap();
    for (id, name, category, price, stock) in [
        (1, "iPhone 13 Pro", "Electronics", 999.99, 10),
        (2, "Clean Code", "Books", 39.5, 2),
        (3, "Toaster", "Home & Kitchen", 25.0, 50),
    ] {
        backend.products.insert(id, json!({"id": id, "name": name, "category": category, "price": price, "stockQuantity": stock}));
    }
}

/// An RS256 access token the fake backend's JWKS verifies.
pub fn token(username: &str, roles: &[&str]) -> String {
    sign(KEY, KID, username, roles, true)
}

/// A token signed with another key under the same `kid`.
pub fn forged_token(username: &str, roles: &[&str]) -> String {
    sign(OTHER_KEY, KID, username, roles, true)
}

/// A correctly signed token without an `exp` claim (the backend always sets one).
pub fn token_without_expiry(username: &str, roles: &[&str]) -> String {
    sign(KEY, KID, username, roles, false)
}

fn encoding_key(pem: &str) -> EncodingKey {
    EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap()
}

fn sign(key: &str, kid: &str, username: &str, roles: &[&str], expires: bool) -> String {
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(kid.to_owned());
    let auth: Vec<Value> = roles.iter().map(|r| json!({"authority": r})).collect();
    let mut claims = json!({"sub": username, "auth": auth});
    if expires {
        claims["exp"] = json!(chrono::Utc::now().timestamp() + 600);
    }
    jsonwebtoken::encode(&header, &claims, &encoding_key(key)).unwrap()
}

pub fn admin() -> String {
    token("admin", &["ROLE_ADMIN"])
}

pub fn operator() -> String {
    token("warehouse", &["ROLE_WAREHOUSE"])
}

pub fn client(name: &str) -> String {
    token(name, &["ROLE_CLIENT"])
}
