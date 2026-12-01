//! `/actuator/prometheus`: the outbox and ledger meters plus the HTTP server timer, in the
//! Prometheus text format. Metric names, labels and help texts are what the stack's dashboards
//! and alerts query, so they stay as they are.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::{MatchedPath, Request, State};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::Response;

use crate::AppState;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct HttpKey {
    method: String,
    uri: String,
    status: u16,
}

#[derive(Debug, Default, Clone, Copy)]
struct HttpStat {
    count: u64,
    sum: f64,
    max: f64,
}

pub struct Metrics {
    started: SystemTime,
    started_at: Instant,
    outbox_failed: AtomicU64,
    reaped: AtomicU64,
    http: Mutex<BTreeMap<HttpKey, HttpStat>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            started: SystemTime::now(),
            started_at: Instant::now(),
            outbox_failed: AtomicU64::new(0),
            reaped: AtomicU64::new(0),
            http: Mutex::new(BTreeMap::new()),
        }
    }
}

/// Every value is printed as a double with at least one fraction digit (`0.0`, `3.0`, `0.25`).
fn double(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{value:.1}")
    } else {
        format!("{value}")
    }
}

#[expect(clippy::cast_precision_loss, reason = "counters stay far below 2^52")]
fn count(value: u64) -> f64 {
    value as f64
}

impl Metrics {
    /// One notification row given up (final rejection or tenth failed attempt).
    pub fn outbox_given_up(&self) {
        self.outbox_failed.fetch_add(1, Ordering::Relaxed);
    }

    /// One unconfirmed reservation released by the reaper.
    pub fn reservation_reaped(&self) {
        self.reaped.fetch_add(1, Ordering::Relaxed);
    }

    fn record(&self, method: &str, uri: String, status: u16, elapsed: Duration) {
        if let Ok(mut http) = self.http.lock() {
            let stat = http
                .entry(HttpKey {
                    method: method.to_owned(),
                    uri,
                    status,
                })
                .or_default();
            let seconds = elapsed.as_secs_f64();
            stat.count += 1;
            stat.sum += seconds;
            stat.max = stat.max.max(seconds);
        }
    }

    /// The scrape body; `outbox_pending` and `levels_pending` are counted per scrape.
    #[must_use]
    pub fn render(&self, outbox_pending: f64, levels_pending: f64) -> String {
        let mut out = String::new();
        let mut gauge = |name: &str, help: &str, kind: &str, value: f64| {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} {kind}");
            let _ = writeln!(out, "{name} {}", double(value));
        };
        let uptime = self.started_at.elapsed().as_secs_f64();
        let start = self
            .started
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        gauge(
            "process_start_time_seconds",
            "Start time of the process since unix epoch.",
            "gauge",
            start,
        );
        gauge(
            "process_uptime_seconds",
            "The uptime of the Java virtual machine",
            "gauge",
            uptime,
        );
        gauge(
            "stock_outbox_pending",
            "Stock levels waiting to be pushed to the backend projection",
            "gauge",
            levels_pending,
        );
        gauge(
            "stock_reservations_reaped_total",
            "Stock reservations released because the backend never confirmed them",
            "counter",
            count(self.reaped.load(Ordering::Relaxed)),
        );
        gauge(
            "warehouse_outbox_failed_total",
            "Notification outbox rows given up (final rejection or attempts exhausted)",
            "counter",
            count(self.outbox_failed.load(Ordering::Relaxed)),
        );
        gauge(
            "warehouse_outbox_pending",
            "Notification outbox rows not sent yet and still retried",
            "gauge",
            outbox_pending,
        );
        let http = self.http.lock().map_or_default(|h| h.clone());
        if !http.is_empty() {
            let labels = |key: &HttpKey| {
                let outcome = match key.status {
                    100..=199 => "INFORMATIONAL",
                    200..=299 => "SUCCESS",
                    300..=399 => "REDIRECTION",
                    400..=499 => "CLIENT_ERROR",
                    _ => "SERVER_ERROR",
                };
                format!(
                    "error=\"none\",exception=\"none\",method=\"{}\",outcome=\"{outcome}\",status=\"{}\",uri=\"{}\"",
                    key.method, key.status, key.uri
                )
            };
            let _ = writeln!(out, "# HELP http_server_requests_seconds ");
            let _ = writeln!(out, "# TYPE http_server_requests_seconds summary");
            for (key, stat) in &http {
                let _ = writeln!(
                    out,
                    "http_server_requests_seconds_count{{{}}} {}",
                    labels(key),
                    stat.count
                );
                let _ = writeln!(
                    out,
                    "http_server_requests_seconds_sum{{{}}} {}",
                    labels(key),
                    stat.sum
                );
            }
            let _ = writeln!(out, "# HELP http_server_requests_seconds_max ");
            let _ = writeln!(out, "# TYPE http_server_requests_seconds_max gauge");
            for (key, stat) in &http {
                let _ = writeln!(
                    out,
                    "http_server_requests_seconds_max{{{}}} {}",
                    labels(key),
                    stat.max
                );
            }
        }
        out
    }
}

/// The route template a request matched, copied into the response by [`remember_route`].
#[derive(Debug, Clone)]
pub struct Route(pub String);

/// Route layer: copies the matched route template into the response extensions, where the
/// outer middleware (metrics, server span name) can read it.
pub async fn remember_route(request: Request, next: Next) -> Response {
    let matched = request
        .extensions()
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_owned());
    let mut response = next.run(request).await;
    if let Some(matched) = matched {
        response.extensions_mut().insert(Route(matched));
    }
    response
}

/// The `method` label: a standard method, or `OTHER` (any token is a valid method, so the raw
/// value would let unauthenticated clients create label values without bound).
#[must_use]
pub fn method_label(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        Method::TRACE => "TRACE",
        Method::CONNECT => "CONNECT",
        _ => "OTHER",
    }
}

/// Times every request under its route template (`/api/v1/warehouse/shipments/{id}`); requests
/// that matched no route are counted under `/**` (404) or `UNKNOWN`, never under their path.
pub async fn track(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let method = method_label(request.method());
    let started = Instant::now();
    let response = next.run(request).await;
    let status = response.status().as_u16();
    let matched = response
        .extensions()
        .get::<Route>()
        .map(|route| route.0.clone());
    let uri = match matched {
        // Health groups and components share one pattern.
        Some(path) if path.starts_with("/actuator/health/") => "/actuator/health/**".to_owned(),
        Some(path) => path,
        None if status == 404 => "/**".to_owned(),
        None => "UNKNOWN".to_owned(),
    };
    state.metrics.record(method, uri, status, started.elapsed());
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_standard_methods_share_one_label() {
        assert_eq!(method_label(&Method::GET), "GET");
        assert_eq!(method_label(&Method::DELETE), "DELETE");
        for custom in ["FOO", "X-RANDOM-1", "get"] {
            assert_eq!(
                method_label(&Method::from_bytes(custom.as_bytes()).unwrap()),
                "OTHER"
            );
        }
    }

    #[test]
    fn values_print_as_doubles() {
        assert_eq!(double(0.0), "0.0");
        assert_eq!(double(3.0), "3.0");
        assert_eq!(double(0.25), "0.25");
    }

    #[test]
    fn the_scrape_lists_the_outbox_and_ledger_meters() {
        let metrics = Metrics::default();
        metrics.outbox_given_up();
        metrics.reservation_reaped();
        metrics.record(
            "GET",
            "/actuator/health".into(),
            200,
            Duration::from_millis(5),
        );
        let body = metrics.render(2.0, 0.0);
        assert!(body.contains("\nwarehouse_outbox_pending 2.0\n"));
        assert!(body.contains("\nwarehouse_outbox_failed_total 1.0\n"));
        assert!(body.contains("\nstock_outbox_pending 0.0\n"));
        assert!(body.contains("\nstock_reservations_reaped_total 1.0\n"));
        assert!(body.contains("uri=\"/actuator/health\"} 1\n"));
    }

    #[test]
    fn more_doubles() {
        assert_eq!(double(-2.0), "-2.0");
        assert_eq!(double(1.5), "1.5");
        assert_eq!(double(1_700_000_000.0), "1700000000.0");
    }

    #[test]
    fn repeated_requests_accumulate_count_sum_and_max_per_route_and_status() {
        let metrics = Metrics::default();
        let uri = "/api/v1/warehouse/shipments/{id}";
        metrics.record("GET", uri.into(), 200, Duration::from_millis(250));
        metrics.record("GET", uri.into(), 200, Duration::from_millis(500));
        metrics.record("GET", uri.into(), 404, Duration::from_millis(1));
        metrics.record("POST", "/**".into(), 503, Duration::from_millis(1));
        let body = metrics.render(0.0, 0.0);
        let labels = |method: &str, outcome: &str, status: u16, uri: &str| {
            format!(
                "error=\"none\",exception=\"none\",method=\"{method}\",outcome=\"{outcome}\",status=\"{status}\",uri=\"{uri}\""
            )
        };
        let ok = labels("GET", "SUCCESS", 200, uri);
        assert!(body.contains(&format!("http_server_requests_seconds_count{{{ok}}} 2\n")));
        assert!(body.contains(&format!("http_server_requests_seconds_sum{{{ok}}} 0.75\n")));
        assert!(body.contains(&format!("http_server_requests_seconds_max{{{ok}}} 0.5\n")));
        let missing = labels("GET", "CLIENT_ERROR", 404, uri);
        assert!(body.contains(&format!(
            "http_server_requests_seconds_count{{{missing}}} 1\n"
        )));
        let down = labels("POST", "SERVER_ERROR", 503, "/**");
        assert!(body.contains(&format!("http_server_requests_seconds_count{{{down}}} 1\n")));
        assert!(body.contains("# TYPE http_server_requests_seconds summary\n"));
    }

    #[test]
    fn a_scrape_without_requests_has_no_http_timer() {
        let body = Metrics::default().render(0.0, 3.0);
        assert!(!body.contains("http_server_requests_seconds"));
        assert!(body.contains("\nstock_outbox_pending 3.0\n"));
        assert!(body.contains("# TYPE warehouse_outbox_failed_total counter\n"));
        assert!(body.starts_with("# HELP process_start_time_seconds "));
    }

    #[test]
    fn every_standard_method_has_its_own_label() {
        for method in [
            Method::GET,
            Method::HEAD,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
            Method::TRACE,
            Method::CONNECT,
        ] {
            assert_eq!(method_label(&method), method.as_str());
        }
    }
}
