//! Rust port of `warehouse-service`: shipments, returns (RMA), suppliers, purchase orders and
//! the stock ledger of the Awesome Testing stack. See `PORTING.md` for the contract.

pub mod actuator;
pub mod auth;
pub mod backend;
pub mod clock;
pub mod config;
pub mod correlation;
pub mod db;
pub mod domain;
pub mod dto;
pub mod error;
pub mod events;
pub mod extract;
pub mod fulfilment;
pub mod json;
pub mod logging;
pub mod metrics;
pub mod notifications;
pub mod nullable;
pub mod purchasing;
pub mod returns;
pub mod routes;
pub mod stock;
pub mod supervisor;
pub mod telemetry;
pub mod tracking;

use std::future::Future;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use tokio::sync::{Mutex, Notify};

use crate::auth::{KeyCache, ServiceToken};
use crate::backend::BackendClient;
use crate::clock::Clock;
use crate::config::{Config, Transport};
use crate::fulfilment::deferred::OrderGuards;
use crate::metrics::Metrics;
use crate::stock::ledger::Readiness;

/// Everything the handlers and jobs share.
pub struct Inner {
    pub config: Config,
    pub pool: PgPool,
    pub clock: Arc<Clock>,
    pub backend: BackendClient,
    pub keys: KeyCache,
    pub service_token: ServiceToken,
    pub readiness: Readiness,
    pub metrics: Metrics,
    pub notify_notifications: Notify,
    pub notify_levels: Notify,
    pub notification_lock: Mutex<()>,
    pub level_lock: Mutex<()>,
    pub reaper_lock: Mutex<()>,
    pub poll_lock: Mutex<()>,
    /// Serialises the writes to one order's parcels across their backend calls.
    pub order_guards: OrderGuards,
}

#[derive(Clone)]
pub struct AppState(Arc<Inner>);

impl Deref for AppState {
    type Target = Inner;

    fn deref(&self) -> &Inner {
        &self.0
    }
}

impl AppState {
    #[must_use]
    pub fn new(config: Config, pool: PgPool, clock: Arc<Clock>) -> Self {
        let backend = BackendClient::new(
            &config.backend_base_url,
            config.service_token.expose(),
            config.backend_connect_timeout,
            config.backend_read_timeout,
        );
        let keys = KeyCache::new(backend.clone(), config.jwks_refresh_interval);
        let service_token = ServiceToken::new(
            config
                .backend_service_token
                .as_ref()
                .map(crate::config::Secret::expose),
        );
        AppState(Arc::new(Inner {
            config,
            pool,
            clock,
            backend,
            keys,
            service_token,
            readiness: Readiness::default(),
            metrics: Metrics::default(),
            notify_notifications: Notify::new(),
            notify_levels: Notify::new(),
            notification_lock: Mutex::new(()),
            level_lock: Mutex::new(()),
            reaper_lock: Mutex::new(()),
            poll_lock: Mutex::new(()),
            order_guards: OrderGuards::default(),
        }))
    }

    /// Asks the notification dispatcher for a run after a commit (coalesced).
    pub fn trigger_notifications(&self) {
        self.notify_notifications.notify_one();
    }

    /// Asks the stock level dispatcher for a run after a commit (coalesced).
    pub fn trigger_levels(&self) {
        self.notify_levels.notify_one();
    }
}

/// Runs `job` every `interval` after an initial delay of one interval (a fixed delay between
/// the end of one run and the start of the next, like `@Scheduled(fixedDelay)`). A run that
/// panics is logged and the schedule goes on, as a failed `@Scheduled` run does.
fn every<F, Fut>(
    state: &AppState,
    name: &'static str,
    interval: Duration,
    span: Option<&'static str>,
    job: F,
) where
    F: Fn(AppState) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let state = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(interval).await;
            let scope = correlation::for_job(span);
            let ok =
                supervisor::catch(name, correlation::run(scope.clone(), job(state.clone()))).await;
            correlation::end_span(&scope, (!ok).then_some("panicked"));
        }
    });
}

/// Starts the dispatch tasks and every scheduled job the configuration enables, then the
/// stock ledger import and (with the broker transport) the broker consumers.
pub fn start_background(state: &AppState) {
    let config = &state.config;
    let dispatch = state.clone();
    supervisor::supervise("notification dispatch", move || {
        notifications::dispatch_loop(dispatch.clone())
    });
    let levels = state.clone();
    supervisor::supervise("stock level push", move || {
        stock::jobs::level_loop(levels.clone())
    });
    if config.events_enabled && config.transport == Transport::Feed {
        every(
            state,
            "event feed poll",
            config.poll_interval,
            None,
            |state| async move {
                if let Err(error) = events::poll(&state).await {
                    tracing::warn!("Event feed poll failed: {}", error.message());
                }
            },
        );
    }
    if config.reconcile_enabled {
        every(
            state,
            "shipment reconciler",
            config.reconcile_interval,
            Some("shipment-reconciler.scheduled-reconcile"),
            |state| async move { fulfilment::service::reconcile(&state).await },
        );
    }
    if config.notifications_retry_enabled {
        every(
            state,
            "notification retry",
            config.notifications_retry_interval,
            None,
            |state| async move {
                if let Err(error) = notifications::dispatch_due(&state).await {
                    tracing::warn!("Notification retry failed: {}", error.message());
                }
            },
        );
    }
    if config.carrier_enabled {
        every(
            state,
            "carrier simulator",
            config.carrier_step_interval,
            Some("carrier-simulator.scheduled-step"),
            |state| async move {
                if let Err(error) = tracking::advance_idle(&state, state.clock.now()).await {
                    tracing::warn!("Carrier step failed: {}", error.message());
                }
            },
        );
    }
    if config.stock_push_retry_enabled {
        every(
            state,
            "stock level push retry",
            config.stock_push_retry_interval,
            None,
            |state| async move {
                stock::jobs::push_quietly(&state).await;
            },
        );
    }
    if config.reaper_enabled {
        every(
            state,
            "reservation reaper",
            config.reaper_interval,
            None,
            |state| async move {
                if let Err(error) = stock::jobs::reap(&state).await {
                    tracing::warn!(
                        "Reservation reaper run failed; the next run retries: {}",
                        error.message()
                    );
                }
            },
        );
    }
    stock::jobs::start_import(state);
    if config.events_enabled && config.transport == Transport::Broker {
        events::start_broker(state);
    }
}
