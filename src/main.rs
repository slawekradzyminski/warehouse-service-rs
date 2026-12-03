//! `warehouse-service-rs`: migrates the schema, seeds the demo data when asked, starts the
//! background jobs and serves the API on port 4003. `warehouse-service-rs healthcheck` instead
//! probes the running service's readiness on `127.0.0.1:$SERVER_PORT` and exits 0 when it
//! answers 200 (the image's `HEALTHCHECK`).

use std::process::ExitCode;
use std::sync::Arc;

use warehouse_service_rs::clock::Clock;
use warehouse_service_rs::config::Config;
use warehouse_service_rs::{
    AppState, actuator, bugs, db, logging, purchasing, routes, start_background, telemetry,
};

fn main() -> ExitCode {
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        return healthcheck();
    }
    // Older Compose files pass `command: ["-Xmx64m"]`; every argument other than
    // `healthcheck` is ignored so they keep working.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Tokio runtime")
        .block_on(serve())
}

/// `GET /actuator/health/readiness` on the local port (`SERVER_PORT`, default 4003).
fn healthcheck() -> ExitCode {
    let port = std::env::var("SERVER_PORT")
        .ok()
        .and_then(|port| port.trim().parse().ok())
        .unwrap_or(4003);
    if actuator::probe_readiness(port) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

async fn serve() -> ExitCode {
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("Invalid configuration: {error}");
            return ExitCode::FAILURE;
        }
    };
    logging::init(config.ecs_logging);
    logging::install_panic_hook();
    bugs::init(config.bug_mode);
    if config.bug_mode {
        tracing::warn!("Bug mode is ON: planted defects are active (training only)");
    }
    let tracer = telemetry::init(&config.tracing);
    if let Err(error) = db::migrate(&config.database).await {
        tracing::error!("Database migration failed: {error}");
        return ExitCode::FAILURE;
    }
    let pool = db::pool(&config.database);
    let port = config.port;
    let seed = config.seed_demo_data;
    let state = AppState::new(config, pool, Arc::new(Clock::new()));
    if seed && let Err(error) = purchasing::seed_demo_data(&state).await {
        tracing::error!("Demo data could not be seeded: {}", error.message());
        return ExitCode::FAILURE;
    }
    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", port)).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!("Cannot listen on port {port}: {error}");
            return ExitCode::FAILURE;
        }
    };
    start_background(&state);
    tracing::info!("warehouse-service-rs listening on port {port}");
    let served = axum::serve(listener, routes::router(state))
        .with_graceful_shutdown(shutdown())
        .await;
    if let Some(tracer) = tracer {
        let _ = tracer.shutdown();
    }
    match served {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("Server failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
