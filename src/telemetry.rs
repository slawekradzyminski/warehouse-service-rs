//! OpenTelemetry tracing (`TRACING_ENABLED`), off by default: OTLP HTTP/protobuf export to
//! `TRACING_OTLP_ENDPOINT`, service name `warehouse-service`, a parent-based ratio sampler for
//! new traces.

use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};

use crate::config::TracingConfig;
use crate::correlation;

/// Installs the tracer provider when tracing is on; the returned provider flushes on shutdown.
#[must_use]
pub fn init(config: &TracingConfig) -> Option<SdkTracerProvider> {
    correlation::set_tracing_enabled(config.enabled);
    if !config.enabled {
        return None;
    }
    let exporter = match opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(config.endpoint.clone())
        .build()
    {
        Ok(exporter) => exporter,
        Err(error) => {
            tracing::error!("Tracing disabled: cannot build the OTLP exporter: {error}");
            return None;
        }
    };
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            config.probability,
        ))))
        .with_resource(
            Resource::builder()
                .with_service_name(crate::logging::SERVICE)
                .build(),
        )
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    tracing::info!("Tracing on: exporting spans to {}", config.endpoint);
    Some(provider)
}
