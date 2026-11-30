//! Console logging with the correlation ids of the current task: human-readable lines with
//! `[traceId,requestId]`, or one ECS JSON object per line
//! (`LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs`) with `requestId`, `traceId` and `spanId` fields.

use std::fmt;
use std::fmt::Write as _;

use serde_json::{Map, Value, json};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;

use crate::correlation;

pub const SERVICE: &str = "warehouse-service";

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        } else {
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            value.clone_into(&mut self.0);
        } else {
            let _ = write!(self.0, " {}={value}", field.name());
        }
    }
}

fn level(event: &Event<'_>) -> &'static str {
    match *event.metadata().level() {
        tracing::Level::ERROR => "ERROR",
        tracing::Level::WARN => "WARN",
        tracing::Level::INFO => "INFO",
        tracing::Level::DEBUG => "DEBUG",
        tracing::Level::TRACE => "TRACE",
    }
}

fn thread() -> String {
    std::thread::current().name().unwrap_or("worker").to_owned()
}

/// The two console formats.
pub struct Format {
    pub ecs: bool,
}

impl<S, N> FormatEvent<S, N> for Format
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut message = Message(String::new());
        event.record(&mut message);
        let timestamp = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ");
        let ids = correlation::current_ids();
        let logger = event.metadata().target();
        if self.ecs {
            let mut line = Map::new();
            line.insert("@timestamp".into(), Value::String(timestamp.to_string()));
            line.insert(
                "log".into(),
                json!({ "level": level(event), "logger": logger }),
            );
            line.insert(
                "process".into(),
                json!({ "pid": std::process::id(), "thread": { "name": thread() } }),
            );
            line.insert("service".into(), json!({ "name": SERVICE, "node": {} }));
            line.insert("message".into(), Value::String(message.0));
            if let Some(ids) = ids {
                line.insert("requestId".into(), Value::String(ids.request_id));
                line.insert("spanId".into(), Value::String(ids.span_id));
                line.insert("traceId".into(), Value::String(ids.trace_id));
            }
            line.insert("ecs".into(), json!({ "version": "8.11" }));
            writeln!(writer, "{}", Value::Object(line))
        } else {
            let (trace_id, request_id) = ids.map_or((String::new(), String::new()), |ids| {
                (ids.trace_id, ids.request_id)
            });
            writeln!(
                writer,
                "{timestamp} {:>5} {} --- [{SERVICE}] [{:>15}] [{trace_id},{request_id}] {logger:<40} : {}",
                level(event),
                std::process::id(),
                thread(),
                message.0
            )
        }
    }
}

/// Installs the console logger (`RUST_LOG` overrides the default `info` level).
/// Logs every panic (message and location) through `tracing`, so it appears in the same log
/// stream and format as everything else; handler and background-task panics are then turned
/// into a 500 or a restart by their callers.
pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let location = info.location().map_or_else(
            || "unknown location".to_owned(),
            |l| format!("{}:{}:{}", l.file(), l.line(), l.column()),
        );
        let message = info.payload_as_str().unwrap_or("non-string panic payload");
        tracing::error!("Panic at {location}: {message}");
    }));
}

pub fn init(ecs: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        tracing_subscriber::EnvFilter::new("info,sqlx=warn,fe2o3_amqp=warn,opentelemetry=warn")
    });
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .event_format(Format { ecs })
        .try_init();
}
