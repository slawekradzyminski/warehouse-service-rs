//! Correlation ids (`X-Request-Id`, W3C `traceparent`) and, with tracing on, the
//! OpenTelemetry span of the current unit of work.
//!
//! The ids live in a task-local [`Scope`], the Rust counterpart of the Java service's MDC: the
//! log formatter reads it, outbound backend calls copy it into headers, and the outboxes store
//! it with their rows. With tracing off every id is generated or taken over from the caller as
//! described in `CorrelationContext`; with tracing on the trace and span ids are those of the
//! current span.

use std::future::Future;
use std::sync::OnceLock;

use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId, TraceState,
    Tracer as _,
};
use opentelemetry::{Context, KeyValue};
use rand::RngExt;

pub const REQUEST_ID_HEADER: &str = "x-request-id";
pub const TRACEPARENT_HEADER: &str = "traceparent";

const ZERO_TRACE_ID: &str = "00000000000000000000000000000000";
const ZERO_SPAN_ID: &str = "0000000000000000";

/// The ids of one unit of work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ids {
    pub request_id: String,
    pub trace_id: String,
    pub span_id: String,
    pub sampled: bool,
}

/// What a task runs under: its ids and, with tracing on, its OpenTelemetry context.
#[derive(Clone)]
pub struct Scope {
    pub ids: Ids,
    pub otel: Option<Context>,
}

tokio::task_local! {
    static CURRENT: Scope;
}

static TRACING: OnceLock<bool> = OnceLock::new();

/// Switches span recording on for the process (called once at start-up).
pub fn set_tracing_enabled(enabled: bool) {
    let _ = TRACING.set(enabled);
}

fn tracing_enabled() -> bool {
    TRACING.get().copied().unwrap_or(false)
}

fn tracer() -> opentelemetry::global::BoxedTracer {
    opentelemetry::global::tracer("warehouse-service")
}

impl Ids {
    /// Fresh ids for work without a caller.
    #[must_use]
    pub fn generate() -> Self {
        Ids {
            request_id: new_request_id(),
            trace_id: new_trace_id(),
            span_id: new_span_id(),
            sampled: true,
        }
    }

    /// Ids of an incoming request or a stored hand-off: a valid request id and the trace id of
    /// a valid `traceparent` are kept, everything else is generated; the span id is new.
    #[must_use]
    pub fn from_headers(request_id: Option<&str>, traceparent: Option<&str>) -> Self {
        Ids {
            request_id: valid_request_id(request_id).unwrap_or_else(new_request_id),
            trace_id: Traceparent::parse(traceparent).map_or_else(new_trace_id, |t| t.trace_id),
            span_id: new_span_id(),
            sampled: true,
        }
    }

    /// Ids carried by a feed event (a bare trace id rather than a `traceparent`).
    #[must_use]
    pub fn from_ids(request_id: Option<&str>, trace_id: Option<&str>) -> Self {
        Ids {
            request_id: valid_request_id(request_id).unwrap_or_else(new_request_id),
            trace_id: valid_trace_id(trace_id).unwrap_or_else(new_trace_id),
            span_id: new_span_id(),
            sampled: true,
        }
    }

    /// The `traceparent` of this hop, as stored with a hand-off.
    #[must_use]
    pub fn traceparent(&self) -> String {
        format!(
            "00-{}-{}-{}",
            self.trace_id,
            self.span_id,
            if self.sampled { "01" } else { "00" }
        )
    }

    /// A `traceparent` for an outbound call: same trace id, new parent id, sampled.
    #[must_use]
    pub fn child_traceparent(&self) -> String {
        format!("00-{}-{}-01", self.trace_id, new_span_id())
    }
}

/// The parts of a valid W3C `traceparent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Traceparent {
    pub trace_id: String,
    pub span_id: String,
    pub sampled: bool,
}

impl Traceparent {
    /// Version `00` with non-zero 32-hex trace and 16-hex parent ids; anything else is `None`.
    #[must_use]
    pub fn parse(value: Option<&str>) -> Option<Self> {
        let value = value?;
        let parts: Vec<&str> = value.split('-').collect();
        if parts.len() != 4 || parts[0] != "00" || parts[3].len() != 2 || !lower_hex(parts[3]) {
            return None;
        }
        let trace_id = valid_trace_id(Some(parts[1]))?;
        let span_id = valid_span_id(Some(parts[2]))?;
        let flags = u8::from_str_radix(parts[3], 16).ok()?;
        Some(Traceparent {
            trace_id,
            span_id,
            sampled: flags & 1 == 1,
        })
    }
}

fn lower_hex(text: &str) -> bool {
    text.bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[must_use]
pub fn valid_request_id(value: Option<&str>) -> Option<String> {
    let value = value?;
    let ok = (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    ok.then(|| value.to_owned())
}

#[must_use]
pub fn valid_trace_id(value: Option<&str>) -> Option<String> {
    let value = value?;
    (value.len() == 32 && lower_hex(value) && value != ZERO_TRACE_ID).then(|| value.to_owned())
}

#[must_use]
pub fn valid_span_id(value: Option<&str>) -> Option<String> {
    let value = value?;
    (value.len() == 16 && lower_hex(value) && value != ZERO_SPAN_ID).then(|| value.to_owned())
}

#[must_use]
pub fn new_request_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[must_use]
pub fn new_trace_id() -> String {
    loop {
        let value: u128 = rand::rng().random();
        if value != 0 {
            return format!("{value:032x}");
        }
    }
}

#[must_use]
pub fn new_span_id() -> String {
    loop {
        let value: u64 = rand::rng().random();
        if value != 0 {
            return format!("{value:016x}");
        }
    }
}

/// The scope of the current task, if a request, job or event set one.
#[must_use]
pub fn current() -> Option<Scope> {
    CURRENT.try_with(Clone::clone).ok()
}

/// The ids of the current task, if any.
#[must_use]
pub fn current_ids() -> Option<Ids> {
    CURRENT.try_with(|scope| scope.ids.clone()).ok()
}

/// The `traceparent` to store with a hand-off: the current span with tracing on, otherwise the
/// current ids.
#[must_use]
pub fn current_traceparent() -> Option<String> {
    current_ids().map(|ids| ids.traceparent())
}

/// Runs `work` under `scope`.
pub async fn run<F: Future>(scope: Scope, work: F) -> F::Output {
    CURRENT.scope(scope, work).await
}

/// Runs `work` under plain ids (no span).
pub async fn run_with_ids<F: Future>(ids: Ids, work: F) -> F::Output {
    run(Scope { ids, otel: None }, work).await
}

fn ids_of(request_id: Option<&str>, span: &SpanContext) -> Ids {
    Ids {
        request_id: valid_request_id(request_id).unwrap_or_else(new_request_id),
        trace_id: span.trace_id().to_string(),
        span_id: span.span_id().to_string(),
        sampled: span.is_sampled(),
    }
}

fn remote_parent(trace_id: &str, span_id: &str, sampled: bool) -> Option<Context> {
    let trace_id = TraceId::from_hex(trace_id).ok()?;
    let span_id = SpanId::from_hex(span_id).ok()?;
    let flags = if sampled {
        TraceFlags::SAMPLED
    } else {
        TraceFlags::default()
    };
    let context = SpanContext::new(trace_id, span_id, flags, true, TraceState::default());
    Some(Context::new().with_remote_span_context(context))
}

fn start_span(
    name: String,
    kind: SpanKind,
    parent: &Context,
    attributes: Vec<KeyValue>,
    request_id: Option<&str>,
) -> Scope {
    let span = tracer()
        .span_builder(name)
        .with_kind(kind)
        .with_attributes(attributes)
        .start_with_context(&tracer(), parent);
    let context = parent.with_span(span);
    let ids = ids_of(request_id, &context.span().span_context().clone());
    Scope {
        ids,
        otel: Some(context),
    }
}

/// Ends the span of `scope` (if any), as an error when `error` is set.
pub fn end_span(scope: &Scope, error: Option<&str>) {
    if let Some(context) = &scope.otel {
        let span = context.span();
        if let Some(error) = error {
            span.set_status(Status::error(error.to_owned()));
        }
        span.end();
    }
}

/// The scope of an incoming request; with tracing on a `SERVER` span parented by a valid
/// incoming `traceparent`.
#[must_use]
pub fn for_request(request_id: Option<&str>, traceparent: Option<&str>, name: String) -> Scope {
    if !tracing_enabled() {
        return Scope {
            ids: Ids::from_headers(request_id, traceparent),
            otel: None,
        };
    }
    let parent = Traceparent::parse(traceparent)
        .and_then(|t| remote_parent(&t.trace_id, &t.span_id, t.sampled))
        .unwrap_or_default();
    start_span(name, SpanKind::Server, &parent, Vec::new(), request_id)
}

/// The scope of one scheduled run. `name` is the root span of a recorded run (carrier steps,
/// reconciler); `None` marks a run that is not recorded (feed polls, outbox retries), whose
/// unsampled context keeps its backend calls out of the trace as well.
#[must_use]
pub fn for_job(name: Option<&str>) -> Scope {
    if !tracing_enabled() {
        return Scope {
            ids: Ids::generate(),
            otel: None,
        };
    }
    if let Some(name) = name {
        start_span(
            name.to_owned(),
            SpanKind::Internal,
            &Context::new(),
            Vec::new(),
            None,
        )
    } else {
        let ids = Ids {
            sampled: false,
            ..Ids::generate()
        };
        let otel = remote_parent(&ids.trace_id, &ids.span_id, false);
        Scope { ids, otel }
    }
}

/// Runs the handling of a feed or broker event. Tracing on: a `CONSUMER` span parented by the
/// event's trace and span id (a new trace with the attribute `event.trace_id` when the event
/// has no valid span id). Tracing off: the event's ids.
pub async fn consume<T, E: std::fmt::Display, F: Future<Output = Result<T, E>>>(
    name: String,
    request_id: Option<&str>,
    trace_id: Option<&str>,
    span_id: Option<&str>,
    attributes: Vec<KeyValue>,
    work: F,
) -> Result<T, E> {
    if !tracing_enabled() {
        return run_with_ids(Ids::from_ids(request_id, trace_id), work).await;
    }
    let valid_trace = valid_trace_id(trace_id);
    let valid_span = valid_span_id(span_id);
    let mut attributes = attributes;
    let parent = match (&valid_trace, &valid_span) {
        (Some(trace), Some(span)) => remote_parent(trace, span, true).unwrap_or_default(),
        (Some(trace), None) => {
            attributes.push(KeyValue::new("event.trace_id", trace.clone()));
            Context::new()
        }
        _ => Context::new(),
    };
    let scope = start_span(name, SpanKind::Consumer, &parent, attributes, request_id);
    in_scope(scope, work).await
}

/// Runs the delivery of a stored hand-off. Tracing on: a `PRODUCER` span parented by the
/// stored `traceparent` (a new trace without one). Tracing off: the stored ids.
pub async fn deliver<T, E: std::fmt::Display, F: Future<Output = Result<T, E>>>(
    name: String,
    request_id: Option<&str>,
    traceparent: Option<&str>,
    attributes: Vec<KeyValue>,
    work: F,
) -> Result<T, E> {
    if !tracing_enabled() {
        return run_with_ids(Ids::from_headers(request_id, traceparent), work).await;
    }
    let parent = Traceparent::parse(traceparent)
        .and_then(|t| remote_parent(&t.trace_id, &t.span_id, t.sampled))
        .unwrap_or_default();
    let scope = start_span(name, SpanKind::Producer, &parent, attributes, request_id);
    in_scope(scope, work).await
}

async fn in_scope<T, E: std::fmt::Display, F: Future<Output = Result<T, E>>>(
    scope: Scope,
    work: F,
) -> Result<T, E> {
    let result = run(scope.clone(), work).await;
    let error = result.as_ref().err().map(ToString::to_string);
    end_span(&scope, error.as_deref());
    result
}

/// The headers of an outbound backend call and, with tracing on, its `CLIENT` span (ended by
/// the caller with [`end_span`]).
#[must_use]
pub fn outbound(method: &str) -> (String, String, Option<Scope>) {
    let scope = current().unwrap_or_else(|| Scope {
        ids: Ids::generate(),
        otel: None,
    });
    match (&scope.otel, tracing_enabled()) {
        (Some(parent), true) => {
            let child = start_span(
                format!("http {}", method.to_lowercase()),
                SpanKind::Client,
                parent,
                Vec::new(),
                Some(&scope.ids.request_id),
            );
            let traceparent = child.ids.traceparent();
            (scope.ids.request_id.clone(), traceparent, Some(child))
        }
        _ => (
            scope.ids.request_id.clone(),
            scope.ids.child_traceparent(),
            None,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_request_ids_are_kept_and_invalid_ones_replaced() {
        for valid in ["abc", "smoke-req.1", "A_b-9", &"x".repeat(128)] {
            assert_eq!(Ids::from_headers(Some(valid), None).request_id, valid);
        }
        for invalid in ["", "not valid!", "ä", &"x".repeat(129)] {
            let generated = Ids::from_headers(Some(invalid), None).request_id;
            assert_ne!(generated, invalid);
            assert!(uuid::Uuid::parse_str(&generated).is_ok());
        }
    }

    #[test]
    fn the_trace_id_of_a_valid_traceparent_is_kept_with_a_new_span() {
        let ids = Ids::from_headers(
            None,
            Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
        );
        assert_eq!(ids.trace_id, "0af7651916cd43dd8448eb211c80319c");
        assert_ne!(ids.span_id, "b7ad6b7169203331");
    }

    #[test]
    fn invalid_traceparents_get_a_new_trace() {
        for invalid in [
            "01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "00-00000000000000000000000000000000-b7ad6b7169203331-01",
            "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
            "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331",
            "garbage",
        ] {
            assert!(Traceparent::parse(Some(invalid)).is_none(), "{invalid}");
            assert_ne!(
                Ids::from_headers(None, Some(invalid)).trace_id,
                "0af7651916cd43dd8448eb211c80319c"
            );
        }
    }

    #[test]
    fn traceparents_carry_the_sampled_flag_and_children_get_a_new_parent() {
        let parsed = Traceparent::parse(Some(
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00",
        ))
        .unwrap();
        assert!(!parsed.sampled);
        let ids = Ids::generate();
        let child = ids.child_traceparent();
        assert!(child.starts_with(&format!("00-{}-", ids.trace_id)));
        assert!(!child.contains(&ids.span_id));
        assert!(child.ends_with("-01"));
        assert_eq!(
            ids.traceparent(),
            format!("00-{}-{}-01", ids.trace_id, ids.span_id)
        );
    }

    #[test]
    fn generated_ids_are_well_formed() {
        for _ in 0..100 {
            assert!(valid_trace_id(Some(&new_trace_id())).is_some());
            assert!(valid_span_id(Some(&new_span_id())).is_some());
        }
    }

    #[tokio::test]
    async fn a_scope_is_visible_inside_and_restored_after() {
        assert!(current_ids().is_none());
        let ids = Ids::generate();
        let seen = run_with_ids(ids.clone(), async { current_ids() }).await;
        assert_eq!(seen, Some(ids));
        assert!(current_ids().is_none());
    }

    #[test]
    fn feed_event_ids_keep_a_valid_trace_id() {
        let ids = Ids::from_ids(Some("req-1"), Some("0af7651916cd43dd8448eb211c80319c"));
        assert_eq!(ids.request_id, "req-1");
        assert_eq!(ids.trace_id, "0af7651916cd43dd8448eb211c80319c");
        assert!(ids.sampled);
        let replaced = Ids::from_ids(Some("bad id"), Some("short"));
        assert_ne!(replaced.request_id, "bad id");
        assert!(valid_trace_id(Some(&replaced.trace_id)).is_some());
        let generated = Ids::from_ids(None, None);
        assert!(valid_span_id(Some(&generated.span_id)).is_some());
    }

    #[test]
    fn trace_flags_are_two_lower_hex_digits() {
        let with = |flags: &str| {
            Traceparent::parse(Some(&format!(
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-{flags}"
            )))
        };
        assert!(with("ff").unwrap().sampled);
        assert!(!with("02").unwrap().sampled);
        assert!(with("03").unwrap().sampled);
        assert!(with("0A").is_none());
        assert!(with("1").is_none());
        assert!(with("001").is_none());
        assert!(with("zz").is_none());
        assert!(Traceparent::parse(None).is_none());
        assert!(
            Traceparent::parse(Some(
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-extra"
            ))
            .is_none()
        );
    }

    #[test]
    fn id_validators_check_length_alphabet_and_zero() {
        assert_eq!(valid_request_id(None), None);
        assert_eq!(
            valid_request_id(Some("a.b_c-D9")).as_deref(),
            Some("a.b_c-D9")
        );
        assert_eq!(valid_request_id(Some("a/b")), None);
        assert_eq!(valid_trace_id(Some(&"a".repeat(31))), None);
        assert_eq!(valid_trace_id(Some(&"g".repeat(32))), None);
        assert_eq!(valid_span_id(Some(&"a".repeat(17))), None);
        assert_eq!(valid_span_id(Some(&"0".repeat(16))), None);
        assert!(valid_span_id(Some("0000000000000001")).is_some());
        assert!(uuid::Uuid::parse_str(&new_request_id()).is_ok());
    }
}
