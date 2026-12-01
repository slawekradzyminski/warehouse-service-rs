//! Request binding with Spring MVC's observable rules: unreadable JSON, a wrong type, a bad
//! path or query parameter or a missing required body answer Spring Boot's 400 error page,
//! an unsupported `Content-Type` its 415 page.

use std::collections::HashMap;

use axum::body::Bytes;
use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::request::Parts;
use axum::http::{StatusCode, header};
use serde::de::DeserializeOwned;

use crate::error::{ApiError, ApiResult};

/// The request body as JSON, or `None` when there is none (`@RequestBody(required = false)`).
pub struct OptionalJson<T>(pub Option<T>);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for OptionalJson<T> {
    type Rejection = ApiError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let content_type = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let bytes = Bytes::from_request(request, state)
            .await
            .map_err(|_| ApiError::Boot(StatusCode::BAD_REQUEST))?;
        match content_type {
            Some(content_type) if is_json(&content_type) => {}
            None if bytes.is_empty() => return Ok(OptionalJson(None)),
            Some(_) | None => return Err(ApiError::Boot(StatusCode::UNSUPPORTED_MEDIA_TYPE)),
        }
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return Ok(OptionalJson(None));
        }
        match serde_json::from_slice::<Option<T>>(&bytes) {
            Ok(value) => Ok(OptionalJson(value)),
            Err(error) => {
                tracing::debug!("Unreadable request body: {error}");
                Err(ApiError::Boot(StatusCode::BAD_REQUEST))
            }
        }
    }
}

/// A required JSON body (`@RequestBody`): a missing or `null` body is 400.
pub struct Json<T>(pub T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for Json<T> {
    type Rejection = ApiError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        match OptionalJson::<T>::from_request(request, state).await? {
            OptionalJson(Some(value)) => Ok(Json(value)),
            OptionalJson(None) => Err(ApiError::Boot(StatusCode::BAD_REQUEST)),
        }
    }
}

fn is_json(content_type: &str) -> bool {
    let essence = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    essence == "application/json"
        || (essence.starts_with("application/") && essence.ends_with("+json"))
}

/// The raw query string parameters (first value wins, as `@RequestParam` does).
pub struct QueryParams(HashMap<String, String>);

impl<S: Send + Sync> FromRequestParts<S> for QueryParams {
    type Rejection = ApiError;

    fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> impl std::future::Future<Output = Result<Self, Self::Rejection>> + Send {
        let mut params = HashMap::new();
        if let Some(query) = parts.uri.query() {
            for (key, value) in form_urlencoded_pairs(query) {
                params.entry(key).or_insert(value);
            }
        }
        std::future::ready(Ok(QueryParams(params)))
    }
}

impl QueryParams {
    /// The trimmed value, `None` when missing or empty (Spring then uses the default).
    #[must_use]
    pub fn text(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
    }

    /// An `int` parameter with a default.
    ///
    /// # Errors
    /// 400 (Spring Boot error page) when the value is not an `int`.
    pub fn int(&self, name: &str, default: i32) -> ApiResult<i32> {
        match self.text(name) {
            None => Ok(default),
            Some(text) => text.parse().map_err(|_| number_format(text)),
        }
    }

    /// A required `Long` parameter.
    ///
    /// # Errors
    /// 400 when missing or not a number.
    pub fn required_long(&self, name: &str) -> ApiResult<i64> {
        let text = self
            .text(name)
            .ok_or(ApiError::Boot(StatusCode::BAD_REQUEST))?;
        text.parse().map_err(|_| number_format(text))
    }

    /// An optional enum parameter (`Enum.valueOf`, case-sensitive); `class` is the Java enum's
    /// fully qualified name, which Spring's error message names.
    ///
    /// # Errors
    /// 400 `{"error":"No enum constant <class>.<value>"}` when the value names no constant.
    pub fn enumeration<T: std::str::FromStr>(
        &self,
        name: &str,
        class: &str,
    ) -> ApiResult<Option<T>> {
        match self.text(name) {
            None => Ok(None),
            Some(text) => text
                .parse()
                .map(Some)
                .map_err(|_| ApiError::IllegalArgument(format!("No enum constant {class}.{text}"))),
        }
    }
}

/// A conversion failure of a path or query value: Spring's `TypeMismatchException` wraps the
/// JDK's `IllegalArgumentException`, which the Java handler answers as `{"error": message}`.
fn number_format(text: &str) -> ApiError {
    ApiError::IllegalArgument(format!("For input string: \"{text}\""))
}

/// A `Long` path variable.
///
/// # Errors
/// 400 `{"error":"For input string: \"x\""}` when it is not a number.
pub fn long(text: &str) -> ApiResult<i64> {
    text.parse().map_err(|_| number_format(text))
}

/// A `UUID` path variable.
///
/// # Errors
/// 400 `{"error":"Invalid UUID string: x"}` when it is not a UUID.
pub fn uuid(text: &str) -> ApiResult<uuid::Uuid> {
    uuid::Uuid::parse_str(text)
        .map_err(|_| ApiError::IllegalArgument(format!("Invalid UUID string: {text}")))
}

/// `page`/`size` clamped like the Java controllers: page at least 0, size 1..=100.
#[must_use]
pub fn clamp_page(page: i32, size: i32) -> (i64, i64) {
    (i64::from(page.max(0)), i64::from(size.clamp(1, 100)))
}

fn form_urlencoded_pairs(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                let decoded = std::str::from_utf8(&bytes[i + 1..i + 3])
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok());
                match decoded {
                    Some(byte) => {
                        out.push(byte);
                        i += 2;
                    }
                    None => out.push(b'%'),
                }
            }
            byte => out.push(byte),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Bean-validation helpers: each pushes `(field, message)` when the rule fails.
pub mod rules {
    pub type Errors = Vec<(String, String)>;

    pub fn not_null<T>(errors: &mut Errors, field: &str, value: Option<&T>, message: &str) {
        if value.is_none() {
            errors.push((field.to_owned(), message.to_owned()));
        }
    }

    /// `@NotBlank`: not null and at least one non-whitespace character.
    pub fn not_blank(errors: &mut Errors, field: &str, value: Option<&str>, message: &str) {
        if value.is_none_or(|text| text.trim().is_empty()) {
            errors.push((field.to_owned(), message.to_owned()));
        }
    }

    /// `@Size(max)` on a string (counted in UTF-16 code units, like Java).
    pub fn max_len(
        errors: &mut Errors,
        field: &str,
        value: Option<&str>,
        max: usize,
        message: &str,
    ) {
        if value.is_some_and(|text| text.encode_utf16().count() > max) {
            errors.push((field.to_owned(), message.to_owned()));
        }
    }

    /// Hibernate Validator's default messages for the bare annotations on the stock DTOs.
    pub const MUST_NOT_BE_NULL: &str = "must not be null";
    pub const MUST_NOT_BE_BLANK: &str = "must not be blank";
    pub const MUST_NOT_BE_EMPTY: &str = "must not be empty";
    pub const MUST_BE_POSITIVE: &str = "must be greater than 0";
    pub const MUST_BE_POSITIVE_OR_ZERO: &str = "must be greater than or equal to 0";

    #[must_use]
    pub fn size_between(min: usize, max: usize) -> String {
        format!("size must be between {min} and {max}")
    }

    /// # Errors
    /// The collected errors as a validation error.
    pub fn finish(errors: Errors) -> crate::error::ApiResult<()> {
        if errors.is_empty() {
            Ok(())
        } else {
            Err(crate::error::ApiError::Validation(errors))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_values_are_decoded_and_the_first_one_wins() {
        let pairs = form_urlencoded_pairs("status=PAID&ids=1%2C2&status=X&q=a+b&empty=");
        assert_eq!(pairs[0], ("status".into(), "PAID".into()));
        assert_eq!(pairs[1], ("ids".into(), "1,2".into()));
        assert_eq!(pairs[3], ("q".into(), "a b".into()));
        assert_eq!(pairs[4], ("empty".into(), String::new()));
        assert_eq!(percent_decode("100%"), "100%");
    }

    #[test]
    fn json_content_types() {
        assert!(is_json("application/json"));
        assert!(is_json("application/json;charset=UTF-8"));
        assert!(is_json("application/problem+json"));
        assert!(!is_json("text/plain"));
    }

    #[test]
    fn pages_are_clamped() {
        assert_eq!(clamp_page(-1, 0), (0, 1));
        assert_eq!(clamp_page(2, 500), (2, 100));
    }

    use axum::body::Body;
    use serde_json::Value;

    #[test]
    fn percent_decoding_handles_utf8_plus_and_broken_escapes() {
        assert_eq!(percent_decode("a+b%20c"), "a b c");
        assert_eq!(percent_decode("%2B"), "+");
        assert_eq!(percent_decode("za%C5%BC%C3%B3%C5%82%C4%87"), "zażółć");
        assert_eq!(percent_decode("%zz"), "%zz");
        assert_eq!(percent_decode("%4"), "%4");
        assert_eq!(percent_decode("%"), "%");
        assert_eq!(percent_decode("%%41"), "%A");
        assert_eq!(
            percent_decode("%FF"),
            "\u{FFFD}",
            "invalid UTF-8 is replaced"
        );
        assert_eq!(percent_decode(""), "");
    }

    #[test]
    fn query_pairs_without_values_or_keys_are_kept() {
        assert_eq!(
            form_urlencoded_pairs("flag&&=v&a=b=c"),
            [
                ("flag".to_owned(), String::new()),
                (String::new(), "v".to_owned()),
                ("a".to_owned(), "b=c".to_owned()),
            ]
        );
        assert_eq!(form_urlencoded_pairs(""), Vec::new());
    }

    async fn params(uri: &str) -> QueryParams {
        let (mut parts, ()) = axum::http::Request::builder()
            .uri(uri)
            .body(())
            .unwrap()
            .into_parts();
        QueryParams::from_request_parts(&mut parts, &())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn text_values_are_trimmed_and_blank_ones_are_absent() {
        let query = params("/x?name=%20box%20&blank=%20&empty=&first=1&first=2").await;
        assert_eq!(query.text("name"), Some("box"));
        assert_eq!(query.text("blank"), None);
        assert_eq!(query.text("empty"), None);
        assert_eq!(query.text("missing"), None);
        assert_eq!(query.text("first"), Some("1"));
        assert_eq!(params("/x").await.text("name"), None);
    }

    #[tokio::test]
    async fn numbers_use_the_default_or_fail_like_spring() {
        let query = params("/x?page=2&size=&bad=1.5&big=2147483648&id=9&neg=-3").await;
        assert_eq!(query.int("page", 0).unwrap(), 2);
        assert_eq!(query.int("size", 20).unwrap(), 20);
        assert_eq!(query.int("missing", 7).unwrap(), 7);
        assert_eq!(query.int("neg", 0).unwrap(), -3);
        let error = query.int("bad", 0).unwrap_err();
        assert!(
            matches!(&error, ApiError::IllegalArgument(message) if message == "For input string: \"1.5\"")
        );
        assert!(query.int("big", 0).is_err(), "beyond an int");
        assert_eq!(query.required_long("id").unwrap(), 9);
        assert_eq!(query.required_long("big").unwrap(), 2_147_483_648);
        assert!(matches!(
            query.required_long("missing"),
            Err(ApiError::Boot(StatusCode::BAD_REQUEST))
        ));
        assert!(matches!(
            query.required_long("bad"),
            Err(ApiError::IllegalArgument(_))
        ));
    }

    #[tokio::test]
    async fn enum_parameters_name_the_java_class_when_unknown() {
        use crate::domain::ShipmentStatus;
        let query = params("/x?status=PICKED&lower=picked").await;
        assert_eq!(
            query
                .enumeration::<ShipmentStatus>("status", "a.Status")
                .unwrap(),
            Some(ShipmentStatus::Picked)
        );
        assert_eq!(
            query
                .enumeration::<ShipmentStatus>("missing", "a.Status")
                .unwrap(),
            None
        );
        let error = query
            .enumeration::<ShipmentStatus>("lower", "a.Status")
            .unwrap_err();
        assert!(
            matches!(error, ApiError::IllegalArgument(message) if message == "No enum constant a.Status.picked")
        );
    }

    #[test]
    fn path_variables_report_the_jdk_messages() {
        assert_eq!(long("42").unwrap(), 42);
        assert_eq!(long("-1").unwrap(), -1);
        for text in ["", "abc", "1.0", " 1", "9223372036854775808"] {
            let error = long(text).unwrap_err();
            assert!(
                matches!(&error, ApiError::IllegalArgument(message) if *message == format!("For input string: \"{text}\"")),
                "{text:?}"
            );
        }
        assert!(uuid("7c9e6679-7425-40de-944b-e07fc1f90ae7").is_ok());
        assert!(matches!(
            uuid("nope"),
            Err(ApiError::IllegalArgument(message)) if message == "Invalid UUID string: nope"
        ));
    }

    #[test]
    fn page_clamping_covers_the_int_range() {
        assert_eq!(clamp_page(i32::MIN, i32::MIN), (0, 1));
        assert_eq!(clamp_page(i32::MAX, i32::MAX), (i64::from(i32::MAX), 100));
        assert_eq!(clamp_page(0, 1), (0, 1));
        assert_eq!(clamp_page(3, 100), (3, 100));
    }

    #[test]
    fn more_json_content_types() {
        assert!(is_json("APPLICATION/JSON"));
        assert!(is_json(" application/json ; charset=utf-8"));
        assert!(is_json("application/vnd.api+json"));
        assert!(!is_json("application/jsonx"));
        assert!(!is_json("text/json"));
        assert!(!is_json(""));
    }

    #[test]
    fn bean_validation_rules() {
        let mut errors = rules::Errors::new();
        rules::not_null::<i32>(&mut errors, "a", None, rules::MUST_NOT_BE_NULL);
        rules::not_null(&mut errors, "b", Some(&1), rules::MUST_NOT_BE_NULL);
        rules::not_blank(&mut errors, "c", Some(" \t\n"), rules::MUST_NOT_BE_BLANK);
        rules::not_blank(&mut errors, "d", None, rules::MUST_NOT_BE_BLANK);
        rules::not_blank(&mut errors, "e", Some(" x "), rules::MUST_NOT_BE_BLANK);
        rules::max_len(&mut errors, "f", Some(&"a".repeat(3)), 3, "too long");
        rules::max_len(&mut errors, "g", Some("aaaa"), 3, "too long");
        // One emoji is two UTF-16 units.
        rules::max_len(&mut errors, "h", Some("😀😀"), 3, "too long");
        rules::max_len(&mut errors, "i", Some("żół"), 3, "too long");
        rules::max_len(&mut errors, "j", None, 0, "too long");
        let fields: Vec<&str> = errors.iter().map(|(field, _)| field.as_str()).collect();
        assert_eq!(fields, ["a", "c", "d", "g", "h"]);
        assert_eq!(
            rules::size_between(0, 255),
            "size must be between 0 and 255"
        );
        assert!(rules::finish(Vec::new()).is_ok());
        assert!(matches!(
            rules::finish(errors),
            Err(ApiError::Validation(list)) if list.len() == 5
        ));
    }

    fn request(content_type: Option<&str>, body: &'static str) -> Request {
        let mut builder = axum::http::Request::builder().method("POST").uri("/");
        if let Some(content_type) = content_type {
            builder = builder.header(header::CONTENT_TYPE, content_type);
        }
        builder.body(Body::from(body)).unwrap()
    }

    async fn optional(content_type: Option<&str>, body: &'static str) -> ApiResult<Option<Value>> {
        OptionalJson::<Value>::from_request(request(content_type, body), &())
            .await
            .map(|OptionalJson(value)| value)
    }

    fn status(result: ApiResult<Option<Value>>) -> Option<StatusCode> {
        result.err().map(|error| error.status())
    }

    #[tokio::test]
    async fn optional_bodies_follow_spring_mvc() {
        let json = Some("application/json");
        assert_eq!(optional(None, "").await.unwrap(), None);
        assert_eq!(optional(json, "").await.unwrap(), None);
        assert_eq!(optional(json, " \n ").await.unwrap(), None);
        assert_eq!(optional(json, "null").await.unwrap(), None);
        assert_eq!(
            optional(json, r#"{"a":1}"#).await.unwrap(),
            Some(serde_json::json!({"a": 1}))
        );
        assert_eq!(
            status(optional(None, "{}").await),
            Some(StatusCode::UNSUPPORTED_MEDIA_TYPE)
        );
        assert_eq!(
            status(optional(Some("text/plain"), "{}").await),
            Some(StatusCode::UNSUPPORTED_MEDIA_TYPE)
        );
        assert_eq!(
            status(optional(Some("text/plain"), "").await),
            Some(StatusCode::UNSUPPORTED_MEDIA_TYPE)
        );
        assert_eq!(
            status(optional(json, "{").await),
            Some(StatusCode::BAD_REQUEST)
        );
    }

    #[derive(Debug, serde::Deserialize)]
    struct Typed {
        #[serde(rename = "orderId")]
        order_id: i64,
    }

    #[tokio::test]
    async fn required_bodies_reject_null_and_wrong_types() {
        let read = |body: &'static str| async move {
            Json::<Typed>::from_request(request(Some("application/json"), body), &())
                .await
                .map(|Json(value)| value.order_id)
        };
        assert_eq!(read(r#"{"orderId":5}"#).await.unwrap(), 5);
        for body in ["", "null", r#"{"orderId":"x"}"#, "[]", r#"{"orderId":1.5}"#] {
            assert!(
                matches!(
                    read(body).await,
                    Err(ApiError::Boot(StatusCode::BAD_REQUEST))
                ),
                "{body:?}"
            );
        }
    }
}
