//! Authentication: the backend's RS256 access tokens on the public API, the backend's
//! service token on the stock ledger API (`WebSecurityConfig`, `JwtTokenValidator`,
//! `BackendKeyLocator`, `BackendServiceTokenFilter`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use axum::extract::{FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::http::{Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::backend::BackendClient;
use crate::error::{ApiError, ApiResult, filter_error};

pub const ROLE_ADMIN: &str = "ROLE_ADMIN";
pub const ROLE_WAREHOUSE: &str = "ROLE_WAREHOUSE";
const INVALID_TOKEN: &str = "Invalid or expired token";
const BEARER: &str = "Bearer ";

/// The caller of a public endpoint, taken from the access token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub username: String,
    pub roles: Vec<String>,
}

impl Principal {
    #[must_use]
    pub fn is_admin(&self) -> bool {
        self.roles.iter().any(|role| role == ROLE_ADMIN)
    }

    /// 403 "Access denied" without one of the roles.
    ///
    /// # Errors
    /// 403 when the caller has none of the roles.
    pub fn require_any(&self, roles: &[&str]) -> ApiResult<()> {
        if self.roles.iter().any(|role| roles.contains(&role.as_str())) {
            Ok(())
        } else {
            Err(ApiError::new(StatusCode::FORBIDDEN, "Access denied"))
        }
    }

    /// # Errors
    /// 403 for anyone but warehouse operators and administrators.
    pub fn require_warehouse(&self) -> ApiResult<()> {
        self.require_any(&[ROLE_WAREHOUSE, ROLE_ADMIN])
    }

    /// # Errors
    /// 403 for anyone but administrators.
    pub fn require_admin(&self) -> ApiResult<()> {
        self.require_any(&[ROLE_ADMIN])
    }
}

/// The authenticated caller; the security middleware has already answered 401 for anonymous
/// requests to protected paths, so this only fails on a public path.
impl<S: Send + Sync> FromRequestParts<S> for Principal {
    type Rejection = Response;

    fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> impl Future<Output = Result<Self, Self::Rejection>> + Send {
        std::future::ready(
            parts
                .extensions
                .get::<Principal>()
                .cloned()
                .ok_or_else(|| filter_error(StatusCode::UNAUTHORIZED, "Unauthorized")),
        )
    }
}

/// The RS256 verification keys from the backend's JWKS, cached by `kid`.
pub struct KeyCache {
    backend: BackendClient,
    refresh_interval: Duration,
    keys: RwLock<Arc<HashMap<String, DecodingKey>>>,
    last_refresh: tokio::sync::Mutex<Option<Instant>>,
}

impl KeyCache {
    #[must_use]
    pub fn new(backend: BackendClient, refresh_interval: Duration) -> Self {
        KeyCache {
            backend,
            refresh_interval,
            keys: RwLock::new(Arc::new(HashMap::new())),
            last_refresh: tokio::sync::Mutex::new(None),
        }
    }

    fn cached(&self, kid: &str) -> Option<DecodingKey> {
        self.keys
            .read()
            .ok()
            .and_then(|keys| keys.get(kid).cloned())
    }

    /// The key for `kid`. An unknown `kid` refetches the JWKS at most once per refresh
    /// interval; concurrent callers wait for the fetch in flight.
    async fn key(&self, kid: &str) -> ApiResult<Option<DecodingKey>> {
        if let Some(key) = self.cached(kid) {
            return Ok(Some(key));
        }
        let mut last_refresh = self.last_refresh.lock().await;
        if let Some(key) = self.cached(kid) {
            return Ok(Some(key));
        }
        let now = Instant::now();
        if last_refresh.is_some_and(|last| now < last + self.refresh_interval) {
            return Ok(None);
        }
        *last_refresh = Some(now);
        let set = self.backend.jwks().await?;
        let mut fresh = HashMap::new();
        for jwk in set.keys {
            let alg_ok = jwk.alg.as_deref().is_none_or(|alg| alg == "RS256");
            if let (Some("RSA"), Some(kid), true) = (jwk.kty.as_deref(), jwk.kid.clone(), alg_ok) {
                let key = DecodingKey::from_rsa_components(
                    jwk.n.as_deref().unwrap_or(""),
                    jwk.e.as_deref().unwrap_or(""),
                )
                .map_err(|_| invalid())?;
                fresh.insert(kid, key);
            }
        }
        tracing::info!(
            "Loaded {} access-token verification key(s) from the backend",
            fresh.len()
        );
        let key = fresh.get(kid).cloned();
        if let Ok(mut keys) = self.keys.write() {
            *keys = Arc::new(fresh);
        }
        Ok(key)
    }

    /// Verifies signature and expiry (`exp` is required) and builds the caller.
    ///
    /// # Errors
    /// 401 "Invalid or expired token" for any invalid token; 503 when the keys cannot be fetched.
    pub async fn authenticate(&self, token: &str) -> ApiResult<Principal> {
        let header = jsonwebtoken::decode_header(token).map_err(|_| invalid())?;
        if header.alg != Algorithm::RS256 {
            return Err(invalid());
        }
        let kid = header
            .kid
            .filter(|kid| !kid.trim().is_empty())
            .ok_or_else(invalid)?;
        let key = self.key(&kid).await?.ok_or_else(invalid)?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.leeway = 0;
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.validate_aud = false;
        // The backend always sets `exp`; a token without one would never expire.
        validation.required_spec_claims = HashSet::from(["exp".to_owned()]);
        let claims = jsonwebtoken::decode::<Value>(token, &key, &validation)
            .map_err(|_| invalid())?
            .claims;
        let username = claims
            .get("sub")
            .and_then(Value::as_str)
            .filter(|sub| !sub.trim().is_empty())
            .ok_or_else(invalid)?
            .to_owned();
        let roles = roles(claims.get("auth"));
        if roles.is_empty() {
            return Err(invalid());
        }
        Ok(Principal { username, roles })
    }
}

fn invalid() -> ApiError {
    ApiError::new(StatusCode::UNAUTHORIZED, INVALID_TOKEN)
}

/// Roles from the `auth` claim: `[{"authority":"ROLE_X"}]` or plain strings, `ROLE_*` only.
#[must_use]
pub fn roles(claim: Option<&Value>) -> Vec<String> {
    let mut roles: Vec<String> = Vec::new();
    if let Some(Value::Array(entries)) = claim {
        for entry in entries {
            let role = match entry {
                Value::Object(map) => map.get("authority").and_then(Value::as_str),
                Value::String(role) => Some(role.as_str()),
                _ => None,
            };
            if let Some(role) = role.filter(|role| role.starts_with("ROLE_"))
                && !roles.iter().any(|known| known == role)
            {
                roles.push(role.to_owned());
            }
        }
    }
    roles
}

/// The raw token of an `Authorization: Bearer ...` header.
#[must_use]
pub fn bearer_token(header: Option<&str>) -> Option<&str> {
    header.and_then(|value| value.strip_prefix(BEARER))
}

/// The backend's service token on `/internal/v1/stock/**`, compared as SHA-256 digests in
/// constant time.
pub struct ServiceToken {
    expected: Option<[u8; 32]>,
}

impl ServiceToken {
    #[must_use]
    pub fn new(token: Option<&str>) -> Self {
        let expected = token.filter(|t| !t.trim().is_empty()).map(digest);
        if expected.is_none() {
            tracing::warn!("BACKEND_SERVICE_TOKEN is not set; the stock ledger API answers 404");
        }
        ServiceToken { expected }
    }

    /// `None` when the header carries the right token, otherwise the 404/401 response.
    #[must_use]
    pub fn check(&self, header: Option<&str>) -> Option<Response> {
        let Some(expected) = self.expected else {
            return Some(filter_error(StatusCode::NOT_FOUND, "Not found"));
        };
        let presented = bearer_token(header);
        // Always compare, so a missing token takes as long as a wrong one.
        let matches = constant_time_eq(&expected, &digest(presented.unwrap_or("")));
        if matches && presented.is_some() {
            None
        } else {
            Some(filter_error(
                StatusCode::UNAUTHORIZED,
                "Invalid service token",
            ))
        }
    }
}

fn digest(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

fn constant_time_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right.iter())
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

/// Paths that need no token.
#[must_use]
pub fn is_public(method: &Method, path: &str) -> bool {
    path == "/v3/api-docs"
        || path.starts_with("/v3/api-docs/")
        || path == "/v3/api-docs.yaml"
        || path == "/actuator/health"
        || path.starts_with("/actuator/health/")
        || path == "/actuator/prometheus"
        || (method == Method::GET
            && path
                .strip_prefix("/api/v1/tracking/")
                .is_some_and(|rest| !rest.contains('/')))
}

/// Whether the path belongs to the stock ledger chain (`/internal/v1/stock/**`).
#[must_use]
pub fn is_stock_api(path: &str) -> bool {
    path == "/internal/v1/stock" || path.starts_with("/internal/v1/stock/")
}

/// The two security chains: the backend's service token on `/internal/v1/stock/**`, the
/// user's JWT everywhere else.
pub async fn security(
    State(state): State<crate::AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_owned();
    let authorization = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if is_stock_api(&path) {
        if let Some(rejection) = state.service_token.check(authorization.as_deref()) {
            return rejection;
        }
        return next.run(request).await;
    }
    if let Some(token) = bearer_token(authorization.as_deref()) {
        match state.keys.authenticate(token).await {
            Ok(principal) => {
                request.extensions_mut().insert(principal);
            }
            Err(error) => return filter_error(error.status(), &error.message()),
        }
    } else if !is_public(request.method(), &path) {
        return filter_error(StatusCode::UNAUTHORIZED, "Unauthorized");
    }
    next.run(request).await.into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn roles_come_from_authorities_or_plain_strings() {
        let claim =
            json!([{"authority": "ROLE_ADMIN"}, "ROLE_CLIENT", "SCOPE_x", {"authority": 3}]);
        assert_eq!(roles(Some(&claim)), ["ROLE_ADMIN", "ROLE_CLIENT"]);
        assert_eq!(roles(Some(&json!("ROLE_ADMIN"))), Vec::<String>::new());
        assert_eq!(roles(None), Vec::<String>::new());
    }

    #[test]
    fn bearer_tokens_are_extracted_from_the_header() {
        assert_eq!(bearer_token(Some("Bearer abc")), Some("abc"));
        assert_eq!(bearer_token(Some("Bearer ")), Some(""));
        assert_eq!(bearer_token(Some("bearer abc")), None);
        assert_eq!(bearer_token(Some("Basic abc")), None);
        assert_eq!(bearer_token(None), None);
    }

    #[test]
    fn the_service_token_is_checked_and_absent_without_configuration() {
        let token = ServiceToken::new(Some("secret"));
        assert!(token.check(Some("Bearer secret")).is_none());
        for wrong in [None, Some("Bearer other"), Some("secret"), Some("Bearer ")] {
            assert_eq!(
                token.check(wrong).unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let disabled = ServiceToken::new(None);
        assert_eq!(
            disabled.check(Some("Bearer secret")).unwrap().status(),
            StatusCode::NOT_FOUND
        );
    }

    #[test]
    fn public_paths_are_health_docs_metrics_and_tracking() {
        assert!(is_public(&Method::GET, "/actuator/health"));
        assert!(is_public(&Method::POST, "/actuator/health/readiness"));
        assert!(is_public(&Method::GET, "/v3/api-docs/swagger-config"));
        assert!(is_public(&Method::GET, "/api/v1/tracking/1234567890"));
        assert!(!is_public(&Method::POST, "/api/v1/tracking/1234567890"));
        assert!(!is_public(&Method::GET, "/api/v1/tracking/a/b"));
        assert!(!is_public(&Method::GET, "/actuator/info"));
        assert!(is_stock_api("/internal/v1/stock/items/1"));
        assert!(!is_stock_api("/internal/v1/stockpile"));
    }

    #[test]
    fn role_checks_answer_access_denied() {
        let client = Principal {
            username: "client".into(),
            roles: vec!["ROLE_CLIENT".into()],
        };
        assert!(client.require_warehouse().is_err());
        assert!(!client.is_admin());
        let admin = Principal {
            username: "admin".into(),
            roles: vec![ROLE_ADMIN.into()],
        };
        assert!(admin.require_warehouse().is_ok() && admin.require_admin().is_ok());
    }

    #[test]
    fn roles_are_deduplicated_and_the_prefix_is_case_sensitive() {
        let claim =
            json!(["ROLE_ADMIN", {"authority": "ROLE_ADMIN"}, "role_admin", "ROLE_", null, 7]);
        assert_eq!(roles(Some(&claim)), ["ROLE_ADMIN", "ROLE_"]);
        assert_eq!(roles(Some(&json!([]))), Vec::<String>::new());
        assert_eq!(
            roles(Some(&json!({"authority": "ROLE_ADMIN"}))),
            Vec::<String>::new()
        );
    }

    #[test]
    fn warehouse_operators_pass_the_warehouse_check_only() {
        let operator = Principal {
            username: "warehouse".into(),
            roles: vec![ROLE_WAREHOUSE.into()],
        };
        assert!(operator.require_warehouse().is_ok());
        let error = operator.require_admin().unwrap_err();
        assert!(error.is_status(StatusCode::FORBIDDEN));
        assert_eq!(error.message(), "Access denied");
        assert!(operator.require_any(&[]).is_err());
        let nobody = Principal {
            username: "x".into(),
            roles: Vec::new(),
        };
        assert!(nobody.require_any(&[ROLE_ADMIN]).is_err());
    }

    #[test]
    fn more_public_paths() {
        assert!(is_public(&Method::DELETE, "/v3/api-docs"));
        assert!(is_public(&Method::GET, "/v3/api-docs.yaml"));
        assert!(is_public(&Method::POST, "/actuator/prometheus"));
        assert!(is_public(&Method::GET, "/api/v1/tracking/"));
        assert!(!is_public(&Method::HEAD, "/api/v1/tracking/1234567890"));
        assert!(!is_public(&Method::GET, "/actuator/healthz"));
        assert!(!is_public(&Method::GET, "/actuator/prometheus/x"));
        assert!(!is_public(&Method::GET, "/v3/api-docsx"));
        assert!(!is_public(&Method::GET, "/api/v1/tracking"));
        assert!(is_stock_api("/internal/v1/stock"));
        assert!(!is_stock_api("/internal/v1"));
    }

    #[test]
    fn a_blank_service_token_disables_the_stock_api() {
        let blank = ServiceToken::new(Some("   "));
        assert_eq!(
            blank.check(Some("Bearer    ")).unwrap().status(),
            StatusCode::NOT_FOUND
        );
        let token = ServiceToken::new(Some("secret"));
        assert!(token.check(Some("Bearer secret ")).is_some(), "no trimming");
        assert!(token.check(Some("Bearer  secret")).is_some());
    }

    #[test]
    fn digests_compare_equal_only_when_identical() {
        assert!(constant_time_eq(&digest("a"), &digest("a")));
        assert!(!constant_time_eq(&digest("a"), &digest("b")));
        assert!(!constant_time_eq(&digest(""), &digest(" ")));
    }
}
