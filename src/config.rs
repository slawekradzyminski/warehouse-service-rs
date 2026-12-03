//! Configuration from environment variables and profiles (see README.md, "Configuration").
//!
//! Several names (`SPRING_PROFILES_ACTIVE`, `SPRING_DATASOURCE_*`, `SPRING_ARTEMIS_*`) are kept
//! for compatibility with existing deployments; the duration and boolean spellings they accept
//! are part of that contract.

use std::collections::HashMap;
use std::time::Duration;

/// How commerce events arrive (`EVENTS_TRANSPORT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Feed,
    Broker,
}

/// A password or token: `Debug` prints `"[REDACTED]"`, so printing a configuration (or any
/// struct holding one) never shows the value.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Secret(value.into())
    }

    /// The value, for the one place that has to send it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: Secret,
    pub max_connections: u32,
}

#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Secret,
    pub address: String,
    pub concurrency: usize,
}

#[derive(Debug, Clone)]
pub struct TracingConfig {
    pub enabled: bool,
    pub endpoint: String,
    pub probability: f64,
}

#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one on/off switch per background job"
)]
pub struct Config {
    pub port: u16,
    pub database: DatabaseConfig,
    pub backend_base_url: String,
    pub backend_connect_timeout: Duration,
    pub backend_read_timeout: Duration,
    pub service_token: Secret,
    pub backend_service_token: Option<Secret>,
    pub jwks_refresh_interval: Duration,
    pub events_enabled: bool,
    pub transport: Transport,
    pub poll_interval: Duration,
    pub broker: BrokerConfig,
    pub reconcile_enabled: bool,
    pub reconcile_interval: Duration,
    pub notifications_retry_enabled: bool,
    pub notifications_retry_interval: Duration,
    pub carrier_enabled: bool,
    pub carrier_step_interval: Duration,
    pub stock_import_enabled: bool,
    pub stock_push_retry_enabled: bool,
    pub stock_push_retry_interval: Duration,
    pub reaper_enabled: bool,
    pub reservation_confirm_timeout: Duration,
    pub reaper_interval: Duration,
    pub seed_demo_data: bool,
    pub exposure: Vec<String>,
    pub ecs_logging: bool,
    pub tracing: TracingConfig,
    /// `APP_BUG_MODE`: planted training defects (`crate::bugs`); never on in production.
    pub bug_mode: bool,
}

/// The start-up error when bug mode meets a production deployment.
pub const BUG_MODE_IN_PRODUCTION: &str =
    "APP_BUG_MODE must be off in production: it plants defects for training";

/// The database schema; migrations and queries use it.
pub const SCHEMA: &str = "warehouse";

struct Env<'a> {
    vars: &'a HashMap<String, String>,
}

impl Env<'_> {
    fn get(&self, name: &str) -> Option<&str> {
        self.vars.get(name).map(String::as_str)
    }

    fn string(&self, name: &str, default: &str) -> String {
        self.get(name).unwrap_or(default).to_owned()
    }

    fn duration(&self, name: &str, default: &str) -> Result<Duration, String> {
        let text = self.get(name).unwrap_or(default);
        parse_duration(text).ok_or_else(|| format!("{name}: invalid duration '{text}'"))
    }

    fn boolean(&self, name: &str, default: bool) -> Result<bool, String> {
        match self.get(name) {
            None => Ok(default),
            Some(text) => {
                parse_bool(text).ok_or_else(|| format!("{name}: invalid boolean '{text}'"))
            }
        }
    }

    fn number<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T, String> {
        match self.get(name) {
            None => Ok(default),
            Some(text) => text
                .trim()
                .parse()
                .map_err(|_| format!("{name}: invalid number '{text}'")),
        }
    }
}

impl Config {
    /// Reads the configuration from the process environment.
    ///
    /// # Errors
    /// A missing required value or an unparsable one: start-up fails.
    pub fn from_env() -> Result<Self, String> {
        Self::from_vars(&std::env::vars().collect())
    }

    /// Reads the configuration from a snapshot of environment variables.
    ///
    /// # Errors
    /// See [`Config::from_env`].
    #[expect(
        clippy::too_many_lines,
        reason = "one block per configuration area, read in order"
    )]
    pub fn from_vars(vars: &HashMap<String, String>) -> Result<Self, String> {
        let env = Env { vars };
        // Checked first, so the guard wins over any other configuration error.
        let bug_mode = match env.get("APP_BUG_MODE") {
            Some(text) if text.trim().is_empty() => false,
            _ => env.boolean("APP_BUG_MODE", false)?,
        };
        let production = env
            .get("APP_DEPLOYMENT")
            .is_some_and(|deployment| deployment.trim().eq_ignore_ascii_case("production"));
        if bug_mode && production {
            return Err(BUG_MODE_IN_PRODUCTION.into());
        }
        let profiles: Vec<String> = env
            .get("SPRING_PROFILES_ACTIVE")
            .unwrap_or("")
            .split(',')
            .map(|profile| profile.trim().to_owned())
            .filter(|profile| !profile.is_empty())
            .collect();
        let has = |name: &str| profiles.iter().any(|profile| profile == name);
        let docker = has("docker");
        let demo = has("demo") || has("local");

        let default_db_url = if docker {
            "jdbc:postgresql://postgres:5432/testdb?currentSchema=warehouse"
        } else {
            "jdbc:postgresql://localhost:5432/testdb?currentSchema=warehouse"
        };
        let jdbc = env.string("SPRING_DATASOURCE_URL", default_db_url);
        let (host, port, database) = parse_jdbc_url(&jdbc)?;
        let database_config = DatabaseConfig {
            host,
            port,
            database,
            username: env.string("SPRING_DATASOURCE_USERNAME", "postgres"),
            password: Secret::new(env.string("SPRING_DATASOURCE_PASSWORD", "postgres")),
            max_connections: env.number("SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE", 3)?,
        };

        let service_token = match env.get("WAREHOUSE_SERVICE_TOKEN") {
            Some(token) => token.to_owned(),
            None if docker => {
                return Err("WAREHOUSE_SERVICE_TOKEN is required in the docker profile".into());
            }
            None => "local-warehouse-token".to_owned(),
        };
        if service_token.trim().is_empty() {
            return Err("warehouse.service-token must be configured".into());
        }
        let backend_service_token = match env.get("BACKEND_SERVICE_TOKEN") {
            None if docker => {
                return Err("BACKEND_SERVICE_TOKEN is required in the docker profile".into());
            }
            None => None,
            Some(token) if token.trim().is_empty() => None,
            Some(token) => Some(token.to_owned()),
        };

        let transport_text = env.string("EVENTS_TRANSPORT", "feed");
        let transport = match transport_text.trim().to_lowercase().as_str() {
            "feed" => Transport::Feed,
            "broker" => Transport::Broker,
            _ => {
                return Err(format!(
                    "warehouse.events.transport must be 'feed' or 'broker' but was '{transport_text}'"
                ));
            }
        };
        let (broker_host, broker_port) =
            parse_broker_url(&env.string("SPRING_ARTEMIS_BROKER_URL", "tcp://activemq:61616"))?;

        let default_backend = if docker {
            "http://backend:4001"
        } else {
            "http://localhost:4001"
        };
        let carrier_default = if demo { "PT30S" } else { "PT2M" };
        let exposure = env
            .string(
                "MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE",
                "health,prometheus",
            )
            .split(',')
            .map(|item| item.trim().to_owned())
            .filter(|item| !item.is_empty())
            .collect();

        Ok(Config {
            port: env.number("SERVER_PORT", 4003)?,
            database: database_config,
            backend_base_url: env
                .string("BACKEND_BASE_URL", default_backend)
                .trim_end_matches('/')
                .to_owned(),
            backend_connect_timeout: env.duration("BACKEND_CONNECT_TIMEOUT", "2s")?,
            backend_read_timeout: env.duration("BACKEND_READ_TIMEOUT", "10s")?,
            service_token: Secret::new(service_token),
            backend_service_token: backend_service_token.map(Secret::new),
            jwks_refresh_interval: env.duration("JWT_JWKS_REFRESH_INTERVAL", "10s")?,
            events_enabled: env.boolean("WAREHOUSE_EVENTS_ENABLED", true)?,
            transport,
            poll_interval: env.duration("WAREHOUSE_EVENTS_POLL_INTERVAL", "PT5S")?,
            broker: BrokerConfig {
                host: broker_host,
                port: broker_port,
                user: env.string("SPRING_ARTEMIS_USER", "admin"),
                password: Secret::new(env.string("SPRING_ARTEMIS_PASSWORD", "admin")),
                address: env.string("EVENTS_BROKER_ADDRESS", "awesome.commerce.events"),
                concurrency: env.number("EVENTS_BROKER_CONCURRENCY", 1usize)?.max(1),
            },
            reconcile_enabled: env.boolean("WAREHOUSE_RECONCILE_ENABLED", true)?,
            reconcile_interval: env.duration("WAREHOUSE_RECONCILE_INTERVAL", "PT10M")?,
            notifications_retry_enabled: env
                .boolean("WAREHOUSE_NOTIFICATIONS_RETRY_ENABLED", true)?,
            notifications_retry_interval: env
                .duration("WAREHOUSE_NOTIFICATIONS_RETRY_INTERVAL", "PT30S")?,
            carrier_enabled: env.boolean("WAREHOUSE_CARRIER_ENABLED", true)?,
            carrier_step_interval: env
                .duration("WAREHOUSE_CARRIER_STEP_INTERVAL", carrier_default)?,
            stock_import_enabled: env.boolean("WAREHOUSE_STOCK_IMPORT_ENABLED", true)?,
            stock_push_retry_enabled: env.boolean("WAREHOUSE_STOCK_PUSH_RETRY_ENABLED", true)?,
            stock_push_retry_interval: env
                .duration("WAREHOUSE_STOCK_PUSH_RETRY_INTERVAL", "PT5S")?,
            reaper_enabled: env.boolean("WAREHOUSE_RESERVATION_REAPER_ENABLED", true)?,
            reservation_confirm_timeout: env
                .duration("WAREHOUSE_RESERVATION_CONFIRM_TIMEOUT", "PT2M")?,
            reaper_interval: env.duration("WAREHOUSE_RESERVATION_REAPER_INTERVAL", "PT30S")?,
            seed_demo_data: env.boolean("WAREHOUSE_SEED_DEMO_DATA", demo)?,
            exposure,
            ecs_logging: env
                .get("LOGGING_STRUCTURED_FORMAT_CONSOLE")
                .is_some_and(|format| format.trim().eq_ignore_ascii_case("ecs")),
            tracing: TracingConfig {
                enabled: env.boolean("TRACING_ENABLED", false)?,
                endpoint: env.string("TRACING_OTLP_ENDPOINT", "http://jaeger:4318/v1/traces"),
                probability: env.number("TRACING_SAMPLING_PROBABILITY", 1.0)?,
            },
            bug_mode,
        })
    }

    /// Whether an actuator endpoint is exposed over HTTP.
    #[must_use]
    pub fn exposes(&self, endpoint: &str) -> bool {
        self.exposure
            .iter()
            .any(|item| item == "*" || item == endpoint)
    }
}

/// `jdbc:postgresql://host[:port]/database[?params]` into host, port and database.
fn parse_jdbc_url(url: &str) -> Result<(String, u16, String), String> {
    let rest = url
        .strip_prefix("jdbc:postgresql://")
        .ok_or_else(|| format!("Unsupported datasource URL '{url}'"))?;
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let database = path.split('?').next().unwrap_or("").to_owned();
    // Several hosts may be listed for failover; the first one is used.
    let first = authority.split(',').next().unwrap_or("localhost");
    let (host, port) = split_host_port(first, 5432)?;
    let database = if database.is_empty() {
        "postgres".to_owned()
    } else {
        database
    };
    Ok((host, port, database))
}

/// `tcp://host:port` (Artemis core URL; options after `?` are ignored).
fn parse_broker_url(url: &str) -> Result<(String, u16), String> {
    let rest = url
        .trim()
        .split_once("://")
        .map_or(url.trim(), |(_, rest)| rest);
    let authority = rest.split(['?', '/', ',']).next().unwrap_or(rest);
    split_host_port(authority, 61616)
}

fn split_host_port(authority: &str, default_port: u16) -> Result<(String, u16), String> {
    if let Some(stripped) = authority.strip_prefix('[') {
        let (host, rest) = stripped
            .split_once(']')
            .ok_or_else(|| format!("Invalid host '{authority}'"))?;
        let port = match rest.strip_prefix(':') {
            Some(port) => port
                .parse()
                .map_err(|_| format!("Invalid port in '{authority}'"))?,
            None => default_port,
        };
        return Ok((host.to_owned(), port));
    }
    match authority.rsplit_once(':') {
        Some((host, port)) => Ok((
            host.to_owned(),
            port.parse()
                .map_err(|_| format!("Invalid port in '{authority}'"))?,
        )),
        None => Ok((authority.to_owned(), default_port)),
    }
}

/// Duration formats: ISO-8601 (`PT5S`, `PT0.5S`, `P1D`), the simple form
/// (`10s`, `500ms`, `2m`, `1h`, `1d`, `10us`, `10ns`) or plain milliseconds.
#[must_use]
pub fn parse_duration(text: &str) -> Option<Duration> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let upper = text.to_ascii_uppercase();
    if upper.starts_with('P') || upper.starts_with("-P") || upper.starts_with("+P") {
        return parse_iso_duration(upper.trim_start_matches('+'));
    }
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let value: u64 = number.parse().ok()?;
    Some(match unit.to_ascii_lowercase().as_str() {
        "" | "ms" => Duration::from_millis(value),
        "ns" => Duration::from_nanos(value),
        "us" => Duration::from_micros(value),
        "s" => Duration::from_secs(value),
        "m" => Duration::from_secs(value.checked_mul(60)?),
        "h" => Duration::from_secs(value.checked_mul(3600)?),
        "d" => Duration::from_secs(value.checked_mul(86_400)?),
        _ => return None,
    })
}

fn parse_iso_duration(text: &str) -> Option<Duration> {
    if text.starts_with('-') {
        return None;
    }
    let body = text.strip_prefix('P').filter(|body| !body.is_empty())?;
    let (days_part, time_part) = match body.split_once('T') {
        Some((days, time)) => (days, Some(time)),
        None => (body, None),
    };
    let mut seconds = 0f64;
    if !days_part.is_empty() {
        let days: f64 = days_part.strip_suffix('D')?.parse().ok()?;
        seconds += days * 86_400.0;
    }
    if let Some(mut time) = time_part {
        if time.is_empty() {
            return None;
        }
        for (unit, factor) in [('H', 3600.0), ('M', 60.0), ('S', 1.0)] {
            if let Some(position) = time.find(unit) {
                let value: f64 = time[..position].parse().ok()?;
                seconds += value * factor;
                time = &time[position + 1..];
            }
        }
        if !time.is_empty() {
            return None;
        }
    }
    // try_from also refuses what Duration cannot hold (from_secs_f64 would panic).
    if seconds < 0.0 {
        return None;
    }
    Duration::try_from_secs_f64(seconds).ok()
}

/// Boolean spellings: true/on/yes/1 and false/off/no/0.
fn parse_bool(text: &str) -> Option<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "true" | "on" | "yes" | "1" => Some(true),
        "false" | "off" | "no" | "0" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn durations_accept_iso_and_simple_forms() {
        assert_eq!(parse_duration("PT5S"), Some(Duration::from_secs(5)));
        assert_eq!(parse_duration("PT2M"), Some(Duration::from_secs(120)));
        assert_eq!(parse_duration("pt0.5s"), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("P1D"), Some(Duration::from_hours(24)));
        assert_eq!(parse_duration("10s"), Some(Duration::from_secs(10)));
        assert_eq!(parse_duration("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("5000"), Some(Duration::from_secs(5)));
        assert_eq!(parse_duration("soon"), None);
        assert_eq!(parse_duration("PT"), None);
    }

    #[test]
    fn defaults_suit_a_local_run() {
        let config = Config::from_vars(&vars(&[])).unwrap();
        assert_eq!(config.port, 4003);
        assert_eq!(config.database.host, "localhost");
        assert_eq!(config.database.database, "testdb");
        assert_eq!(config.service_token.expose(), "local-warehouse-token");
        assert!(config.backend_service_token.is_none());
        assert_eq!(config.transport, Transport::Feed);
        assert_eq!(config.carrier_step_interval, Duration::from_secs(120));
        assert!(!config.seed_demo_data);
        assert!(config.exposes("prometheus") && !config.exposes("info"));
    }

    #[test]
    fn debug_output_never_shows_passwords_or_tokens() {
        let config = Config::from_vars(&vars(&[
            ("SPRING_DATASOURCE_PASSWORD", "db-secret-1"),
            ("SPRING_ARTEMIS_PASSWORD", "broker-secret-2"),
            ("WAREHOUSE_SERVICE_TOKEN", "warehouse-secret-3"),
            ("BACKEND_SERVICE_TOKEN", "backend-secret-4"),
        ]))
        .unwrap();
        let printed = format!("{config:?} {config:#?}");
        for secret in [
            "db-secret-1",
            "broker-secret-2",
            "warehouse-secret-3",
            "backend-secret-4",
        ] {
            assert!(!printed.contains(secret), "{secret} printed");
        }
        assert!(printed.contains("password: \"[REDACTED]\""));
        assert_eq!(config.database.password.expose(), "db-secret-1");
    }

    #[test]
    fn the_docker_profile_requires_both_tokens() {
        let error = Config::from_vars(&vars(&[("SPRING_PROFILES_ACTIVE", "docker")])).unwrap_err();
        assert!(error.contains("WAREHOUSE_SERVICE_TOKEN"));
        let config = Config::from_vars(&vars(&[
            ("SPRING_PROFILES_ACTIVE", "docker,demo"),
            ("WAREHOUSE_SERVICE_TOKEN", "a"),
            ("BACKEND_SERVICE_TOKEN", "b"),
            (
                "SPRING_DATASOURCE_URL",
                "jdbc:postgresql://db:6543/shop?currentSchema=warehouse",
            ),
            ("SPRING_ARTEMIS_BROKER_URL", "tcp://toxiproxy:26161"),
        ]))
        .unwrap();
        assert_eq!(config.backend_base_url, "http://backend:4001");
        assert_eq!(
            (config.database.host.as_str(), config.database.port),
            ("db", 6543)
        );
        assert_eq!(config.database.database, "shop");
        assert_eq!(
            (config.broker.host.as_str(), config.broker.port),
            ("toxiproxy", 26161)
        );
        assert!(config.seed_demo_data);
        assert_eq!(config.carrier_step_interval, Duration::from_secs(30));
    }

    #[test]
    fn an_unknown_transport_fails_start_up() {
        let error = Config::from_vars(&vars(&[("EVENTS_TRANSPORT", "kafka")])).unwrap_err();
        assert!(error.contains("'feed' or 'broker'"));
    }

    #[test]
    fn simple_durations_cover_every_unit() {
        assert_eq!(parse_duration("10ns"), Some(Duration::from_nanos(10)));
        assert_eq!(parse_duration("10us"), Some(Duration::from_micros(10)));
        assert_eq!(parse_duration("10MS"), Some(Duration::from_millis(10)));
        assert_eq!(parse_duration("2m"), Some(Duration::from_mins(2)));
        assert_eq!(parse_duration("1h"), Some(Duration::from_hours(1)));
        assert_eq!(parse_duration("1d"), Some(Duration::from_hours(24)));
        assert_eq!(parse_duration("0"), Some(Duration::ZERO));
        assert_eq!(parse_duration("  5s  "), Some(Duration::from_secs(5)));
        for invalid in ["", "   ", "5 s", "1.5s", "-5s", "s", "5w", "10sec"] {
            assert_eq!(parse_duration(invalid), None, "{invalid:?}");
        }
        assert_eq!(
            parse_duration(&format!("{}d", u64::MAX)),
            None,
            "overflow is rejected"
        );
    }

    #[test]
    fn iso_durations_combine_days_hours_minutes_and_seconds() {
        assert_eq!(parse_duration("PT1H30M"), Some(Duration::from_mins(90)));
        assert_eq!(
            parse_duration("PT1M30.5S"),
            Some(Duration::from_millis(90_500))
        );
        assert_eq!(parse_duration("P1DT1H"), Some(Duration::from_hours(25)));
        assert_eq!(parse_duration("+PT5S"), Some(Duration::from_secs(5)));
        assert_eq!(parse_duration("PT0S"), Some(Duration::ZERO));
        for invalid in [
            "-PT5S", "PT-5S", "PT5X", "PTS", "PT1S1M", "P1W", "P1", "PTNaNS",
        ] {
            assert_eq!(parse_duration(invalid), None, "{invalid:?}");
        }
    }

    #[test]
    fn huge_iso_durations_are_rejected_without_panicking() {
        assert_eq!(parse_duration("PT1e30S"), None);
        assert_eq!(parse_duration("P999999999999999D"), None);
    }

    #[test]
    fn a_bare_p_is_not_a_duration() {
        assert_eq!(parse_duration("P"), None);
    }

    #[test]
    fn booleans_accept_on_off_yes_no_and_digits() {
        for text in ["true", "TRUE", " on ", "yes", "1"] {
            assert_eq!(parse_bool(text), Some(true), "{text:?}");
        }
        for text in ["false", "Off", "no", "0"] {
            assert_eq!(parse_bool(text), Some(false), "{text:?}");
        }
        for text in ["", "maybe", "2", "y"] {
            assert_eq!(parse_bool(text), None, "{text:?}");
        }
    }

    #[test]
    fn jdbc_urls_default_the_port_and_database() {
        assert_eq!(
            parse_jdbc_url("jdbc:postgresql://db/shop").unwrap(),
            ("db".to_owned(), 5432, "shop".to_owned())
        );
        assert_eq!(
            parse_jdbc_url("jdbc:postgresql://db:6543").unwrap(),
            ("db".to_owned(), 6543, "postgres".to_owned())
        );
        assert_eq!(
            parse_jdbc_url("jdbc:postgresql://a:1,b:2/shop?ssl=true").unwrap(),
            ("a".to_owned(), 1, "shop".to_owned())
        );
        assert_eq!(
            parse_jdbc_url("jdbc:postgresql://[::1]:5433/shop").unwrap(),
            ("::1".to_owned(), 5433, "shop".to_owned())
        );
        assert_eq!(
            parse_jdbc_url("jdbc:postgresql://[::1]/shop").unwrap(),
            ("::1".to_owned(), 5432, "shop".to_owned())
        );
        assert!(
            parse_jdbc_url("jdbc:mysql://db/shop")
                .unwrap_err()
                .contains("Unsupported datasource URL")
        );
        assert!(
            parse_jdbc_url("jdbc:postgresql://db:port/shop")
                .unwrap_err()
                .contains("Invalid port")
        );
        assert!(
            parse_jdbc_url("jdbc:postgresql://[::1/shop")
                .unwrap_err()
                .contains("Invalid host")
        );
        assert!(parse_jdbc_url("jdbc:postgresql://db:70000/shop").is_err());
    }

    #[test]
    fn broker_urls_ignore_the_scheme_and_options() {
        assert_eq!(
            parse_broker_url("tcp://activemq:61617?ha=true").unwrap(),
            ("activemq".to_owned(), 61617)
        );
        assert_eq!(
            parse_broker_url(" activemq ").unwrap(),
            ("activemq".to_owned(), 61616)
        );
        assert_eq!(
            parse_broker_url("tcp://[::1]:1").unwrap(),
            ("::1".to_owned(), 1)
        );
        assert!(parse_broker_url("tcp://activemq:x").is_err());
    }

    #[test]
    fn tokens_are_trimmed_to_absent_or_rejected_when_blank() {
        let config = Config::from_vars(&vars(&[("BACKEND_SERVICE_TOKEN", "  ")])).unwrap();
        assert!(config.backend_service_token.is_none());
        let error = Config::from_vars(&vars(&[("WAREHOUSE_SERVICE_TOKEN", " ")])).unwrap_err();
        assert_eq!(error, "warehouse.service-token must be configured");
        let error = Config::from_vars(&vars(&[
            ("SPRING_PROFILES_ACTIVE", "docker"),
            ("WAREHOUSE_SERVICE_TOKEN", "a"),
        ]))
        .unwrap_err();
        assert!(error.contains("BACKEND_SERVICE_TOKEN"));
    }

    #[test]
    fn values_are_normalised() {
        let config = Config::from_vars(&vars(&[
            ("EVENTS_TRANSPORT", " BROKER "),
            ("EVENTS_BROKER_CONCURRENCY", "0"),
            ("BACKEND_BASE_URL", "http://backend:4001//"),
            (
                "MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE",
                " health , info ,",
            ),
            ("LOGGING_STRUCTURED_FORMAT_CONSOLE", " ECS "),
            ("SERVER_PORT", " 8080 "),
            ("TRACING_SAMPLING_PROBABILITY", "0.25"),
        ]))
        .unwrap();
        assert_eq!(config.transport, Transport::Broker);
        assert_eq!(config.broker.concurrency, 1, "at least one consumer");
        assert_eq!(config.backend_base_url, "http://backend:4001");
        assert_eq!(config.exposure, ["health", "info"]);
        assert!(config.exposes("info") && !config.exposes("prometheus"));
        assert!(config.ecs_logging);
        assert_eq!(config.port, 8080);
        assert!((config.tracing.probability - 0.25).abs() < f64::EPSILON);
        let everything =
            Config::from_vars(&vars(&[("MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE", "*")]))
                .unwrap();
        assert!(everything.exposes("anything"));
    }

    #[test]
    fn invalid_values_name_the_variable() {
        for (name, value) in [
            ("SERVER_PORT", "abc"),
            ("SERVER_PORT", "70000"),
            ("WAREHOUSE_EVENTS_ENABLED", "maybe"),
            ("WAREHOUSE_EVENTS_POLL_INTERVAL", "soon"),
            ("SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE", "-1"),
            ("TRACING_SAMPLING_PROBABILITY", "high"),
        ] {
            let error = Config::from_vars(&vars(&[(name, value)])).unwrap_err();
            assert!(error.starts_with(name), "{name}={value}: {error}");
            assert!(error.contains(value), "{error}");
        }
        assert!(
            Config::from_vars(&vars(&[("SPRING_DATASOURCE_URL", "postgres://db")]))
                .unwrap_err()
                .contains("Unsupported datasource URL")
        );
    }

    #[test]
    fn the_local_profile_seeds_demo_data_unless_switched_off() {
        let local = Config::from_vars(&vars(&[("SPRING_PROFILES_ACTIVE", " local ")])).unwrap();
        assert!(local.seed_demo_data);
        assert_eq!(local.carrier_step_interval, Duration::from_secs(30));
        assert_eq!(local.backend_base_url, "http://localhost:4001");
        let off = Config::from_vars(&vars(&[
            ("SPRING_PROFILES_ACTIVE", "demo"),
            ("WAREHOUSE_SEED_DEMO_DATA", "false"),
        ]))
        .unwrap();
        assert!(!off.seed_demo_data);
        let unknown =
            Config::from_vars(&vars(&[("SPRING_PROFILES_ACTIVE", "demonstration")])).unwrap();
        assert!(!unknown.seed_demo_data, "profiles match whole names");
    }

    #[test]
    fn the_remaining_defaults() {
        let config = Config::from_vars(&vars(&[])).unwrap();
        assert_eq!(config.database.port, 5432);
        assert_eq!(config.database.username, "postgres");
        assert_eq!(config.database.max_connections, 3);
        assert_eq!(config.backend_connect_timeout, Duration::from_secs(2));
        assert_eq!(config.backend_read_timeout, Duration::from_secs(10));
        assert_eq!(config.poll_interval, Duration::from_secs(5));
        assert_eq!(
            (config.broker.host.as_str(), config.broker.port),
            ("activemq", 61616)
        );
        assert_eq!(config.broker.address, "awesome.commerce.events");
        assert_eq!(config.reconcile_interval, Duration::from_mins(10));
        assert_eq!(config.reservation_confirm_timeout, Duration::from_mins(2));
        assert!(config.events_enabled && config.reaper_enabled && !config.tracing.enabled);
        assert!(!config.ecs_logging);
        assert_eq!(format!("{:?}", Secret::new("x")), "\"[REDACTED]\"");
        assert!(!config.bug_mode);
    }

    #[test]
    fn bug_mode_is_refused_in_production() {
        for deployment in ["production", " Production ", "PRODUCTION"] {
            let error = Config::from_vars(&vars(&[
                ("APP_BUG_MODE", "true"),
                ("APP_DEPLOYMENT", deployment),
            ]))
            .unwrap_err();
            assert_eq!(
                error,
                "APP_BUG_MODE must be off in production: it plants defects for training"
            );
        }
        let first = Config::from_vars(&vars(&[
            ("SPRING_PROFILES_ACTIVE", "docker"),
            ("APP_BUG_MODE", "on"),
            ("APP_DEPLOYMENT", "production"),
        ]))
        .unwrap_err();
        assert_eq!(
            first, BUG_MODE_IN_PRODUCTION,
            "checked before the docker tokens"
        );
        let off = Config::from_vars(&vars(&[
            ("APP_BUG_MODE", "false"),
            ("APP_DEPLOYMENT", "production"),
        ]))
        .unwrap();
        assert!(!off.bug_mode);
    }

    #[test]
    fn bug_mode_is_accepted_outside_production() {
        for (value, deployment) in [
            ("true", ""),
            ("ON", "local"),
            (" yes ", "staging"),
            ("1", ""),
        ] {
            let config = Config::from_vars(&vars(&[
                ("APP_BUG_MODE", value),
                ("APP_DEPLOYMENT", deployment),
                ("SPRING_PROFILES_ACTIVE", "demo"),
            ]))
            .unwrap();
            assert!(config.bug_mode, "{value:?}");
        }
        for value in ["", "  ", "off", "No", "0"] {
            let config = Config::from_vars(&vars(&[("APP_BUG_MODE", value)])).unwrap();
            assert!(!config.bug_mode, "{value:?}");
        }
        let error = Config::from_vars(&vars(&[("APP_BUG_MODE", "maybe")])).unwrap_err();
        assert_eq!(error, "APP_BUG_MODE: invalid boolean 'maybe'");
    }
}
