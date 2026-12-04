//! The PostgreSQL pool and a Flyway-compatible migrator.
//!
//! Existing databases record their migrations in `warehouse.flyway_schema_history`, Flyway's
//! history table. `sqlx migrate` would keep a different table and re-run `V1` on them, so this
//! module keeps Flyway's format on PostgreSQL: the history table, the schema-creation marker,
//! Flyway's CRC32 checksums and a validation of the applied ones. Flyway itself can still read
//! and validate a database migrated here.

use std::time::{Duration, Instant};

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool, Row};

use crate::config::{DatabaseConfig, SCHEMA};
use crate::json::string_hash;

/// One versioned migration (`V<version>__<description>.sql`).
pub struct Migration {
    pub version: &'static str,
    pub script: &'static str,
    pub sql: &'static str,
}

macro_rules! migration {
    ($version:literal, $file:literal) => {
        Migration {
            version: $version,
            script: $file,
            sql: include_str!(concat!("../migrations/", $file)),
        }
    };
}

/// The schema migrations. Applied scripts are checksummed, so never edit one.
pub const MIGRATIONS: &[Migration] = &[
    migration!("1", "V1__warehouse_schema.sql"),
    migration!("2", "V2__notification_outbox_and_order_locks.sql"),
    migration!("3", "V3__shipment_tracking.sql"),
    migration!("4", "V4__event_feed_consumer.sql"),
    migration!("5", "V5__notification_correlation_ids.sql"),
    migration!("6", "V6__warehouse_locations_and_parcels.sql"),
    migration!("7", "V7__stock_ledger.sql"),
    migration!("8", "V8__parked_events.sql"),
];

impl Migration {
    /// Flyway's description: the file name between `__` and `.sql`, underscores as spaces.
    #[must_use]
    pub fn description(&self) -> String {
        self.script
            .split_once("__")
            .map_or("", |(_, rest)| rest)
            .trim_end_matches(".sql")
            .replace('_', " ")
    }

    /// Flyway's checksum: CRC32 over the UTF-8 bytes of every line without its line break.
    #[must_use]
    pub fn checksum(&self) -> i32 {
        checksum(self.sql)
    }
}

#[must_use]
pub fn checksum(sql: &str) -> i32 {
    let mut crc = crc32fast::Hasher::new();
    let text = sql.strip_prefix('\u{feff}').unwrap_or(sql);
    let mut rest = text;
    while !rest.is_empty() {
        let end = rest.find(['\n', '\r']).unwrap_or(rest.len());
        crc.update(&rest.as_bytes()[..end]);
        rest = &rest[end..];
        if rest.starts_with("\r\n") {
            rest = &rest[2..];
        } else if !rest.is_empty() {
            rest = &rest[1..];
        }
    }
    #[expect(
        clippy::cast_possible_wrap,
        reason = "Flyway stores the CRC as a signed int, bit for bit"
    )]
    let value = crc.finalize() as i32;
    value
}

/// Connection options: the configured database with `search_path` set to the schema.
#[must_use]
pub fn connect_options(config: &DatabaseConfig) -> PgConnectOptions {
    PgConnectOptions::new()
        .host(&config.host)
        .port(config.port)
        .database(&config.database)
        .username(&config.username)
        .password(config.password.expose())
        .options([("search_path", SCHEMA)])
}

/// The pool: at most `max_connections` (3), one idle, idle connections closed after two
/// minutes; a caller waits at most 5 s for a connection.
#[must_use]
pub fn pool(config: &DatabaseConfig) -> PgPool {
    PgPoolOptions::new()
        .max_connections(config.max_connections.max(1))
        .min_connections(1)
        .idle_timeout(Duration::from_secs(120))
        .acquire_timeout(Duration::from_secs(5))
        .connect_lazy_with(connect_options(config))
}

const HISTORY: &str = "flyway_schema_history";

// The migrator's statements format in only `SCHEMA` and `HISTORY`, two compile-time constants;
// every value is bound. That is why they are wrapped in `AssertSqlSafe`.

/// Why the schema could not be migrated (start-up stops).
#[derive(Debug, thiserror::Error)]
pub enum MigrationError {
    #[error("Cannot connect to the database: {0}")]
    Connect(#[source] sqlx::Error),
    #[error("{0}")]
    Database(#[from] sqlx::Error),
    #[error("Detected failed migration to version {version}; repair the schema history")]
    Failed { version: String },
    #[error(
        "Migration checksum mismatch for migration version {version}: applied {applied:?}, local {local}"
    )]
    ChecksumMismatch {
        version: String,
        applied: Option<i32>,
        local: i32,
    },
    #[error("Migration {script} failed: {source}")]
    Script {
        script: &'static str,
        source: sqlx::Error,
    },
}

/// How long start-up keeps trying to reach a database that is not up yet.
pub const STARTUP_CONNECT_DEADLINE: Duration = Duration::from_secs(60);
const FIRST_CONNECT_DELAY: Duration = Duration::from_millis(500);
const MAX_CONNECT_DELAY: Duration = Duration::from_secs(5);

/// Whether a failed connect may succeed later: the server is unreachable (refused, reset,
/// unresolved host, timed out) or still starting up / shutting down (SQLSTATE class 57P).
/// A refused login or an unknown database fails at once.
fn is_transient(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => true,
        sqlx::Error::Database(database) => {
            database.code().is_some_and(|code| code.starts_with("57P"))
        }
        _ => false,
    }
}

/// Connects, retrying transient failures with a doubling delay (0.5 s up to 5 s) until
/// `deadline` has passed; the last error is returned then. A container started next to a
/// fresh PostgreSQL would otherwise exit on its first, refused, connection.
async fn connect_with_retry<T, F, Fut>(deadline: Duration, mut connect: F) -> Result<T, sqlx::Error>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
{
    let started = tokio::time::Instant::now();
    let mut delay = FIRST_CONNECT_DELAY;
    loop {
        match connect().await {
            Ok(connection) => return Ok(connection),
            Err(error) if is_transient(&error) && started.elapsed() + delay <= deadline => {
                tracing::warn!("Database not reachable yet, retrying in {delay:?}: {error}");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_CONNECT_DELAY);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Flyway's advisory lock number for the history table.
fn lock_number() -> i64 {
    77_431_708_279_161 + i64::from(string_hash(&format!("\"{SCHEMA}\".\"{HISTORY}\"")))
}

/// Applies the pending migrations, like `flyway migrate` with `createSchemas` and `validate`.
///
/// # Errors
/// A database failure, or an applied migration whose checksum differs from the local script.
pub async fn migrate(config: &DatabaseConfig) -> Result<(), MigrationError> {
    let options = connect_options(config);
    let mut connection = connect_with_retry(STARTUP_CONNECT_DEADLINE, || {
        PgConnection::connect_with(&options)
    })
    .await
    .map_err(MigrationError::Connect)?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(lock_number())
        .execute(&mut connection)
        .await?;
    let result = migrate_locked(&mut connection).await;
    let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(lock_number())
        .execute(&mut connection)
        .await;
    result
}

#[expect(
    clippy::too_many_lines,
    reason = "Flyway's migrate run (schema and history creation, validation, apply) kept together, in order"
)]
async fn migrate_locked(connection: &mut PgConnection) -> Result<(), MigrationError> {
    let schema_exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)")
            .bind(SCHEMA)
            .fetch_one(&mut *connection)
            .await?;
    let user: String = sqlx::query_scalar("SELECT current_user::text")
        .fetch_one(&mut *connection)
        .await?;
    let history_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
    )
    .bind(SCHEMA)
    .bind(HISTORY)
    .fetch_one(&mut *connection)
    .await
    ?;
    if !history_exists {
        let mut tx = connection.begin().await?;
        if !schema_exists {
            sqlx::raw_sql(AssertSqlSafe(format!("CREATE SCHEMA \"{SCHEMA}\"")))
                .execute(&mut *tx)
                .await?;
        }
        sqlx::raw_sql(AssertSqlSafe(format!(
            "CREATE TABLE \"{SCHEMA}\".\"{HISTORY}\" (\n\
             \x20   \"installed_rank\" INT NOT NULL,\n\
             \x20   \"version\" VARCHAR(50),\n\
             \x20   \"description\" VARCHAR(200) NOT NULL,\n\
             \x20   \"type\" VARCHAR(20) NOT NULL,\n\
             \x20   \"script\" VARCHAR(1000) NOT NULL,\n\
             \x20   \"checksum\" INTEGER,\n\
             \x20   \"installed_by\" VARCHAR(100) NOT NULL,\n\
             \x20   \"installed_on\" TIMESTAMP NOT NULL DEFAULT now(),\n\
             \x20   \"execution_time\" INTEGER NOT NULL,\n\
             \x20   \"success\" BOOLEAN NOT NULL\n\
             );\n\
             ALTER TABLE \"{SCHEMA}\".\"{HISTORY}\" ADD CONSTRAINT \"{HISTORY}_pk\" PRIMARY KEY (\"installed_rank\");\n\
             CREATE INDEX \"{HISTORY}_s_idx\" ON \"{SCHEMA}\".\"{HISTORY}\" (\"success\");"
        )))
        .execute(&mut *tx)
        .await
        ?;
        if !schema_exists {
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO \"{SCHEMA}\".\"{HISTORY}\" (installed_rank, version, description, type, script, \
                 checksum, installed_by, execution_time, success) VALUES (0, NULL, '<< Flyway Schema Creation >>', \
                 'SCHEMA', $1, NULL, $2, 0, true)"
            )))
            .bind(format!("\"{SCHEMA}\""))
            .bind(&user)
            .execute(&mut *tx)
            .await
            ?;
        }
        tx.commit().await?;
        tracing::info!("Created schema history table \"{SCHEMA}\".\"{HISTORY}\"");
    }

    let applied = sqlx::query(AssertSqlSafe(format!(
        "SELECT installed_rank, version, checksum, success FROM \"{SCHEMA}\".\"{HISTORY}\" ORDER BY installed_rank"
    )))
    .fetch_all(&mut *connection)
    .await
    ?;
    let mut next_rank = 1;
    let mut done: Vec<String> = Vec::new();
    for row in &applied {
        let rank: i32 = row.get("installed_rank");
        next_rank = next_rank.max(rank + 1);
        let version: Option<String> = row.get("version");
        let checksum: Option<i32> = row.get("checksum");
        let success: bool = row.get("success");
        let Some(version) = version else { continue };
        if !success {
            return Err(MigrationError::Failed { version });
        }
        if let Some(migration) = MIGRATIONS.iter().find(|m| m.version == version)
            && checksum != Some(migration.checksum())
        {
            return Err(MigrationError::ChecksumMismatch {
                version,
                applied: checksum,
                local: migration.checksum(),
            });
        }
        done.push(version);
    }
    for migration in MIGRATIONS {
        if done.iter().any(|version| version == migration.version) {
            continue;
        }
        let started = Instant::now();
        let mut tx = connection.begin().await?;
        sqlx::raw_sql(migration.sql)
            .execute(&mut *tx)
            .await
            .map_err(|source| MigrationError::Script {
                script: migration.script,
                source,
            })?;
        let millis = i32::try_from(started.elapsed().as_millis()).unwrap_or(i32::MAX);
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO \"{SCHEMA}\".\"{HISTORY}\" (installed_rank, version, description, type, script, \
             checksum, installed_by, execution_time, success) VALUES ($1, $2, $3, 'SQL', $4, $5, $6, $7, true)"
        )))
        .bind(next_rank)
        .bind(migration.version)
        .bind(migration.description())
        .bind(migration.script)
        .bind(migration.checksum())
        .bind(&user)
        .bind(millis)
        .execute(&mut *tx)
        .await
        ?;
        tx.commit().await?;
        tracing::info!(
            "Migrating schema \"{SCHEMA}\" to version \"{} - {}\"",
            migration.version,
            migration.description()
        );
        next_rank += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused() -> sqlx::Error {
        sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionRefused))
    }

    #[tokio::test(start_paused = true)]
    async fn a_database_that_comes_up_late_is_reached_after_doubling_delays() {
        let started = tokio::time::Instant::now();
        let mut calls = 0;
        let connected = connect_with_retry(STARTUP_CONNECT_DEADLINE, || {
            calls += 1;
            let result = if calls < 5 { Err(refused()) } else { Ok(calls) };
            async move { result }
        })
        .await;
        assert_eq!(connected.unwrap(), 5);
        // 0.5 + 1 + 2 + 4 seconds of waiting before the fifth attempt.
        assert_eq!(started.elapsed(), Duration::from_millis(7_500));
    }

    #[tokio::test(start_paused = true)]
    async fn the_delay_stops_growing_at_five_seconds_and_gives_up_at_the_deadline() {
        let started = tokio::time::Instant::now();
        let mut calls = 0;
        let error = connect_with_retry(Duration::from_secs(20), || {
            calls += 1;
            async { Err::<(), _>(refused()) }
        })
        .await
        .unwrap_err();
        assert!(matches!(error, sqlx::Error::Io(_)));
        // Waits 0.5, 1, 2, 4, 5, 5 (17.5 s); one more 5 s wait would pass the 20 s deadline.
        assert_eq!(calls, 7);
        assert_eq!(started.elapsed(), Duration::from_millis(17_500));
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanent_failure_is_returned_without_waiting() {
        let started = tokio::time::Instant::now();
        let mut calls = 0;
        let error = connect_with_retry(STARTUP_CONNECT_DEADLINE, || {
            calls += 1;
            async { Err::<(), _>(sqlx::Error::Configuration("bad url".into())) }
        })
        .await
        .unwrap_err();
        assert!(matches!(error, sqlx::Error::Configuration(_)));
        assert_eq!(calls, 1);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[test]
    fn unreachable_servers_and_pool_timeouts_are_transient() {
        assert!(is_transient(&refused()));
        assert!(is_transient(&sqlx::Error::PoolTimedOut));
        assert!(!is_transient(&sqlx::Error::Protocol(
            "unexpected message".into()
        )));
        assert!(!is_transient(&sqlx::Error::RowNotFound));
    }

    #[test]
    fn migration_errors_keep_their_messages_and_causes() {
        let mismatch = MigrationError::ChecksumMismatch {
            version: "7".into(),
            applied: Some(1),
            local: 2,
        };
        assert_eq!(
            mismatch.to_string(),
            "Migration checksum mismatch for migration version 7: applied Some(1), local 2"
        );
        let script = MigrationError::Script {
            script: "V1__warehouse_schema.sql",
            source: sqlx::Error::PoolTimedOut,
        };
        assert!(
            script
                .to_string()
                .starts_with("Migration V1__warehouse_schema.sql failed: ")
        );
        assert!(std::error::Error::source(&script).is_some());
    }

    #[test]
    fn descriptions_follow_flyway() {
        assert_eq!(MIGRATIONS[0].description(), "warehouse schema");
        assert_eq!(
            MIGRATIONS[5].description(),
            "warehouse locations and parcels"
        );
    }

    #[test]
    fn checksums_match_flyway() {
        // CRC32 over the lines without their breaks, as Flyway computes it.
        let expected = [
            869_533_175,
            584_402_543,
            1_803_435_349,
            -1_792_706_123,
            1_063_821_378,
            1_149_817_792,
            967_496_156,
            -1_673_508_854,
        ];
        let actual: Vec<i32> = MIGRATIONS.iter().map(Migration::checksum).collect();
        assert_eq!(actual, expected);
        assert_eq!(checksum("a\nb\n"), checksum("a\r\nb"));
        assert_eq!(checksum("\u{feff}a\nb"), checksum("a\nb"));
    }

    #[test]
    fn every_migration_has_a_description_and_a_distinct_checksum() {
        let mut checksums: Vec<i32> = MIGRATIONS.iter().map(Migration::checksum).collect();
        checksums.sort_unstable();
        checksums.dedup();
        assert_eq!(checksums.len(), MIGRATIONS.len());
        for migration in MIGRATIONS {
            assert!(!migration.description().is_empty(), "{}", migration.script);
            assert!(!migration.description().contains('_'));
        }
    }

    #[test]
    fn checksums_ignore_line_break_styles_but_not_content() {
        assert_eq!(checksum(""), 0);
        assert_eq!(checksum("\n"), 0);
        assert_eq!(checksum("a\rb"), checksum("a\nb"));
        assert_eq!(checksum("a"), checksum("a\n"));
        assert_eq!(checksum("ab"), checksum("a\nb"), "breaks are not hashed");
        assert_ne!(checksum("a b"), checksum("a\nb"));
        assert_ne!(checksum("SELECT 1;"), checksum("SELECT 2;"));
        assert_eq!(checksum("\u{feff}"), 0);
    }

    #[test]
    fn connection_options_use_the_warehouse_schema() {
        let config = DatabaseConfig {
            host: "db".into(),
            port: 6543,
            database: "shop".into(),
            username: "app".into(),
            password: crate::config::Secret::new("secret"),
            max_connections: 3,
        };
        let options = connect_options(&config);
        assert_eq!(options.get_host(), "db");
        assert_eq!(options.get_port(), 6543);
        assert_eq!(options.get_database(), Some("shop"));
        assert_eq!(options.get_username(), "app");
        assert_eq!(options.get_options(), Some("-c search_path=warehouse"));
    }
}
