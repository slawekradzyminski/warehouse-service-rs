//! The service clock: zone-less UTC date-times with microsecond precision, like the Java
//! service's `Clock.tick(..., 1 µs)` in a UTC container. Tests move it forward with
//! [`Clock::advance`] instead of sleeping.

use std::sync::atomic::{AtomicI64, Ordering};

use chrono::{DateTime, NaiveDateTime, TimeDelta, Timelike, Utc};

#[derive(Debug, Default)]
pub struct Clock {
    offset_micros: AtomicI64,
}

impl Clock {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The current UTC date-time, truncated to microseconds.
    #[must_use]
    pub fn now(&self) -> NaiveDateTime {
        let now = Utc::now() + TimeDelta::microseconds(self.offset_micros.load(Ordering::Relaxed));
        truncate_to_micros(now)
    }

    /// Moves the clock forward (tests).
    pub fn advance(&self, by: std::time::Duration) {
        let micros = i64::try_from(by.as_micros()).unwrap_or(i64::MAX);
        self.offset_micros.fetch_add(micros, Ordering::Relaxed);
    }
}

fn truncate_to_micros(now: DateTime<Utc>) -> NaiveDateTime {
    let naive = now.naive_utc();
    let nanos = naive.nanosecond() / 1_000 * 1_000;
    naive.with_nanosecond(nanos).unwrap_or(naive)
}

/// A `std::time::Duration` as a chrono delta (saturating).
#[must_use]
pub fn delta(duration: std::time::Duration) -> TimeDelta {
    TimeDelta::from_std(duration).unwrap_or(TimeDelta::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_clock_ticks_in_microseconds_and_can_be_advanced() {
        let clock = Clock::new();
        let before = clock.now();
        assert_eq!(before.nanosecond() % 1_000, 0);
        clock.advance(std::time::Duration::from_secs(3600));
        assert!(clock.now() - before >= TimeDelta::seconds(3600));
    }

    #[test]
    fn deltas_are_exact_and_saturate() {
        assert_eq!(
            delta(std::time::Duration::from_millis(1500)),
            TimeDelta::milliseconds(1500)
        );
        assert_eq!(delta(std::time::Duration::ZERO), TimeDelta::zero());
        assert_eq!(delta(std::time::Duration::MAX), TimeDelta::MAX);
    }

    #[test]
    fn truncation_drops_only_the_sub_microsecond_part() {
        let at = DateTime::parse_from_rfc3339("2026-11-10T12:00:00.123456789Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(truncate_to_micros(at).nanosecond(), 123_456_000);
    }

    #[test]
    fn advancing_accumulates() {
        let clock = Clock::new();
        let start = clock.now();
        clock.advance(std::time::Duration::from_mins(1));
        clock.advance(std::time::Duration::from_mins(1));
        let moved = clock.now() - start;
        assert!(moved >= TimeDelta::minutes(2) && moved < TimeDelta::minutes(3));
    }
}
