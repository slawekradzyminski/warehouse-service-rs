//! JSON and identifier formats that must match what Jackson and the JDK produce.

use chrono::{DateTime, NaiveDateTime, Timelike};
use md5::{Digest, Md5};
use uuid::Uuid;

/// `LocalDateTime` as Jackson writes it (`ISO_LOCAL_DATE_TIME`): seconds always, fraction
/// digits only as needed (`2026-11-10T12:00:00`, `2026-11-10T12:00:00.12345`).
#[must_use]
pub fn format_local_date_time(value: NaiveDateTime) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let nanos = value.nanosecond() % 1_000_000_000;
    if nanos == 0 {
        return base;
    }
    let fraction = format!("{nanos:09}");
    format!("{base}.{}", fraction.trim_end_matches('0'))
}

/// Parses a date-time the way Jackson's lenient `LocalDateTime` deserializer does: an ISO
/// local date-time with optional seconds and fraction; a trailing `Z` or offset is converted
/// to UTC.
#[must_use]
pub fn parse_local_date_time(text: &str) -> Option<NaiveDateTime> {
    let text = text.trim();
    for pattern in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"] {
        if let Ok(value) = NaiveDateTime::parse_from_str(text, pattern) {
            return Some(value);
        }
    }
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|value| value.naive_utc())
}

/// `UUID.nameUUIDFromBytes`: the MD5 of the bytes as a version 3 UUID (no namespace).
#[must_use]
pub fn name_uuid_from_bytes(bytes: &[u8]) -> Uuid {
    let mut hash: [u8; 16] = Md5::digest(bytes).into();
    hash[6] = (hash[6] & 0x0f) | 0x30;
    hash[8] = (hash[8] & 0x3f) | 0x80;
    Uuid::from_bytes(hash)
}

/// Java's `String.hashCode()` over UTF-16 code units.
#[must_use]
pub fn java_hash_code(text: &str) -> i32 {
    text.encode_utf16().fold(0i32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(i32::from(unit))
    })
}

/// Serde helpers for `LocalDateTime` fields.
pub mod ldt {
    use chrono::NaiveDateTime;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        value: &NaiveDateTime,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&super::format_local_date_time(*value))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<NaiveDateTime, D::Error> {
        let text = String::deserialize(deserializer)?;
        super::parse_local_date_time(&text)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid date-time {text}")))
    }
}

/// Serde helpers for optional `LocalDateTime` fields (written as `null` when absent).
pub mod ldt_opt {
    use chrono::NaiveDateTime;
    use serde::{Deserialize, Deserializer, Serializer};

    #[allow(clippy::ref_option)] // serde's `with` passes `&Option<T>`
    pub fn serialize<S: Serializer>(
        value: &Option<NaiveDateTime>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(value) => serializer.serialize_str(&super::format_local_date_time(*value)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<NaiveDateTime>, D::Error> {
        match Option::<String>::deserialize(deserializer)? {
            None => Ok(None),
            Some(text) => super::parse_local_date_time(&text)
                .map(Some)
                .ok_or_else(|| serde::de::Error::custom(format!("invalid date-time {text}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_times_print_like_jackson() {
        let at = |text: &str| NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f").unwrap();
        assert_eq!(
            format_local_date_time(at("2026-11-10T12:00:00")),
            "2026-11-10T12:00:00"
        );
        assert_eq!(
            format_local_date_time(at("2026-11-10T12:00:00.123450")),
            "2026-11-10T12:00:00.12345"
        );
        assert_eq!(
            format_local_date_time(at("2026-11-01T09:15:30.123456")),
            "2026-11-01T09:15:30.123456"
        );
    }

    #[test]
    fn lenient_parsing_accepts_what_the_backend_sends() {
        assert!(parse_local_date_time("2026-11-02T10:00:00").is_some());
        assert!(parse_local_date_time("2026-11-02T10:00").is_some());
        assert_eq!(
            parse_local_date_time("2026-11-02T10:00:00.5Z"),
            parse_local_date_time("2026-11-02T10:00:00.5")
        );
        assert!(parse_local_date_time("yesterday").is_none());
    }

    #[test]
    fn name_uuids_match_the_jdk() {
        // UUID.nameUUIDFromBytes("refund-1".getBytes(UTF_8)) in the JDK.
        assert_eq!(
            name_uuid_from_bytes(b"refund-1").to_string(),
            "b17c1d24-068c-32b9-8ce8-36bb72a615e1"
        );
        assert_eq!(name_uuid_from_bytes(b"").get_version_num(), 3);
        // The request ids of returns and purchase-order receipts, captured before the md-5 0.11
        // upgrade (and equal to `md5` of the text with the version 3 bits set).
        assert_eq!(
            name_uuid_from_bytes(b"return-7").to_string(),
            "2311033c-09ca-33a9-914c-2cf8471b895c"
        );
        assert_eq!(
            name_uuid_from_bytes(b"purchase-order-12-6f9619ff-8b86-d011-b42d-00cf4fc964ff")
                .to_string(),
            "6eb6bfb4-7834-31d0-8665-1ecf6cfab5a4"
        );
    }

    #[test]
    fn hash_codes_match_java() {
        assert_eq!(java_hash_code(""), 0);
        assert_eq!(java_hash_code("abc"), 96354);
        assert_eq!(java_hash_code("1234567890"), -2_054_162_789);
    }
}
