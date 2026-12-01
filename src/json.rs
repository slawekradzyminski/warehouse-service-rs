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

    fn at(text: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f").unwrap()
    }

    #[test]
    fn fractions_keep_only_significant_digits_down_to_nanoseconds() {
        assert_eq!(
            format_local_date_time(at("2026-01-01T00:00:00.000000001")),
            "2026-01-01T00:00:00.000000001"
        );
        assert_eq!(
            format_local_date_time(at("2026-01-01T00:00:00.100")),
            "2026-01-01T00:00:00.1"
        );
        assert_eq!(
            format_local_date_time(at("2026-12-31T23:59:59")),
            "2026-12-31T23:59:59"
        );
    }

    #[test]
    fn offsets_are_converted_to_utc_and_whitespace_is_trimmed() {
        assert_eq!(
            parse_local_date_time("2026-11-02T10:00:00+02:00"),
            Some(at("2026-11-02T08:00:00"))
        );
        assert_eq!(
            parse_local_date_time("2026-11-02T23:30:00-01:00"),
            Some(at("2026-11-03T00:30:00"))
        );
        assert_eq!(
            parse_local_date_time("  2026-11-02T10:00:00.25  "),
            Some(at("2026-11-02T10:00:00.25"))
        );
    }

    #[test]
    fn dates_without_a_time_or_with_impossible_values_are_rejected() {
        for text in [
            "",
            "2026-11-02",
            "2026-11-02 10:00:00",
            "2026-02-30T10:00:00",
            "2026-11-02T25:00:00",
            "2026-11-02T10",
            "10:00:00",
        ] {
            assert_eq!(parse_local_date_time(text), None, "{text:?}");
        }
    }

    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Stamped {
        #[serde(with = "ldt")]
        at: NaiveDateTime,
        #[serde(with = "ldt_opt", default)]
        maybe: Option<NaiveDateTime>,
    }

    #[test]
    fn serde_helpers_write_jackson_format_and_read_leniently() {
        let value = Stamped {
            at: at("2026-11-10T12:00:00.500"),
            maybe: None,
        };
        let json = serde_json::to_string(&value).unwrap();
        assert_eq!(json, r#"{"at":"2026-11-10T12:00:00.5","maybe":null}"#);
        assert_eq!(serde_json::from_str::<Stamped>(&json).unwrap(), value);
        let read: Stamped =
            serde_json::from_str(r#"{"at":"2026-11-10T12:00","maybe":"2026-11-10T12:00:00Z"}"#)
                .unwrap();
        assert_eq!(read.maybe, Some(at("2026-11-10T12:00:00")));
        let missing: Stamped = serde_json::from_str(r#"{"at":"2026-11-10T12:00"}"#).unwrap();
        assert_eq!(missing.maybe, None);
        let error = serde_json::from_str::<Stamped>(r#"{"at":"soon"}"#).unwrap_err();
        assert!(error.to_string().contains("invalid date-time soon"));
        assert!(serde_json::from_str::<Stamped>(r#"{"at":"x","maybe":"never"}"#).is_err());
    }

    #[test]
    fn name_uuids_are_version_3_with_the_ietf_variant_for_any_input() {
        for bytes in [&b""[..], b"a", "zażółć gęślą jaźń".as_bytes(), &[0xff; 64]] {
            let id = name_uuid_from_bytes(bytes);
            assert_eq!(id.get_version_num(), 3);
            assert_eq!(id.get_variant(), uuid::Variant::RFC4122);
            assert_eq!(id, name_uuid_from_bytes(bytes), "deterministic");
        }
        assert_ne!(name_uuid_from_bytes(b"a"), name_uuid_from_bytes(b"b"));
    }

    #[test]
    fn hash_codes_use_utf16_units_and_wrap_on_overflow() {
        assert_eq!(java_hash_code("a"), 97);
        assert_eq!(java_hash_code("ä"), 228);
        // U+1F600 is the surrogate pair D83D DE00: 0xD83D * 31 + 0xDE00.
        assert_eq!(java_hash_code("😀"), 0xD83D * 31 + 0xDE00);
        assert_eq!(java_hash_code("polygenelubricants"), i32::MIN);
    }
}
