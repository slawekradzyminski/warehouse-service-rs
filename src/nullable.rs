//! Fields that may be missing **or `null`**.
//!
//! `#[serde(default)]` only covers a missing field. Jackson writes unset fields as an explicit
//! `null` and reads `null` into a primitive as its default, so the backend's snapshots may
//! carry `"items": null` or `"quantity": null`. Use these helpers with
//! `#[serde(default, deserialize_with = "...")]`: `default` handles the missing field, the
//! function handles `null`.

use serde::{Deserialize, Deserializer};

/// `null` becomes `T::default()`: `0`, `false`, an empty `Vec` or map.
///
/// # Errors
///
/// Fails like `T` itself for any other value of the wrong type.
pub fn or_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Snapshot {
        #[serde(default, deserialize_with = "super::or_default")]
        items: Vec<i64>,
        #[serde(default, deserialize_with = "super::or_default")]
        quantity: i32,
    }

    #[test]
    fn treats_null_like_a_missing_field() {
        let empty = Snapshot {
            items: vec![],
            quantity: 0,
        };
        assert_eq!(serde_json::from_str::<Snapshot>("{}").unwrap(), empty);
        assert_eq!(
            serde_json::from_str::<Snapshot>(r#"{"items":null,"quantity":null}"#).unwrap(),
            empty
        );
        assert!(serde_json::from_str::<Snapshot>(r#"{"items":"x"}"#).is_err());
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct Flags {
        #[serde(default, deserialize_with = "super::or_default")]
        active: bool,
        #[serde(default, deserialize_with = "super::or_default")]
        labels: std::collections::BTreeMap<String, String>,
        #[serde(default, deserialize_with = "super::or_default")]
        name: String,
    }

    #[test]
    fn null_becomes_false_an_empty_map_or_an_empty_string() {
        let flags: Flags =
            serde_json::from_str(r#"{"active":null,"labels":null,"name":null}"#).unwrap();
        assert_eq!(
            flags,
            Flags {
                active: false,
                labels: std::collections::BTreeMap::new(),
                name: String::new(),
            }
        );
        let set: Flags =
            serde_json::from_str(r#"{"active":true,"labels":{"a":"b"},"name":"x"}"#).unwrap();
        assert!(set.active);
        assert_eq!(set.labels["a"], "b");
        assert!(serde_json::from_str::<Flags>(r#"{"active":"yes"}"#).is_err());
    }
}
