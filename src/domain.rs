//! The enums shared by the database rows, the API and the backend client.
//!
//! Every enum is stored as its upper-case name in a `varchar` column and written to JSON the
//! same way, exactly like the Java enums (`@Enumerated(EnumType.STRING)` and Jackson).

use std::fmt;
use std::str::FromStr;

/// Defines a string-backed enum: `as_str`, `FromStr`, serde and sqlx (as a `varchar`).
macro_rules! string_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum $name {
            $($variant),+
        }

        impl $name {
            /// Every value in declaration order.
            pub const ALL: &'static [$name] = &[$($name::$variant),+];

            #[must_use]
            pub fn as_str(self) -> &'static str {
                match self {
                    $($name::$variant => $text),+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = String;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($text => Ok($name::$variant),)+
                    other => Err(format!(concat!("unknown ", stringify!($name), " {}"), other)),
                }
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = String::deserialize(deserializer)?;
                text.parse().map_err(serde::de::Error::custom)
            }
        }

        impl sqlx::Type<sqlx::Postgres> for $name {
            fn type_info() -> sqlx::postgres::PgTypeInfo {
                <String as sqlx::Type<sqlx::Postgres>>::type_info()
            }

            fn compatible(ty: &sqlx::postgres::PgTypeInfo) -> bool {
                <String as sqlx::Type<sqlx::Postgres>>::compatible(ty)
            }
        }

        impl<'r> sqlx::Decode<'r, sqlx::Postgres> for $name {
            fn decode(value: sqlx::postgres::PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
                let text = <&str as sqlx::Decode<sqlx::Postgres>>::decode(value)?;
                Ok(text.parse()?)
            }
        }

        impl sqlx::Encode<'_, sqlx::Postgres> for $name {
            fn encode_by_ref(
                &self,
                buf: &mut sqlx::postgres::PgArgumentBuffer,
            ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
                <&str as sqlx::Encode<sqlx::Postgres>>::encode(self.as_str(), buf)
            }
        }
    };
}

string_enum!(
    /// One parcel's state.
    ShipmentStatus {
        AwaitingPick => "AWAITING_PICK",
        Picked => "PICKED",
        Packed => "PACKED",
        Shipped => "SHIPPED",
        Delivered => "DELIVERED",
        Cancelled => "CANCELLED",
    }
);

string_enum!(
    /// The backend's one fulfilment state per order.
    FulfilmentState {
        None => "NONE",
        AwaitingPick => "AWAITING_PICK",
        Picked => "PICKED",
        Packed => "PACKED",
        Shipped => "SHIPPED",
        Delivered => "DELIVERED",
        Cancelled => "CANCELLED",
    }
);

string_enum!(
    /// The backend's order status.
    OrderStatus {
        Pending => "PENDING",
        Paid => "PAID",
        Shipped => "SHIPPED",
        Delivered => "DELIVERED",
        Cancelled => "CANCELLED",
    }
);

string_enum!(
    Carrier {
        Inpost => "INPOST",
        Dpd => "DPD",
        Dhl => "DHL",
        Ups => "UPS",
    }
);

string_enum!(
    StockingRole {
        Primary => "PRIMARY",
        Backup => "BACKUP",
    }
);

string_enum!(
    TrackingStatus {
        LabelCreated => "LABEL_CREATED",
        InTransit => "IN_TRANSIT",
        OutForDelivery => "OUT_FOR_DELIVERY",
        DeliveryFailed => "DELIVERY_FAILED",
        Delivered => "DELIVERED",
    }
);

string_enum!(
    NotificationTemplate {
        OrderShipped => "ORDER_SHIPPED",
        OrderDelivered => "ORDER_DELIVERED",
        ReturnUpdated => "RETURN_UPDATED",
        ShipmentOutForDelivery => "SHIPMENT_OUT_FOR_DELIVERY",
        ShipmentDeliveryFailed => "SHIPMENT_DELIVERY_FAILED",
    }
);

string_enum!(
    PurchaseOrderStatus {
        Draft => "DRAFT",
        Submitted => "SUBMITTED",
        PartiallyReceived => "PARTIALLY_RECEIVED",
        Received => "RECEIVED",
        Cancelled => "CANCELLED",
    }
);

string_enum!(
    ItemCondition {
        Resellable => "RESELLABLE",
        Damaged => "DAMAGED",
    }
);

string_enum!(
    ReturnReason {
        Damaged => "DAMAGED",
        WrongItem => "WRONG_ITEM",
        NotAsDescribed => "NOT_AS_DESCRIBED",
        NoLongerNeeded => "NO_LONGER_NEEDED",
    }
);

string_enum!(
    ReturnStatus {
        Requested => "REQUESTED",
        Approved => "APPROVED",
        Rejected => "REJECTED",
        Received => "RECEIVED",
        Refunded => "REFUNDED",
    }
);

string_enum!(
    InventoryMovementType {
        InitialStock => "INITIAL_STOCK",
        AdminAdjustment => "ADMIN_ADJUSTMENT",
        OrderDeducted => "ORDER_DEDUCTED",
        OrderRestored => "ORDER_RESTORED",
        PurchaseReceived => "PURCHASE_RECEIVED",
        ReturnRestocked => "RETURN_RESTOCKED",
    }
);

string_enum!(
    ReservationStatus {
        PendingConfirmation => "PENDING_CONFIRMATION",
        Confirmed => "CONFIRMED",
        Released => "RELEASED",
    }
);

impl Carrier {
    /// Whether the (already trimmed and upper-cased) tracking number has this carrier's format.
    #[must_use]
    pub fn accepts_tracking_number(self, tracking_number: &str) -> bool {
        let digits = |length: usize| {
            tracking_number.len() == length && tracking_number.bytes().all(|b| b.is_ascii_digit())
        };
        match self {
            Carrier::Inpost => digits(24),
            Carrier::Dpd => digits(14),
            Carrier::Dhl => digits(10),
            Carrier::Ups => {
                tracking_number.len() == 18
                    && tracking_number.starts_with("1Z")
                    && tracking_number[2..]
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            }
        }
    }

    #[must_use]
    pub fn tracking_format(self) -> &'static str {
        match self {
            Carrier::Inpost => "24 digits",
            Carrier::Dpd => "14 digits",
            Carrier::Dhl => "10 digits",
            Carrier::Ups => "1Z followed by 16 upper-case letters or digits",
        }
    }
}

impl ShipmentStatus {
    /// The fulfilment state a single parcel status stands for (same names).
    #[must_use]
    pub fn fulfilment_state(self) -> FulfilmentState {
        match self {
            ShipmentStatus::AwaitingPick => FulfilmentState::AwaitingPick,
            ShipmentStatus::Picked => FulfilmentState::Picked,
            ShipmentStatus::Packed => FulfilmentState::Packed,
            ShipmentStatus::Shipped => FulfilmentState::Shipped,
            ShipmentStatus::Delivered => FulfilmentState::Delivered,
            ShipmentStatus::Cancelled => FulfilmentState::Cancelled,
        }
    }
}

impl PurchaseOrderStatus {
    #[must_use]
    pub fn is_open_for_receipt(self) -> bool {
        matches!(
            self,
            PurchaseOrderStatus::Submitted | PurchaseOrderStatus::PartiallyReceived
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracking_numbers_must_match_the_carrier_format() {
        let cases = [
            (Carrier::Inpost, "123456789012345678901234", true),
            (Carrier::Inpost, "12345678901234567890123", false),
            (Carrier::Dpd, "12345678901234", true),
            (Carrier::Dpd, "1234567890123A", false),
            (Carrier::Dhl, "1234567890", true),
            (Carrier::Dhl, "123456789", false),
            (Carrier::Ups, "1Z999AA10123456784", true),
            (Carrier::Ups, "1z999AA10123456784", false),
            (Carrier::Ups, "1Z999aa10123456784", false),
            (Carrier::Ups, "1Z999AA1012345678", false),
        ];
        for (carrier, number, accepted) in cases {
            assert_eq!(
                carrier.accepts_tracking_number(number),
                accepted,
                "{carrier} {number}"
            );
        }
    }

    #[test]
    fn enums_round_trip_through_their_names() {
        for status in ShipmentStatus::ALL {
            assert_eq!(status.as_str().parse::<ShipmentStatus>(), Ok(*status));
            assert_eq!(status.fulfilment_state().as_str(), status.as_str());
        }
        assert!("picked".parse::<ShipmentStatus>().is_err());
    }
}
