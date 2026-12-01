//! Allocates order lines to warehouse locations (`ShipmentAllocator`, pure).
//!
//! A line's tier is PRIMARY when some active location stocks its category as PRIMARY,
//! otherwise BACKUP when some active location stocks it as BACKUP; a line no active location
//! stocks fails the allocation with 409. Locations rank by priority, then code. When one active
//! location stocks every line in that line's tier, the highest-ranked such location takes the
//! whole order; otherwise each line goes to the highest-ranked active location stocking it in
//! its tier.

use std::collections::{BTreeSet, HashMap};

use crate::backend::Order;
use crate::domain::StockingRole;
use crate::error::{ApiError, ApiResult};

pub const ANY_CATEGORY: &str = "*";

/// A location with its stocking roles keyed by [`key`] (`"*"` matches any category).
#[derive(Debug, Clone)]
pub struct Location {
    pub code: String,
    pub priority: i32,
    pub active: bool,
    pub roles: HashMap<String, StockingRole>,
}

impl Location {
    /// The role for the category: its own row, else the `"*"` row, else none.
    #[must_use]
    pub fn role_for(&self, category: Option<&str>) -> Option<StockingRole> {
        self.roles
            .get(&key(category))
            .or_else(|| self.roles.get(ANY_CATEGORY))
            .copied()
    }

    #[must_use]
    pub fn stocks(&self, category: Option<&str>) -> bool {
        self.role_for(category).is_some()
    }
}

/// One product of an order with its total quantity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    pub product_id: i64,
    pub product_name: Option<String>,
    pub category: Option<String>,
    pub quantity: i32,
}

/// Lower-cased, trimmed category used as the stocking key; null is the empty string.
#[must_use]
pub fn key(category: Option<&str>) -> String {
    category.unwrap_or("").trim().to_lowercase()
}

fn rank_order(left: &Location, right: &Location) -> std::cmp::Ordering {
    left.priority
        .cmp(&right.priority)
        .then_with(|| left.code.cmp(&right.code))
}

/// Location code to the lines it ships, in location rank order.
///
/// # Errors
/// 409 `No active warehouse location stocks <category>`.
pub fn allocate(lines: &[Line], locations: &[Location]) -> ApiResult<Vec<(String, Vec<Line>)>> {
    let mut active: Vec<&Location> = locations.iter().filter(|l| l.active).collect();
    active.sort_by(|a, b| rank_order(a, b));
    let mut tiers = Vec::with_capacity(lines.len());
    for line in lines {
        tiers.push(tier(line.category.as_deref(), &active)?);
    }
    let serves_all = |location: &Location| {
        lines
            .iter()
            .zip(&tiers)
            .all(|(line, tier)| location.role_for(line.category.as_deref()) == Some(*tier))
    };
    if let Some(whole) = active.iter().find(|location| serves_all(location)) {
        return Ok(vec![(whole.code.clone(), lines.to_vec())]);
    }
    let mut allocation = Vec::new();
    for location in &active {
        let mine: Vec<Line> = lines
            .iter()
            .zip(&tiers)
            .filter(|(line, tier)| {
                active
                    .iter()
                    .find(|l| l.role_for(line.category.as_deref()) == Some(**tier))
                    .is_some_and(|first| first.code == location.code)
            })
            .map(|(line, _)| line.clone())
            .collect();
        if !mine.is_empty() {
            allocation.push((location.code.clone(), mine));
        }
    }
    Ok(allocation)
}

fn tier(category: Option<&str>, active: &[&Location]) -> ApiResult<StockingRole> {
    for role in [StockingRole::Primary, StockingRole::Backup] {
        if active.iter().any(|l| l.role_for(category) == Some(role)) {
            return Ok(role);
        }
    }
    Err(ApiError::conflict(format!(
        "No active warehouse location stocks {}",
        category.unwrap_or("null")
    )))
}

/// Another active location (not `excluded`) that stocks every category and passes
/// `eligible`; ranked by tier (PRIMARY for every category first), then `preferred`, then rank.
pub fn alternative(
    categories: &[Option<String>],
    excluded: &str,
    locations: &[Location],
    eligible: impl Fn(&str) -> bool,
    preferred: impl Fn(&str) -> bool,
) -> Option<String> {
    let primary_for_all = |location: &Location| {
        categories
            .iter()
            .all(|c| location.role_for(c.as_deref()) == Some(StockingRole::Primary))
    };
    locations
        .iter()
        .filter(|l| l.active && l.code != excluded)
        .filter(|l| categories.iter().all(|c| l.stocks(c.as_deref())))
        .filter(|l| eligible(&l.code))
        .min_by(|a, b| {
            (!primary_for_all(a))
                .cmp(&!primary_for_all(b))
                .then_with(|| (!preferred(&a.code)).cmp(&!preferred(&b.code)))
                .then_with(|| rank_order(a, b))
        })
        .map(|l| l.code.clone())
}

/// The order's items merged by product (quantities summed), in first-appearance order.
#[must_use]
pub fn lines(order: &Order) -> Vec<Line> {
    let mut merged: Vec<Line> = Vec::new();
    for item in &order.items {
        match merged.iter_mut().find(|l| l.product_id == item.product_id) {
            Some(line) => line.quantity += item.quantity,
            None => merged.push(Line {
                product_id: item.product_id,
                product_name: item.product_name.clone(),
                category: item.category.clone(),
                quantity: item.quantity,
            }),
        }
    }
    merged
}

/// The distinct categories of some lines in first-appearance order.
#[must_use]
pub fn categories<'a>(categories: impl Iterator<Item = &'a Option<String>>) -> Vec<Option<String>> {
    let mut seen = BTreeSet::new();
    let mut ordered = Vec::new();
    for category in categories {
        if seen.insert(category.clone()) {
            ordered.push(category.clone());
        }
    }
    ordered
}

#[cfg(test)]
mod tests {
    use super::*;
    use StockingRole::{Backup, Primary};

    fn location(
        code: &str,
        priority: i32,
        active: bool,
        roles: &[(&str, StockingRole)],
    ) -> Location {
        Location {
            code: code.into(),
            priority,
            active,
            roles: roles
                .iter()
                .map(|(category, role)| {
                    let category = if *category == ANY_CATEGORY {
                        ANY_CATEGORY.to_owned()
                    } else {
                        key(Some(category))
                    };
                    (category, *role)
                })
                .collect(),
        }
    }

    fn line(product: i64, category: &str, quantity: i32) -> Line {
        Line {
            product_id: product,
            product_name: Some(format!("P{product}")),
            category: Some(category.into()),
            quantity,
        }
    }

    fn demo() -> Vec<Location> {
        vec![
            location("KRK", 1, true, &[("*", Primary), ("Books", Backup)]),
            location("GDN", 2, true, &[("*", Backup), ("Books", Primary)]),
        ]
    }

    fn codes(allocation: &[(String, Vec<Line>)]) -> Vec<(&str, Vec<i64>)> {
        allocation
            .iter()
            .map(|(code, lines)| (code.as_str(), lines.iter().map(|l| l.product_id).collect()))
            .collect()
    }

    #[test]
    fn an_order_one_location_can_ship_entirely_stays_in_one_parcel() {
        let allocation =
            allocate(&[line(1, "Electronics", 1), line(2, "Audio", 2)], &demo()).unwrap();
        assert_eq!(codes(&allocation), [("KRK", vec![1, 2])]);
    }

    #[test]
    fn a_mixed_cart_is_split_by_primary_location_in_rank_order() {
        let allocation =
            allocate(&[line(1, "Books", 1), line(2, "Electronics", 1)], &demo()).unwrap();
        assert_eq!(codes(&allocation), [("KRK", vec![2]), ("GDN", vec![1])]);
    }

    #[test]
    fn an_inactive_location_is_skipped_and_its_backup_takes_over() {
        let mut locations = demo();
        locations[1].active = false;
        let allocation = allocate(
            &[line(1, "Books", 1), line(2, "Electronics", 1)],
            &locations,
        )
        .unwrap();
        assert_eq!(codes(&allocation), [("KRK", vec![1, 2])]);
    }

    #[test]
    fn a_line_no_active_location_stocks_fails_the_allocation() {
        let locations = vec![location("KRK", 1, true, &[("Books", Primary)])];
        let error = allocate(&[line(1, "Garden", 1)], &locations).unwrap_err();
        assert_eq!(
            error.message(),
            "No active warehouse location stocks Garden"
        );
    }

    #[test]
    fn explicit_category_rows_override_the_wildcard_ignoring_case_and_spaces() {
        let locations = demo();
        assert_eq!(locations[1].role_for(Some("  BOOKS ")), Some(Primary));
        assert_eq!(locations[1].role_for(Some("Toys")), Some(Backup));
        assert_eq!(locations[0].role_for(None), Some(Primary));
    }

    #[test]
    fn an_order_without_lines_goes_to_the_first_active_location() {
        assert_eq!(codes(&allocate(&[], &demo()).unwrap()), [("KRK", vec![])]);
    }

    #[test]
    fn ties_are_broken_by_priority_then_code() {
        let locations = vec![
            location("WAW", 1, true, &[("*", Primary)]),
            location("KRK", 1, true, &[("*", Primary)]),
        ];
        assert_eq!(
            codes(&allocate(&[line(1, "X", 1)], &locations).unwrap())[0].0,
            "KRK"
        );
    }

    #[test]
    fn the_alternative_is_ranked_by_tier_then_preference_then_priority() {
        let locations = vec![
            location("KRK", 1, true, &[("*", Primary)]),
            location("GDN", 2, true, &[("*", Backup), ("Books", Primary)]),
            location("WRO", 3, true, &[("*", Backup)]),
        ];
        let books = [Some("Books".to_owned())];
        let toys = [Some("Toys".to_owned())];
        assert_eq!(
            alternative(&books, "KRK", &locations, |_| true, |_| false).as_deref(),
            Some("GDN")
        );
        assert_eq!(
            alternative(&toys, "KRK", &locations, |_| true, |code| code == "WRO").as_deref(),
            Some("WRO")
        );
        assert_eq!(
            alternative(&toys, "KRK", &locations, |_| true, |_| false).as_deref(),
            Some("GDN")
        );
        assert_eq!(
            alternative(&toys, "KRK", &locations, |_| false, |_| false),
            None
        );
    }

    #[test]
    fn keys_are_trimmed_and_lower_cased() {
        assert_eq!(key(Some("  Home & Kitchen ")), "home & kitchen");
        assert_eq!(key(Some("ŻYWNOŚĆ")), "żywność");
        assert_eq!(key(None), "");
        assert_eq!(key(Some("   ")), "");
    }

    #[test]
    fn roles_fall_back_to_the_wildcard_and_absent_rows_stock_nothing() {
        let krk = location("KRK", 1, true, &[("*", Primary), ("Books", Backup)]);
        assert_eq!(krk.role_for(Some("books")), Some(Backup));
        assert_eq!(krk.role_for(Some("Garden")), Some(Primary));
        assert_eq!(krk.role_for(None), Some(Primary));
        let books_only = location("BKS", 1, true, &[("Books", Primary)]);
        assert!(books_only.stocks(Some(" BOOKS ")));
        assert!(!books_only.stocks(Some("Garden")));
        assert!(!books_only.stocks(None));
    }

    #[test]
    fn allocation_failures_name_the_category() {
        let books_only = vec![location("BKS", 1, true, &[("Books", Primary)])];
        let error = allocate(&[line(1, "Garden", 1)], &books_only).unwrap_err();
        assert_eq!(
            error.message(),
            "No active warehouse location stocks Garden"
        );
        let uncategorised = Line {
            category: None,
            ..line(2, "", 1)
        };
        let error = allocate(&[uncategorised], &books_only).unwrap_err();
        assert_eq!(error.message(), "No active warehouse location stocks null");
        let error = allocate(&[line(1, "Books", 1)], &[]).unwrap_err();
        assert!(error.is_status(axum::http::StatusCode::CONFLICT));
    }

    #[test]
    fn every_line_is_allocated_exactly_once() {
        let locations = vec![
            location("A", 1, true, &[("Books", Primary)]),
            location("B", 2, true, &[("Toys", Primary), ("Books", Backup)]),
            location("C", 3, true, &[("Garden", Backup)]),
        ];
        let lines = [
            line(1, "Books", 1),
            line(2, "Toys", 2),
            line(3, "Garden", 3),
            line(4, "Books", 4),
        ];
        let allocation = allocate(&lines, &locations).unwrap();
        assert_eq!(
            codes(&allocation),
            [("A", vec![1, 4]), ("B", vec![2]), ("C", vec![3])]
        );
        let total: usize = allocation.iter().map(|(_, lines)| lines.len()).sum();
        assert_eq!(total, lines.len());
    }

    #[test]
    fn alternatives_respect_exclusion_activity_and_eligibility() {
        let locations = vec![
            location("A", 1, true, &[("*", Primary)]),
            location("B", 2, false, &[("*", Primary)]),
            location("C", 3, true, &[("*", Backup)]),
        ];
        let books = [Some("Books".to_owned())];
        assert_eq!(
            alternative(&books, "A", &locations, |_| true, |_| false).as_deref(),
            Some("C")
        );
        assert_eq!(
            alternative(&books, "A", &locations, |code| code != "C", |_| false),
            None
        );
        assert_eq!(
            alternative(&books, "Z", &locations, |_| true, |_| false).as_deref(),
            Some("A")
        );
        assert_eq!(
            alternative(&[], "A", &locations, |_| true, |_| false).as_deref(),
            Some("C"),
            "no categories: any other active location"
        );
    }

    #[test]
    fn order_items_are_merged_by_product_in_first_appearance_order() {
        let order: Order = serde_json::from_str(
            r#"{"id": 1, "items": [
                {"productId": 2, "productName": "Clean Code", "category": "Books", "quantity": 1},
                {"productId": 1, "productName": "Toaster", "category": "Home", "quantity": 2},
                {"productId": 2, "productName": "Renamed", "category": "Other", "quantity": 3},
                {"productId": 3, "quantity": null}
            ]}"#,
        )
        .unwrap();
        let merged = lines(&order);
        assert_eq!(
            merged
                .iter()
                .map(|l| (l.product_id, l.quantity))
                .collect::<Vec<_>>(),
            [(2, 4), (1, 2), (3, 0)]
        );
        assert_eq!(merged[0].product_name.as_deref(), Some("Clean Code"));
        assert_eq!(merged[0].category.as_deref(), Some("Books"));
        let empty: Order = serde_json::from_str(r#"{"id": 2, "items": null}"#).unwrap();
        assert_eq!(lines(&empty), Vec::new());
    }

    #[test]
    fn categories_are_distinct_in_first_appearance_order() {
        let all = [
            Some("Books".to_owned()),
            None,
            Some("Toys".to_owned()),
            Some("Books".to_owned()),
            None,
        ];
        assert_eq!(
            categories(all.iter()),
            [Some("Books".to_owned()), None, Some("Toys".to_owned())]
        );
        assert_eq!(categories([].iter()), Vec::<Option<String>>::new());
    }
}
