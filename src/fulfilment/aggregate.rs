//! The one fulfilment state the backend sees for an order shipped in several parcels
//! (`FulfilmentAggregate`, pure).
//!
//! - Aggregate: `AWAITING_PICK` while every non-cancelled parcel awaits pick, otherwise
//!   `max(PICKED, min over non-cancelled parcels)`; `CANCELLED` when every parcel is cancelled,
//!   `NONE` without parcels.
//! - Mirrored: `max(last mirrored, aggregate)`, so the backend only ever moves forward.
//! - The backend accepts one forward step per call.

use crate::domain::{FulfilmentState, ShipmentStatus};

/// Forward order of the mirrored states; `CANCELLED` is outside it.
const FORWARD: [FulfilmentState; 6] = [
    FulfilmentState::None,
    FulfilmentState::AwaitingPick,
    FulfilmentState::Picked,
    FulfilmentState::Packed,
    FulfilmentState::Shipped,
    FulfilmentState::Delivered,
];

/// Position in the forward order; `CANCELLED` is -1, as `List.indexOf` answers.
fn rank(state: FulfilmentState) -> i32 {
    FORWARD
        .iter()
        .position(|candidate| *candidate == state)
        .and_then(|index| i32::try_from(index).ok())
        .unwrap_or(-1)
}

fn max(left: FulfilmentState, right: FulfilmentState) -> FulfilmentState {
    if rank(left) >= rank(right) {
        left
    } else {
        right
    }
}

#[must_use]
pub fn aggregate(parcels: &[ShipmentStatus]) -> FulfilmentState {
    if parcels.is_empty() {
        return FulfilmentState::None;
    }
    let live: Vec<FulfilmentState> = parcels
        .iter()
        .filter(|status| **status != ShipmentStatus::Cancelled)
        .map(|status| status.fulfilment_state())
        .collect();
    if live.is_empty() {
        return FulfilmentState::Cancelled;
    }
    if live
        .iter()
        .all(|state| *state == FulfilmentState::AwaitingPick)
    {
        return FulfilmentState::AwaitingPick;
    }
    let slowest = live
        .iter()
        .copied()
        .min_by_key(|state| rank(*state))
        .unwrap_or(FulfilmentState::Picked);
    max(FulfilmentState::Picked, slowest)
}

/// The state to mirror: `max(last mirrored, aggregate)`. A cancelled order stays cancelled; an
/// all-cancelled aggregate mirrors nothing.
#[must_use]
pub fn target(
    last_mirrored: Option<FulfilmentState>,
    aggregate: FulfilmentState,
) -> FulfilmentState {
    let last = last_mirrored.unwrap_or(FulfilmentState::None);
    if last == FulfilmentState::Cancelled || aggregate == FulfilmentState::Cancelled {
        return last;
    }
    max(last, aggregate)
}

/// The fulfilment updates that move the backend from `from` to `to`, one step each.
#[must_use]
pub fn steps(from: Option<FulfilmentState>, to: FulfilmentState) -> Vec<FulfilmentState> {
    let start = from.unwrap_or(FulfilmentState::None);
    if start == FulfilmentState::Cancelled || to == FulfilmentState::Cancelled {
        return Vec::new();
    }
    let first = usize::try_from(rank(start) + 1).unwrap_or(0);
    let last = usize::try_from(rank(to) + 1).unwrap_or(0).max(first);
    FORWARD[first..last].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use FulfilmentState as F;
    use ShipmentStatus as S;

    fn parse(parcels: &str) -> Vec<ShipmentStatus> {
        parcels
            .split(',')
            .filter(|p| !p.is_empty())
            .map(|p| p.parse().unwrap())
            .collect()
    }

    #[test]
    fn aggregate_examples() {
        let cases = [
            ("", F::None),
            ("AWAITING_PICK", F::AwaitingPick),
            ("AWAITING_PICK,AWAITING_PICK", F::AwaitingPick),
            ("PICKED,AWAITING_PICK", F::Picked),
            ("PACKED,AWAITING_PICK", F::Picked),
            ("PACKED,PICKED", F::Picked),
            ("PACKED,PACKED", F::Packed),
            ("SHIPPED,PACKED", F::Packed),
            ("SHIPPED,SHIPPED", F::Shipped),
            ("DELIVERED,SHIPPED", F::Shipped),
            ("DELIVERED,DELIVERED", F::Delivered),
            ("DELIVERED,CANCELLED", F::Delivered),
            ("AWAITING_PICK,CANCELLED", F::AwaitingPick),
            ("CANCELLED,CANCELLED", F::Cancelled),
        ];
        for (parcels, expected) in cases {
            assert_eq!(aggregate(&parse(parcels)), expected, "{parcels}");
        }
    }

    #[test]
    fn target_is_the_forward_maximum() {
        assert_eq!(target(None, F::AwaitingPick), F::AwaitingPick);
        assert_eq!(target(Some(F::Packed), F::Picked), F::Packed);
        assert_eq!(target(Some(F::Picked), F::Shipped), F::Shipped);
        assert_eq!(target(Some(F::Cancelled), F::Shipped), F::Cancelled);
        assert_eq!(target(Some(F::Picked), F::Cancelled), F::Picked);
        assert_eq!(target(None, F::Cancelled), F::None);
    }

    #[test]
    fn steps_walk_the_backend_forward_one_state_at_a_time() {
        assert_eq!(steps(None, F::AwaitingPick), [F::AwaitingPick]);
        assert_eq!(
            steps(Some(F::AwaitingPick), F::Packed),
            [F::Picked, F::Packed]
        );
        assert_eq!(steps(Some(F::Packed), F::Picked), Vec::new());
        assert_eq!(steps(Some(F::Packed), F::Packed), Vec::new());
        assert_eq!(steps(Some(F::Cancelled), F::Delivered), Vec::new());
        assert_eq!(steps(Some(F::Picked), F::Cancelled), Vec::new());
    }

    #[test]
    fn random_interleavings_keep_the_backend_forward_only_and_end_delivered() {
        // A small deterministic generator instead of a property-testing dependency.
        let mut seed: u64 = 42;
        let mut next = |bound: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            usize::try_from(seed >> 33).unwrap() % bound
        };
        let route = [
            S::AwaitingPick,
            S::Picked,
            S::Packed,
            S::Shipped,
            S::Delivered,
        ];
        for _ in 0..200 {
            let count = 1 + next(4);
            let mut positions = vec![0usize; count];
            let mut mirrored = Some(F::AwaitingPick);
            while positions.iter().any(|p| *p < route.len() - 1) {
                let parcel = next(count);
                if positions[parcel] == route.len() - 1 {
                    continue;
                }
                positions[parcel] += 1;
                let statuses: Vec<_> = positions.iter().map(|p| route[*p]).collect();
                let goal = target(mirrored, aggregate(&statuses));
                let walked = steps(mirrored, goal);
                assert!(
                    walked.len() <= 1,
                    "one parcel step moves the mirror at most once"
                );
                if let Some(step) = walked.last() {
                    assert!(rank(*step) > rank(mirrored.unwrap()));
                }
                mirrored = Some(goal);
            }
            assert_eq!(mirrored, Some(F::Delivered));
        }
    }

    #[test]
    fn the_aggregate_ignores_parcel_order() {
        let statuses = [S::Delivered, S::AwaitingPick, S::Shipped, S::Cancelled];
        let mut reversed = statuses;
        reversed.reverse();
        assert_eq!(aggregate(&statuses), F::Picked);
        assert_eq!(aggregate(&reversed), F::Picked);
        assert_eq!(aggregate(&[S::Delivered]), F::Delivered);
        assert_eq!(aggregate(&[S::Cancelled]), F::Cancelled);
        assert_eq!(aggregate(&[S::Picked, S::Cancelled]), F::Picked);
    }

    #[test]
    fn a_fresh_order_walks_every_step_to_delivered() {
        assert_eq!(
            steps(None, F::Delivered),
            [
                F::AwaitingPick,
                F::Picked,
                F::Packed,
                F::Shipped,
                F::Delivered
            ]
        );
        assert_eq!(steps(None, F::None), Vec::new());
        assert_eq!(
            steps(Some(F::None), F::Picked),
            [F::AwaitingPick, F::Picked]
        );
        assert_eq!(steps(Some(F::Delivered), F::Delivered), Vec::new());
        assert_eq!(target(None, F::Delivered), F::Delivered);
        assert_eq!(target(Some(F::Delivered), F::AwaitingPick), F::Delivered);
        assert_eq!(target(Some(F::Cancelled), F::Cancelled), F::Cancelled);
    }

    #[test]
    fn cancelled_ranks_below_every_forward_state() {
        assert_eq!(rank(F::Cancelled), -1);
        assert_eq!(rank(F::None), 0);
        assert_eq!(rank(F::Delivered), 5);
        assert_eq!(max(F::Cancelled, F::None), F::None);
        assert_eq!(max(F::Picked, F::Picked), F::Picked);
    }
}
