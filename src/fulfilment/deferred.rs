//! Backend calls made outside database transactions.
//!
//! A write that has to move the backend (release, a transition that advances the order's
//! aggregate, a warehouse cancellation) first runs its transaction up to the point where the
//! call is needed. Instead of calling there, it returns [`TxError::Call`]: the transaction rolls
//! back and gives its connection back to the pool, the call is made with no connection held, the
//! state the backend reached is recorded in `order_locks.mirrored_state` in a short transaction
//! of its own, and the work runs again. On the second run the backend already has the state, so
//! nothing is called and the local change is persisted.
//!
//! Between the two runs the order's row lock is not held. [`OrderGuards`] keeps every write to
//! one order's parcels in this process strictly one after the other across both runs, so the
//! second run sees exactly the state the first one validated. The second run still locks the
//! `order_locks` row and the parcel row and validates again, so a writer outside this process
//! cannot slip through unnoticed: it either finds nothing left to call or asks for the next call.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use axum::http::StatusCode;
use tokio::sync::OwnedMutexGuard;

use crate::AppState;
use crate::domain::{FulfilmentState, ShipmentStatus};
use crate::dto::finish;
use crate::error::{ApiError, ApiResult, TxError, TxResult};
use crate::fulfilment::aggregate;
use crate::fulfilment::store;

/// Rounds of "run, call the backend, run again" before giving up; two are enough unless another
/// process keeps changing the order.
const MAX_ROUNDS: usize = 4;

/// A backend call a transaction needs, made after it rolled back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingCall {
    /// Moves the order's fulfilment forward one step per call, then records `target`.
    Mirror {
        order_id: i64,
        steps: Vec<FulfilmentState>,
        target: FulfilmentState,
    },
    /// The release: the backend moves to `AWAITING_PICK`. A 503 that reached the backend counts
    /// as success.
    Release { order_id: i64 },
    /// The warehouse cancellation; a 409 for an order already cancelled counts as success.
    WarehouseCancel { order_id: i64 },
}

impl From<PendingCall> for TxError {
    fn from(call: PendingCall) -> Self {
        TxError::Call(Box::new(call))
    }
}

/// One async mutex per order with writes in flight; entries go away with their last user.
#[derive(Default)]
pub struct OrderGuards {
    guards: Mutex<HashMap<i64, Weak<tokio::sync::Mutex<()>>>>,
}

/// Exclusive right to write an order's parcels in this process.
pub type OrderGuard = OwnedMutexGuard<()>;

impl OrderGuards {
    /// Waits until no other write to `order_id` runs in this process. Never call it while
    /// holding a pooled connection or another order's guard.
    pub async fn lock(&self, order_id: i64) -> OrderGuard {
        let mutex = {
            let mut guards = self.guards.lock().unwrap_or_else(PoisonError::into_inner);
            guards.retain(|_, guard| guard.strong_count() > 0);
            if let Some(existing) = guards.get(&order_id).and_then(Weak::upgrade) {
                existing
            } else {
                let fresh = Arc::new(tokio::sync::Mutex::new(()));
                guards.insert(order_id, Arc::downgrade(&fresh));
                fresh
            }
        };
        mutex.lock_owned().await
    }

    /// Orders with a guard alive (for tests).
    #[must_use]
    pub fn live(&self) -> usize {
        self.guards
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|guard| guard.strong_count() > 0)
            .count()
    }
}

/// The guard of the order a parcel belongs to (a parcel never changes its order); `None` for an
/// unknown parcel, which the work then answers with its usual 404 and validation order.
///
/// # Errors
/// Database failures.
pub async fn guard_parcel(state: &AppState, parcel_id: i64) -> ApiResult<Option<OrderGuard>> {
    let order_id = {
        let mut conn = state.pool.acquire().await?;
        store::order_id_of(&mut conn, parcel_id).await?
    };
    Ok(match order_id {
        Some(order_id) => Some(state.order_guards.lock(order_id).await),
        None => None,
    })
}

/// A transaction handed to the work of [`run`] and back.
pub type Tx = sqlx::Transaction<'static, sqlx::Postgres>;

/// Runs `work` in a transaction. Whenever it asks for a backend call, the transaction is rolled
/// back, the call is made without a connection, and `work` runs again in a new transaction.
///
/// `work` takes the transaction by value and hands it back with its result, which keeps its
/// future free of higher-ranked borrows (and so `Send` for the handlers):
///
/// ```text
/// deferred::run(state, |mut tx| async move {
///     let result = transition(state, &mut tx, ...).await;
///     (tx, result)
/// })
/// ```
///
/// # Errors
/// The work's error, a failed backend call, or 409 when the order kept changing.
pub async fn run<T, F, Fut>(state: &AppState, mut work: F) -> ApiResult<T>
where
    F: FnMut(Tx) -> Fut,
    Fut: Future<Output = (Tx, TxResult<T>)>,
{
    for _ in 0..MAX_ROUNDS {
        let tx = state.pool.begin().await?;
        let (tx, result) = work(tx).await;
        match result {
            Err(TxError::Call(call)) => {
                let _ = tx.rollback().await;
                perform(state, *call).await?;
            }
            other => return finish(tx, other).await,
        }
    }
    tracing::warn!("Gave up after {MAX_ROUNDS} rounds: the order kept changing concurrently");
    Err(ApiError::conflict(
        "The shipment was changed concurrently; try again",
    ))
}

/// Makes the call and records what the backend has now.
async fn perform(state: &AppState, call: PendingCall) -> ApiResult<()> {
    match call {
        PendingCall::Mirror {
            order_id,
            steps,
            target,
        } => {
            let mut reached = None;
            for step in steps {
                if let Err(error) = state.backend.update_fulfilment(order_id, step).await {
                    if let Some(reached) = reached {
                        record(state, order_id, reached).await?;
                    }
                    return Err(conflict_of_cancelled_order(state, order_id, error).await?);
                }
                reached = Some(step);
            }
            record(state, order_id, target).await
        }
        PendingCall::Release { order_id } => {
            if let Err(error) = state
                .backend
                .update_fulfilment(order_id, FulfilmentState::AwaitingPick)
                .await
            {
                let reached =
                    error.is_status(StatusCode::SERVICE_UNAVAILABLE)
                        && state.backend.get_order(order_id).await.is_ok_and(|o| {
                            o.fulfilment_state == Some(FulfilmentState::AwaitingPick)
                        });
                if !reached {
                    return Err(error);
                }
                tracing::warn!(
                    "Release of order {order_id} reached the backend although the call failed; keeping the parcels"
                );
            }
            record_exactly(state, order_id, FulfilmentState::AwaitingPick).await
        }
        PendingCall::WarehouseCancel { order_id } => {
            if let Err(error) = state.backend.warehouse_cancel(order_id).await
                && (!error.is_status(StatusCode::CONFLICT)
                    || state.backend.get_order(order_id).await?.fulfilment_state
                        != Some(FulfilmentState::Cancelled))
            {
                return Err(error);
            }
            // Cancelled on the backend: by this call, a retried cancel or the customer.
            record_exactly(state, order_id, FulfilmentState::Cancelled).await
        }
    }
}

/// Records that the backend reached `state` (forward only; a cancelled order stays cancelled).
async fn record(state: &AppState, order_id: i64, reached: FulfilmentState) -> ApiResult<()> {
    let mut tx = state.pool.begin().await?;
    let result = async {
        let mut lock = store::lock_order(&mut tx, order_id).await?;
        let mirrored = aggregate::target(lock.mirrored_state, reached);
        store::set_mirrored(&mut tx, &mut lock, mirrored).await?;
        Ok(())
    }
    .await;
    finish(tx, result).await
}

/// Records `reached` as the mirrored state, whatever was recorded before.
async fn record_exactly(
    state: &AppState,
    order_id: i64,
    reached: FulfilmentState,
) -> ApiResult<()> {
    let mut tx = state.pool.begin().await?;
    let result = async {
        let mut lock = store::lock_order(&mut tx, order_id).await?;
        store::set_mirrored(&mut tx, &mut lock, reached).await?;
        Ok(())
    }
    .await;
    finish(tx, result).await
}

/// A 409 from the backend whose order turns out CANCELLED: every unpacked parcel follows it
/// (committed) and the caller gets 409 "Order was cancelled by the customer". Any other failure
/// is returned as it is.
async fn conflict_of_cancelled_order(
    state: &AppState,
    order_id: i64,
    failure: ApiError,
) -> ApiResult<ApiError> {
    if !failure.is_status(StatusCode::CONFLICT) {
        return Ok(failure);
    }
    let backend = state.backend.get_order(order_id).await?;
    if backend.fulfilment_state != Some(FulfilmentState::Cancelled) {
        return Ok(failure);
    }
    let mut tx = state.pool.begin().await?;
    let result = async {
        let mut lock = store::lock_order(&mut tx, order_id).await?;
        for mut parcel in store::by_order(&mut tx, order_id).await? {
            if matches!(
                parcel.status,
                ShipmentStatus::AwaitingPick | ShipmentStatus::Picked
            ) {
                crate::fulfilment::service::follow_cancellation(state, &mut tx, &mut parcel)
                    .await?;
            }
        }
        store::set_mirrored(&mut tx, &mut lock, FulfilmentState::Cancelled).await?;
        Ok(())
    }
    .await;
    finish(tx, result).await?;
    Ok(ApiError::conflict(
        crate::fulfilment::service::CANCELLED_BY_CUSTOMER,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_order_is_written_by_one_task_at_a_time() {
        let guards = Arc::new(OrderGuards::default());
        let first = guards.lock(7).await;
        let waiting = {
            let guards = guards.clone();
            tokio::spawn(async move {
                let _second = guards.lock(7).await;
            })
        };
        let other = guards.lock(8).await;
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        drop(first);
        waiting.await.unwrap();
        drop(other);
        assert_eq!(guards.live(), 0);
    }

    #[test]
    fn a_pending_call_rolls_the_transaction_back() {
        let error: TxError = PendingCall::Release { order_id: 1 }.into();
        assert!(
            matches!(error, TxError::Call(call) if *call == PendingCall::Release { order_id: 1 })
        );
    }
}
