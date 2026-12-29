use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};

use crate::metrics::Metrics;

/// Initial incremental reservation for chunked (unknown `Content-Length`)
/// non-streaming responses when the global buffer has headroom beyond a single
/// maximum response.
const INITIAL_CHUNK_RESERVATION: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResponseBufferSnapshot {
    pub used_bytes: usize,
    pub max_bytes: usize,
    pub waiting_responses: usize,
}

#[derive(Debug)]
pub struct ResponseBufferBudget {
    semaphore: Arc<Semaphore>,
    max_bytes: usize,
    used_bytes: AtomicUsize,
    waiting_responses: AtomicUsize,
    unknown_initial_bytes: AtomicUsize,
    grow_lock: AsyncMutex<()>,
    metrics: Arc<Metrics>,
}

impl ResponseBufferBudget {
    pub fn new(max_bytes: usize, metrics: Arc<Metrics>) -> Arc<Self> {
        Arc::new(Self {
            semaphore: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
            used_bytes: AtomicUsize::new(0),
            waiting_responses: AtomicUsize::new(0),
            unknown_initial_bytes: AtomicUsize::new(0),
            grow_lock: AsyncMutex::new(()),
            metrics,
        })
    }

    pub async fn reserve(self: &Arc<Self>, max_response_bytes: usize) -> ResponseBufferReservation {
        let permit = if max_response_bytes == 0 {
            None
        } else {
            Some(self.acquire_permits(max_response_bytes).await)
        };
        ResponseBufferReservation {
            budget: Arc::clone(self),
            permit,
            unknown_credit: 0,
        }
    }

    /// Reserve buffer budget for a response whose `Content-Length` may or may
    /// not be known upfront.
    ///
    /// - When `content_length` is known, reserves the exact byte count atomically
    ///   (avoiding pessimistic 64 MiB reservations that serialize small JSON responses).
    /// - When `content_length` is absent (chunked transfer), reserves a small
    ///   initial chunk (`64 KiB`) while capping total initial chunked credit to
    ///   `max_bytes - limit` so a serialized grower can never deadlock.
    pub async fn reserve_for_response(
        self: &Arc<Self>,
        content_length: Option<usize>,
        limit: usize,
    ) -> ResponseBufferReservation {
        if let Some(exact) = content_length {
            return self.reserve(exact.min(limit)).await;
        }
        let initial = INITIAL_CHUNK_RESERVATION.min(limit);
        let max_unknown_pool = self.max_bytes.saturating_sub(limit);
        if initial > 0 && initial < limit && max_unknown_pool >= initial {
            let claimed = self
                .unknown_initial_bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    (current.saturating_add(initial) <= max_unknown_pool)
                        .then_some(current + initial)
                })
                .is_ok();
            if claimed {
                let permit = self.acquire_permits(initial).await;
                return ResponseBufferReservation {
                    budget: Arc::clone(self),
                    permit: Some(permit),
                    unknown_credit: initial,
                };
            }
        }
        self.reserve(limit).await
    }

    async fn acquire_permits(self: &Arc<Self>, bytes: usize) -> OwnedSemaphorePermit {
        let permits =
            u32::try_from(bytes).expect("validated response buffer reservation exceeds u32");
        let permit = if let Ok(permit) = Arc::clone(&self.semaphore).try_acquire_many_owned(permits)
        {
            permit
        } else {
            let waiting = self.waiting_responses.fetch_add(1, Ordering::AcqRel) + 1;
            self.metrics.response_buffer_waiters(waiting);
            let waiter = WaiterGuard {
                budget: Arc::clone(self),
            };
            let permit = Arc::clone(&self.semaphore)
                .acquire_many_owned(permits)
                .await
                .expect("response buffer semaphore is never closed");
            drop(waiter);
            permit
        };

        let used = self.used_bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
        self.metrics.response_buffer_bytes(used);
        permit
    }

    fn try_acquire_permits(self: &Arc<Self>, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let permits = u32::try_from(bytes).ok()?;
        let permit = Arc::clone(&self.semaphore)
            .try_acquire_many_owned(permits)
            .ok()?;
        let used = self.used_bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
        self.metrics.response_buffer_bytes(used);
        Some(permit)
    }

    pub fn snapshot(&self) -> ResponseBufferSnapshot {
        ResponseBufferSnapshot {
            used_bytes: self.used_bytes.load(Ordering::Acquire),
            max_bytes: self.max_bytes,
            waiting_responses: self.waiting_responses.load(Ordering::Acquire),
        }
    }
}

struct WaiterGuard {
    budget: Arc<ResponseBufferBudget>,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let waiting = self.budget.waiting_responses.fetch_sub(1, Ordering::AcqRel) - 1;
        self.budget.metrics.response_buffer_waiters(waiting);
    }
}

#[derive(Debug)]
pub struct ResponseBufferReservation {
    budget: Arc<ResponseBufferBudget>,
    permit: Option<OwnedSemaphorePermit>,
    unknown_credit: usize,
}

impl ResponseBufferReservation {
    pub fn reserved_bytes(&self) -> usize {
        self.permit
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits)
    }

    /// Ensure at least `needed_bytes` (capped at `limit`) are reserved for an
    /// incrementally read chunked response. Uses a lock-free fast path while
    /// keeping total growable chunked reservations `<= max_bytes - limit`, and
    /// upgrades once to `limit` under a single serialized grower when the
    /// growable pool is full, guaranteeing deadlock freedom.
    pub async fn ensure_capacity(&mut self, needed_bytes: usize, limit: usize) {
        let current = self.reserved_bytes();
        if needed_bytes <= current {
            return;
        }
        let target = needed_bytes.max(current.saturating_mul(2)).min(limit);
        let delta = target.saturating_sub(current);
        if delta == 0 {
            return;
        }
        let max_unknown_pool = self.budget.max_bytes.saturating_sub(limit);
        if target < limit && self.unknown_credit > 0 {
            let claimed = self
                .budget
                .unknown_initial_bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    (used.saturating_add(delta) <= max_unknown_pool).then_some(used + delta)
                })
                .is_ok();
            if claimed {
                if let Some(extra) = self.budget.try_acquire_permits(delta) {
                    self.unknown_credit = self.unknown_credit.saturating_add(delta);
                    self.merge_permit(extra);
                    return;
                }
                self.budget
                    .unknown_initial_bytes
                    .fetch_sub(delta, Ordering::AcqRel);
            }
        }
        let budget = Arc::clone(&self.budget);
        let _guard = budget.grow_lock.lock().await;
        let current = self.reserved_bytes();
        let delta = limit.saturating_sub(current);
        if delta > 0 {
            let extra = budget.acquire_permits(delta).await;
            self.merge_permit(extra);
        }
        // Now holding the full `limit`; this reservation will never grow again.
        self.release_unknown_credit();
    }

    fn merge_permit(&mut self, extra: OwnedSemaphorePermit) {
        if let Some(permit) = self.permit.as_mut() {
            permit.merge(extra);
        } else {
            self.permit = Some(extra);
        }
    }

    fn release_unknown_credit(&mut self) {
        if self.unknown_credit > 0 {
            let credit = std::mem::take(&mut self.unknown_credit);
            self.budget
                .unknown_initial_bytes
                .fetch_sub(credit, Ordering::AcqRel);
        }
    }

    pub fn shrink_to(&mut self, actual_bytes: usize) {
        self.release_unknown_credit();
        let Some(permit) = self.permit.as_mut() else {
            return;
        };
        let unused = permit.num_permits().saturating_sub(actual_bytes);
        if unused == 0 {
            return;
        }
        drop(
            permit
                .split(unused)
                .expect("unused response buffer permits are available"),
        );
        let used = self.budget.used_bytes.fetch_sub(unused, Ordering::AcqRel) - unused;
        self.budget.metrics.response_buffer_bytes(used);
    }
}

impl Drop for ResponseBufferReservation {
    fn drop(&mut self) {
        self.release_unknown_credit();
        let permits = self.permit.take().map_or(0, |permit| {
            let permits = permit.num_permits();
            drop(permit);
            permits
        });
        if permits > 0 {
            let used = self.budget.used_bytes.fetch_sub(permits, Ordering::AcqRel) - permits;
            self.budget.metrics.response_buffer_bytes(used);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reservation_waits_and_releases_actual_bytes() {
        let budget = ResponseBufferBudget::new(16, Metrics::new());
        let mut first = budget.reserve(16).await;
        assert_eq!(budget.snapshot().used_bytes, 16);

        first.shrink_to(8);
        assert_eq!(budget.snapshot().used_bytes, 8);

        let pending = tokio::spawn({
            let budget = Arc::clone(&budget);
            async move { budget.reserve(16).await }
        });
        tokio::task::yield_now().await;
        assert_eq!(budget.snapshot().waiting_responses, 1);

        drop(first);
        let second = pending.await.unwrap();
        assert_eq!(budget.snapshot().used_bytes, 16);
        drop(second);
        assert_eq!(budget.snapshot().used_bytes, 0);
    }

    #[tokio::test]
    async fn smaller_reservations_do_not_bypass_waiting_responses() {
        let budget = ResponseBufferBudget::new(16, Metrics::new());
        let mut first = budget.reserve(12).await;
        let mut large = Box::pin(budget.reserve(8));
        assert!(futures_util::poll!(&mut large).is_pending());
        let mut small = Box::pin(budget.reserve(4));
        assert!(futures_util::poll!(&mut small).is_pending());
        assert_eq!(budget.snapshot().waiting_responses, 2);

        first.shrink_to(8);
        let large = large.await;
        assert_eq!(budget.snapshot().used_bytes, 16);
        assert!(futures_util::poll!(&mut small).is_pending());
        drop(large);
        let small = small.await;
        assert_eq!(budget.snapshot().waiting_responses, 0);
        assert_eq!(budget.snapshot().used_bytes, 12);
        drop((small, first));
        assert_eq!(budget.snapshot().used_bytes, 0);
    }

    #[tokio::test]
    async fn cancelling_a_reservation_removes_its_waiter() {
        let budget = ResponseBufferBudget::new(16, Metrics::new());
        let first = budget.reserve(16).await;
        let mut pending = Box::pin(budget.reserve(16));
        assert!(futures_util::poll!(&mut pending).is_pending());
        assert_eq!(budget.snapshot().waiting_responses, 1);
        drop(pending);
        assert_eq!(budget.snapshot().waiting_responses, 0);
        assert_eq!(budget.snapshot().used_bytes, 16);
        drop(first);
        assert_eq!(budget.snapshot().used_bytes, 0);
    }

    #[tokio::test]
    async fn exact_and_chunked_reservations_avoid_pessimistic_serialization() {
        let budget = ResponseBufferBudget::new(256 * 1024, Metrics::new());
        // With limit=64KiB and max=256KiB, old reserve(limit) allowed only 4 concurrent;
        // exact Content-Length allows many small responses simultaneously.
        let mut exact_holds = Vec::new();
        for _ in 0..32 {
            exact_holds.push(budget.reserve_for_response(Some(1024), 64 * 1024).await);
        }
        assert_eq!(budget.snapshot().used_bytes, 32 * 1024);
        assert_eq!(budget.snapshot().waiting_responses, 0);
        drop(exact_holds);
        assert_eq!(budget.snapshot().used_bytes, 0);

        // Unknown-length chunked responses start with 64KiB and grow incrementally.
        let mut chunked = budget.reserve_for_response(None, 128 * 1024).await;
        assert_eq!(chunked.reserved_bytes(), 64 * 1024);
        chunked.ensure_capacity(96 * 1024, 128 * 1024).await;
        assert!(chunked.reserved_bytes() >= 96 * 1024);
        chunked.shrink_to(96 * 1024);
        assert_eq!(budget.snapshot().used_bytes, 96 * 1024);
        drop(chunked);
        assert_eq!(budget.snapshot().used_bytes, 0);
        assert_eq!(budget.unknown_initial_bytes.load(Ordering::Acquire), 0);
    }
}
