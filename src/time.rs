use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(not(feature = "sim-clock"))]
pub(crate) type Instant = std::time::Instant;

#[cfg(not(feature = "sim-clock"))]
pub(crate) fn unix_millis() -> u64 {
    real_unix_millis()
}

fn real_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

pub(crate) fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(feature = "sim-clock")]
pub mod sim_clock {
    use std::{
        cmp::Ordering,
        ops::Add,
        sync::{
            Mutex, MutexGuard,
            atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering},
        },
        time::Duration,
    };

    const BASE_NS: u64 = 1_000_000_000_000;
    const BASE_UNIX_MS: u64 = 1_700_000_000_000;

    static ACTIVE: AtomicBool = AtomicBool::new(false);
    static NOW_NS: AtomicU64 = AtomicU64::new(BASE_NS);
    static SIM_LOCK: Mutex<()> = Mutex::new(());

    /// Monotonic timestamp that delegates to `std::time::Instant` unless a
    /// [`SimClockGuard`] is active for deterministic discrete-event simulation.
    #[derive(Clone, Copy, Debug)]
    pub(crate) enum Instant {
        Real(std::time::Instant),
        Sim(u64),
    }

    impl Instant {
        pub(crate) fn now() -> Self {
            if ACTIVE.load(AtomicOrdering::Acquire) {
                Self::Sim(NOW_NS.load(AtomicOrdering::Acquire))
            } else {
                Self::Real(std::time::Instant::now())
            }
        }

        pub(crate) fn elapsed(self) -> Duration {
            match self {
                Self::Real(ts) => ts.elapsed(),
                Self::Sim(ts) => {
                    Duration::from_nanos(NOW_NS.load(AtomicOrdering::Acquire).saturating_sub(ts))
                }
            }
        }

        pub(crate) fn duration_since(self, earlier: Self) -> Duration {
            match (self, earlier) {
                (Self::Real(later), Self::Real(earlier)) => later.duration_since(earlier),
                (Self::Sim(later), Self::Sim(earlier)) => {
                    Duration::from_nanos(later.saturating_sub(earlier))
                }
                _ => Duration::ZERO,
            }
        }

        pub(crate) fn saturating_duration_since(self, earlier: Self) -> Duration {
            match (self, earlier) {
                (Self::Real(later), Self::Real(earlier)) => {
                    later.saturating_duration_since(earlier)
                }
                (Self::Sim(later), Self::Sim(earlier)) => {
                    Duration::from_nanos(later.saturating_sub(earlier))
                }
                _ => Duration::ZERO,
            }
        }

        pub(crate) fn checked_add(self, duration: Duration) -> Option<Self> {
            match self {
                Self::Real(ts) => ts.checked_add(duration).map(Self::Real),
                Self::Sim(ts) => {
                    let nanos = u64::try_from(duration.as_nanos()).ok()?;
                    ts.checked_add(nanos).map(Self::Sim)
                }
            }
        }

        #[cfg(test)]
        pub(crate) fn checked_sub(self, duration: Duration) -> Option<Self> {
            match self {
                Self::Real(ts) => ts.checked_sub(duration).map(Self::Real),
                Self::Sim(ts) => {
                    let nanos = u64::try_from(duration.as_nanos()).ok()?;
                    ts.checked_sub(nanos).map(Self::Sim)
                }
            }
        }
    }

    impl PartialEq for Instant {
        fn eq(&self, other: &Self) -> bool {
            self.cmp(other) == Ordering::Equal
        }
    }

    impl Eq for Instant {}

    impl PartialOrd for Instant {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Instant {
        fn cmp(&self, other: &Self) -> Ordering {
            match (*self, *other) {
                (Self::Real(left), Self::Real(right)) => left.cmp(&right),
                (Self::Sim(left), Self::Sim(right)) => left.cmp(&right),
                (Self::Real(_), Self::Sim(_)) => Ordering::Less,
                (Self::Sim(_), Self::Real(_)) => Ordering::Greater,
            }
        }
    }

    impl Add<Duration> for Instant {
        type Output = Self;

        fn add(self, rhs: Duration) -> Self::Output {
            match self {
                Self::Real(ts) => Self::Real(ts + rhs),
                Self::Sim(ts) => {
                    let nanos = u64::try_from(rhs.as_nanos()).unwrap_or(u64::MAX);
                    Self::Sim(ts.saturating_add(nanos))
                }
            }
        }
    }

    pub(crate) fn unix_millis() -> u64 {
        if ACTIVE.load(AtomicOrdering::Acquire) {
            BASE_UNIX_MS
                + (NOW_NS.load(AtomicOrdering::Acquire).saturating_sub(BASE_NS)) / 1_000_000
        } else {
            super::real_unix_millis()
        }
    }

    /// Activates the deterministic virtual clock for the current simulation and
    /// restores the real system clock when dropped.
    pub struct SimClockGuard {
        _lock: MutexGuard<'static, ()>,
    }

    impl SimClockGuard {
        pub fn start() -> Self {
            let lock = SIM_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            NOW_NS.store(BASE_NS, AtomicOrdering::Release);
            ACTIVE.store(true, AtomicOrdering::Release);
            Self { _lock: lock }
        }

        pub fn now(&self) -> Duration {
            Duration::from_nanos(NOW_NS.load(AtomicOrdering::Acquire).saturating_sub(BASE_NS))
        }

        pub fn set(&self, elapsed: Duration) {
            let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX / 2);
            NOW_NS.store(BASE_NS.saturating_add(nanos), AtomicOrdering::Release);
        }

        pub fn advance(&self, delta: Duration) {
            let nanos = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX / 2);
            NOW_NS.fetch_add(nanos, AtomicOrdering::AcqRel);
        }
    }

    impl Drop for SimClockGuard {
        fn drop(&mut self) {
            ACTIVE.store(false, AtomicOrdering::Release);
        }
    }
}

#[cfg(feature = "sim-clock")]
pub(crate) use sim_clock::{Instant, unix_millis};
