use std::collections::VecDeque;

use estuary_contract::observability::{Counts, Distribution};

pub(super) const RETENTION_SHORT: u64 = 60;
pub(super) const STEP_SHORT: u64 = 1;
pub(super) const RETENTION_MEDIUM: u64 = 900;
pub(super) const STEP_MEDIUM: u64 = 5;
pub(super) const RETENTION_LONG: u64 = 3600;
pub(super) const STEP_LONG: u64 = 15;

const FINE_BUCKET_SECONDS: u64 = 10;
const COARSE_BUCKET_SECONDS: u64 = 60;
const BINS: usize = 124;

pub(super) const LATENCY_COUNT: usize = 8;
pub(super) const LATENCIES: [&str; LATENCY_COUNT] = [
    "ttft",
    "upstream_ttft",
    "duration",
    "ingress",
    "queue",
    "tokenization",
    "tpot",
    "generation_rate",
];

const fn histogram_bounds() -> [f64; BINS] {
    let mut bounds = [0.0; BINS];
    let mut index = 1;
    let mut value = 0.000_5;
    while index < BINS {
        bounds[index] = value;
        value *= 1.15;
        index += 1;
    }
    bounds[BINS - 1] = f64::INFINITY;
    bounds
}
const BOUNDS: [f64; BINS] = histogram_bounds();

#[derive(Clone, Debug)]
pub(super) struct Histogram {
    bins: [u32; BINS],
    sum: f64,
    count: u64,
}
impl Default for Histogram {
    fn default() -> Self {
        Self {
            bins: [0; BINS],
            sum: 0.0,
            count: 0,
        }
    }
}
fn bound(index: usize) -> f64 {
    BOUNDS[index]
}
impl Histogram {
    pub fn observe(&mut self, value: f64) {
        if !value.is_finite() || value < 0.0 {
            return;
        }
        let index = BOUNDS.partition_point(|bound| *bound < value).min(BINS - 1);
        self.bins[index] = self.bins[index].saturating_add(1);
        self.count = self.count.saturating_add(1);
        self.sum += value;
    }
    fn add(&mut self, other: &Self) {
        for (sum, value) in self.bins.iter_mut().zip(other.bins) {
            *sum = sum.saturating_add(value);
        }
        self.sum += other.sum;
        self.count = self.count.saturating_add(other.count);
    }
    fn quantile(&self, fraction: f64) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        let rank = (self.count as f64 * fraction).max(1.0);
        let mut seen: u64 = 0;
        for (index, count) in self.bins.iter().copied().enumerate() {
            let count = u64::from(count);
            if count > 0 && (seen + count) as f64 >= rank {
                if index == BINS - 1 {
                    return None;
                }
                let lower = bound(index.saturating_sub(1));
                return Some(lower + (bound(index) - lower) * (rank - seen as f64) / count as f64);
            }
            seen += count;
        }
        None
    }
    pub fn snapshot(&self) -> Distribution {
        Distribution {
            samples: self.count,
            p50: self.quantile(0.5),
            p95: self.quantile(0.95),
            p99: self.quantile(0.99),
            mean: (self.count > 0).then_some(self.sum / self.count as f64),
            overflow: u64::from(self.bins[BINS - 1]),
        }
    }
}

pub(crate) fn smooth(previous: Option<f64>, sample: Option<f64>, elapsed: f64) -> Option<f64> {
    let sample = sample.filter(|value| value.is_finite() && *value >= 0.0)?;
    Some(previous.map_or(sample, |previous| {
        let alpha = 1.0 - 2.0_f64.powf(-elapsed / 10.0);
        alpha.mul_add(sample, (1.0 - alpha) * previous)
    }))
}

#[derive(Debug)]
struct Bucket {
    tick: u64,
    counts: Counts,
    histograms: [Histogram; LATENCY_COUNT],
}

#[derive(Debug, Default)]
struct BucketRing {
    buckets: VecDeque<Bucket>,
}

impl BucketRing {
    fn expire(&mut self, now: u64, retention: u64) {
        while self
            .buckets
            .front()
            .is_some_and(|bucket| bucket.tick + retention <= now)
        {
            self.buckets.pop_front();
        }
    }

    fn record(
        &mut self,
        now: u64,
        bucket_seconds: u64,
        retention: u64,
        counts: Counts,
        values: [Option<f64>; LATENCY_COUNT],
    ) {
        self.expire(now, retention);
        let tick = now / bucket_seconds * bucket_seconds;
        if self.buckets.back().is_none_or(|bucket| bucket.tick != tick) {
            self.buckets.push_back(Bucket {
                tick,
                counts: Counts::default(),
                histograms: std::array::from_fn(|_| Histogram::default()),
            });
        }
        let bucket = self.buckets.back_mut().expect("current bucket exists");
        bucket.counts.add(counts);
        for (histogram, value) in bucket.histograms.iter_mut().zip(values) {
            if let Some(value) = value {
                histogram.observe(value);
            }
        }
    }

    fn read(
        &self,
        now: f64,
        seconds: u64,
        bucket_seconds: u64,
        created_at: f64,
    ) -> (Counts, [Histogram; LATENCY_COUNT], f64) {
        // Complete bucket boundaries avoid counting observations outside the requested window.
        let lower = ((now - seconds as f64).max(0.0) / bucket_seconds as f64).ceil()
            * bucket_seconds as f64;
        let lower = lower.max(created_at);
        let mut counts = Counts::default();
        let mut histograms: [Histogram; LATENCY_COUNT] =
            std::array::from_fn(|_| Histogram::default());
        for bucket in self
            .buckets
            .iter()
            .rev()
            .take_while(|bucket| (bucket.tick + bucket_seconds) as f64 > lower)
        {
            counts.add(bucket.counts);
            for (sum, value) in histograms.iter_mut().zip(&bucket.histograms) {
                sum.add(value);
            }
        }
        (counts, histograms, (now - lower).max(0.0))
    }
}

#[derive(Debug, Default)]
pub(super) struct Window {
    fine: BucketRing,
    coarse: BucketRing,
}

impl Window {
    pub fn expire(&mut self, now: u64) {
        self.fine.expire(now, RETENTION_MEDIUM);
        self.coarse.expire(now, RETENTION_LONG);
    }

    pub fn record(&mut self, now: u64, counts: Counts, values: [Option<f64>; LATENCY_COUNT]) {
        self.fine
            .record(now, FINE_BUCKET_SECONDS, RETENTION_MEDIUM, counts, values);
        self.coarse
            .record(now, COARSE_BUCKET_SECONDS, RETENTION_LONG, counts, values);
    }

    pub fn read(
        &self,
        now: f64,
        seconds: u64,
        created_at: f64,
    ) -> (Counts, [Histogram; LATENCY_COUNT], f64) {
        if seconds <= RETENTION_MEDIUM {
            self.fine
                .read(now, seconds, FINE_BUCKET_SECONDS, created_at)
        } else {
            self.coarse
                .read(now, seconds, COARSE_BUCKET_SECONDS, created_at)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn time_weighted_smoothing_is_independent_of_poll_frequency() {
        let once = smooth(Some(0.0), Some(100.0), 10.0).unwrap();
        let mut repeated = Some(0.0);
        for _ in 0..10 {
            repeated = smooth(repeated, Some(100.0), 1.0);
        }
        assert!((once - 50.0).abs() < 1e-9);
        assert!((once - repeated.unwrap()).abs() < 1e-9);
        assert!(smooth(repeated, None, 1.0).is_none());
        assert!(smooth(repeated, Some(0.0), 10.0).unwrap() < once);
    }
    #[test]
    fn windows_expire_and_quantiles_merge_observations() {
        let mut window = Window::default();
        for time in 0..1000 {
            window.record(
                time,
                Counts {
                    success: 1,
                    ..Counts::default()
                },
                [Some(0.1); LATENCY_COUNT],
            );
        }
        assert!(window.fine.buckets.len() <= 90);
        assert!(window.coarse.buckets.len() <= 60);
        let (counts, histograms, seconds) = window.read(1000.0, 60, 0.0);
        assert_eq!(counts.success, 60);
        let snap = histograms[0].snapshot();
        assert_eq!(snap.samples, 60);
        assert!((snap.p95.unwrap() - 0.1).abs() < 0.015);
        assert!((snap.p99.unwrap() - 0.1).abs() < 0.015);
        assert!((seconds - 60.0).abs() < 1e-9);
        let (hour_counts, _, _) = window.read(1000.0, 3600, 0.0);
        assert_eq!(hour_counts.success, 1000);
        window.expire(5000);
        assert_eq!(window.read(5000.0, 300, 0.0).0.success, 0);
        assert_eq!(window.read(5000.0, 3600, 0.0).0.success, 0);
    }
}
