//! Deterministic PRNG and statistical distribution helpers for reproducible simulations.

/// Fast, deterministic `SplitMix64` / `xoshiro256**` PRNG so simulation results
/// are 100% reproducible across runs and platforms without external crates.
#[derive(Clone, Debug)]
pub struct SimRng {
    state: [u64; 4],
}

impl SimRng {
    pub fn seeded(mut seed: u64) -> Self {
        let mut state = [0_u64; 4];
        for slot in &mut state {
            seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            *slot = z ^ (z >> 31);
        }
        Self { state }
    }

    pub fn next_u64(&mut self) -> u64 {
        let result = self.state[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = self.state[1] << 17;
        self.state[2] ^= self.state[0];
        self.state[3] ^= self.state[1];
        self.state[1] ^= self.state[2];
        self.state[0] ^= self.state[3];
        self.state[2] ^= t;
        self.state[3] = self.state[3].rotate_left(45);
        result
    }

    /// Uniform float in `[0.0, 1.0)`.
    pub fn next_f64(&mut self) -> f64 {
        let bits = self.next_u64() >> 11;
        bits as f64 * (1.0 / (1_u64 << 53) as f64)
    }

    /// Uniform integer in `0..upper` (returns `0` if `upper == 0`).
    pub fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        let upper = upper as u64;
        let zone = u64::MAX - (u64::MAX % upper);
        loop {
            let value = self.next_u64();
            if value < zone {
                return usize::try_from(value % upper).unwrap_or(0);
            }
        }
    }

    /// Uniform integer in `[low, high]`.
    pub fn gen_inclusive(&mut self, low: usize, high: usize) -> usize {
        if high <= low {
            return low;
        }
        low + self.gen_range(high - low + 1)
    }

    /// Exponential inter-arrival duration (in microseconds) for rate `rps`.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn exp_interarrival_us(&mut self, rps: f64) -> u64 {
        if !rps.is_finite() || rps <= 0.0 {
            return 1_000_000;
        }
        let u = (1.0 - self.next_f64()).max(f64::MIN_POSITIVE);
        let secs = -u.ln() / rps;
        (secs * 1_000_000.0).round().max(1.0) as u64
    }

    /// Standard normal variate via Box-Muller transform.
    pub fn next_normal(&mut self) -> f64 {
        let u1 = (1.0 - self.next_f64()).max(f64::MIN_POSITIVE);
        let u2 = self.next_f64();
        (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
    }

    /// Clamped log-normal integer sample.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn log_normal_usize(&mut self, median: f64, sigma: f64, min: usize, max: usize) -> usize {
        let value = (median.max(1.0).ln() + sigma * self.next_normal()).exp();
        (value.round() as usize).clamp(min, max)
    }

    /// Discrete Zipf sample in `0..n` with exponent `alpha > 0`.
    pub fn zipf(&mut self, n: usize, alpha: f64) -> usize {
        if n <= 1 {
            return 0;
        }
        let mut total = 0.0;
        for rank in 1..=n {
            total += 1.0 / (rank as f64).powf(alpha);
        }
        let target = self.next_f64() * total;
        let mut acc = 0.0;
        for rank in 1..=n {
            acc += 1.0 / (rank as f64).powf(alpha);
            if acc >= target {
                return rank - 1;
            }
        }
        n - 1
    }
}
