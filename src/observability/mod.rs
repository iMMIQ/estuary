//! Bounded in-memory operational statistics, independent of optional session logging.
mod request;
mod window;

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

pub use estuary_contract::observability::{
    Counts, Distribution, Peaks, Point, PointEvents, PointLatency, Pressure, Rate, Rates,
    ScopeSnapshot, Snapshot, WindowRates,
};
use parking_lot::{Mutex, RwLock};

use crate::{
    config::ProviderKind,
    node::{EngineTelemetry, NodeSnapshot},
    time::unix_millis,
};
pub use request::Observation;
pub(crate) use request::{Delivery, FailureKind, Outcome};
pub(crate) use window::smooth;
use window::{
    Histogram, LATENCIES, LATENCY_COUNT, RETENTION_LONG, RETENTION_MEDIUM, RETENTION_SHORT,
    STEP_LONG, STEP_MEDIUM, STEP_SHORT, Window,
};

const MAX_SCOPES_PER_KIND: usize = 32;

#[derive(Debug, Default)]
struct HistoryRing {
    points: VecDeque<Point>,
}

impl HistoryRing {
    fn clear_on_clock_jump(&mut self, at_unix_ms: u64) {
        if self
            .points
            .back()
            .is_some_and(|point| point.at_unix_ms > at_unix_ms)
        {
            self.points.clear();
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_sample(
        &mut self,
        step_seconds: u64,
        retention_seconds: u64,
        at_unix_ms: u64,
        rates: Rates,
        latency: PointLatency,
        delta: Counts,
        cache_hit_ratio: Option<f64>,
        pressure: &Pressure,
        engine: &EngineTelemetry,
        peak_active: usize,
    ) {
        self.clear_on_clock_jump(at_unix_ms);
        let step_ms = step_seconds * 1000;
        let is_new_slot = self
            .points
            .back()
            .is_none_or(|point| point.at_unix_ms / step_ms != at_unix_ms / step_ms);
        if is_new_slot {
            self.points.push_back(Point {
                peaks: Peaks::default(),
                at_unix_ms,
                rates,
                latency,
                events: PointEvents::default(),
                cache_hit_ratio,
                ttft_p95: latency.ttft_p95,
                queue_p95: latency.queue_p95,
                pressure: pressure.clone(),
                engine: engine.clone(),
            });
        }
        if let Some(point) = self.points.back_mut() {
            point.at_unix_ms = at_unix_ms;
            point.rates = rates;
            point.latency = latency;
            point.ttft_p95 = latency.ttft_p95;
            point.queue_p95 = latency.queue_p95;
            point.cache_hit_ratio = cache_hit_ratio;
            point.pressure = pressure.clone();
            point.engine = engine.clone();
            point.events.add_delta(delta);
            point.peaks.include(rates, pressure);
            point.peaks.active = point.peaks.active.max(peak_active);
        }
        let max_points = usize::try_from(retention_seconds / step_seconds).unwrap_or(240);
        let retention_ms = retention_seconds * 1000;
        while self.points.len() > max_points
            || self
                .points
                .front()
                .is_some_and(|point| point.at_unix_ms.saturating_add(retention_ms) < at_unix_ms)
        {
            self.points.pop_front();
        }
    }

    fn slice(&self, seconds: u64, at_unix_ms: u64) -> Vec<Point> {
        let cutoff = at_unix_ms.saturating_sub(seconds * 1000);
        self.points
            .iter()
            .filter(|point| point.at_unix_ms >= cutoff)
            .cloned()
            .collect()
    }
}

#[derive(Debug, Default)]
struct Series {
    peak_active: usize,
    created_at: f64,
    instance: Option<u64>,
    retired: bool,
    total: Counts,
    window: Window,
    rates: Rates,
    sampled_total: Counts,
    sampled_at: f64,
    pressure: Pressure,
    engine: EngineTelemetry,
    history_short: HistoryRing,
    history_medium: HistoryRing,
    history_long: HistoryRing,
}

impl Series {
    fn new(created_at: f64) -> Self {
        Self {
            created_at,
            sampled_at: created_at,
            ..Self::default()
        }
    }

    fn active_count(&self) -> usize {
        self.total
            .started
            .saturating_sub(self.total.completed())
            .try_into()
            .unwrap_or(usize::MAX)
    }

    fn record(&mut self, now: u64, counts: Counts, values: [Option<f64>; LATENCY_COUNT]) {
        self.total.add(counts);
        self.peak_active = self.peak_active.max(self.active_count());
        self.window.record(now, counts, values);
    }

    fn point_latency(&self, now: f64, seconds: u64) -> (PointLatency, Option<f64>) {
        let (counts, histograms, _) = self.window.read(now, seconds, self.created_at);
        let ttft = histograms[0].snapshot();
        let upstream_ttft = histograms[1].snapshot();
        let queue = histograms[4].snapshot();
        let tpot = histograms[6].snapshot();
        let latency = PointLatency {
            ttft_p50: ttft.p50,
            ttft_p95: ttft.p95,
            ttft_p99: ttft.p99,
            upstream_ttft_p95: upstream_ttft.p95,
            queue_p95: queue.p95,
            tpot_p50: tpot.p50,
            tpot_p95: tpot.p95,
        };
        let cache = ratio(counts.cached_tokens, counts.cache_input_tokens);
        (latency, cache)
    }

    fn sample(&mut self, now: f64, at_unix_ms: u64) {
        let elapsed = now - self.sampled_at;
        if elapsed <= 0.0 {
            return;
        }
        self.window.expire(Duration::from_secs_f64(now).as_secs());
        let delta = self.total.delta(self.sampled_total);
        let (recent, _, covered) = self.window.read(now, 60, self.created_at);
        for (rate, count, minute, supported) in [
            (
                &mut self.rates.incoming,
                delta.started,
                recent.started,
                true,
            ),
            (
                &mut self.rates.completed,
                delta.success,
                recent.success,
                true,
            ),
            (
                &mut self.rates.input,
                delta.input_tokens,
                recent.input_tokens,
                recent.input_samples > 0 || recent.completed() == 0,
            ),
            (
                &mut self.rates.output,
                delta.output_tokens,
                recent.output_tokens,
                recent.output_samples > 0 || recent.completed() == 0,
            ),
        ] {
            rate.raw = supported.then_some(count as f64 / elapsed);
            // Gateway counters start at zero when the scope is created. Use that
            // known baseline so a model's first burst doesn't initialize its EWMA
            // to a much higher rate than the already-sampled fleet.
            rate.smoothed = window::smooth(rate.smoothed.or(Some(0.0)), rate.raw, elapsed);
            rate.mean_60s = (supported && covered > 0.0).then_some(minute as f64 / covered);
        }
        self.pressure.active = self.active_count();
        self.sampled_at = now;
        self.sampled_total = self.total;

        let (short_latency, short_cache) = self.point_latency(now, 30);
        let (medium_latency, medium_cache) = self.point_latency(now, 60);
        let peak_active = self.peak_active;

        self.history_short.push_sample(
            STEP_SHORT,
            RETENTION_SHORT,
            at_unix_ms,
            self.rates,
            short_latency,
            delta,
            short_cache,
            &self.pressure,
            &self.engine,
            peak_active,
        );
        self.history_medium.push_sample(
            STEP_MEDIUM,
            RETENTION_MEDIUM,
            at_unix_ms,
            self.rates,
            medium_latency,
            delta,
            medium_cache,
            &self.pressure,
            &self.engine,
            peak_active,
        );
        self.history_long.push_sample(
            STEP_LONG,
            RETENTION_LONG,
            at_unix_ms,
            self.rates,
            medium_latency,
            delta,
            medium_cache,
            &self.pressure,
            &self.engine,
            peak_active,
        );
        self.peak_active = self.active_count();
    }

    fn history_for(&self, seconds: u64, at_unix_ms: u64) -> (Vec<Point>, u64) {
        if seconds <= RETENTION_SHORT {
            (self.history_short.slice(seconds, at_unix_ms), STEP_SHORT)
        } else if seconds <= RETENTION_MEDIUM {
            (self.history_medium.slice(seconds, at_unix_ms), STEP_MEDIUM)
        } else {
            (self.history_long.slice(seconds, at_unix_ms), STEP_LONG)
        }
    }

    fn snapshot(&self, kind: &str, id: &str, now: f64, seconds: u64) -> ScopeSnapshot {
        let (counts, histograms, covered) = self.window.read(now, seconds, self.created_at);
        let completed = counts.completed();
        let mut pressure = self.pressure.clone();
        pressure.active = self.active_count();

        let at_unix_ms = unix_millis();
        let source_ring = if seconds <= RETENTION_SHORT {
            &self.history_short
        } else if seconds <= RETENTION_MEDIUM {
            &self.history_medium
        } else {
            &self.history_long
        };
        let mut peaks = Peaks::default();
        for point in source_ring
            .points
            .iter()
            .rev()
            .take_while(|point| point.at_unix_ms.saturating_add(seconds * 1000) >= at_unix_ms)
        {
            peaks.merge(&point.peaks);
        }

        let input_supported = counts.input_samples > 0 || completed == 0;
        let output_supported = counts.output_samples > 0 || completed == 0;
        let window_rates = WindowRates {
            incoming: (covered > 0.0).then_some(counts.started as f64 / covered),
            completed: (covered > 0.0).then_some(counts.success as f64 / covered),
            input: (input_supported && covered > 0.0)
                .then_some(counts.input_tokens as f64 / covered),
            output: (output_supported && covered > 0.0)
                .then_some(counts.output_tokens as f64 / covered),
        };

        ScopeSnapshot {
            peaks,
            kind: kind.to_owned(),
            id: id.to_owned(),
            instance: self.instance,
            retired: self.retired,
            total: self.total,
            window: counts,
            observed_seconds: covered,
            rates: self.rates,
            window_rates,
            latency: LATENCIES
                .into_iter()
                .zip(histograms.iter().map(Histogram::snapshot))
                .collect(),
            success_ratio: ratio(counts.success, completed),
            failure_ratio: ratio(counts.failed, completed),
            cancellation_ratio: ratio(counts.cancelled, completed),
            unknown_ratio: ratio(counts.unknown, completed),
            usage_coverage: ratio(counts.output_samples, counts.generation_requests),
            cache_hit_ratio: ratio(counts.cached_tokens, counts.cache_input_tokens),
            pressure,
            engine: self.engine.clone(),
        }
    }
}

fn ratio(numerator: u64, denominator: u64) -> Option<f64> {
    (denominator > 0).then(|| (numerator as f64 / denominator as f64).clamp(0.0, 1.0))
}

#[derive(Debug)]
pub struct Observability {
    started: Instant,
    instance_id: String,
    max_scopes_per_kind: usize,
    fleet: Mutex<Series>,
    nodes: RwLock<HashMap<String, Arc<Mutex<Series>>>>,
    models: RwLock<HashMap<String, Arc<Mutex<Series>>>>,
    limited_events: AtomicU64,
}
impl Observability {
    pub fn new() -> Arc<Self> {
        Self::with_max_scopes(MAX_SCOPES_PER_KIND)
    }
    pub fn with_max_scopes(max_scopes_per_kind: usize) -> Arc<Self> {
        Arc::new(Self {
            started: Instant::now(),
            instance_id: uuid::Uuid::now_v7().to_string(),
            max_scopes_per_kind: max_scopes_per_kind.max(1),
            fleet: Mutex::new(Series::default()),
            nodes: RwLock::new(HashMap::new()),
            models: RwLock::new(HashMap::new()),
            limited_events: AtomicU64::new(0),
        })
    }
    pub(crate) fn begin(self: &Arc<Self>) -> Arc<Observation> {
        Observation::new(Arc::clone(self))
    }
    fn get_or_create_scope(
        &self,
        map: &RwLock<HashMap<String, Arc<Mutex<Series>>>>,
        key: &str,
        created_at: f64,
    ) -> Option<Arc<Mutex<Series>>> {
        if key.len() > 1024 {
            self.limited_events.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        if let Some(existing) = map.read().get(key).cloned() {
            return Some(existing);
        }
        let mut guard = map.write();
        if let Some(existing) = guard.get(key).cloned() {
            return Some(existing);
        }
        if guard.len() >= self.max_scopes_per_kind {
            self.limited_events.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let created = Arc::new(Mutex::new(Series::new(created_at)));
        guard.insert(key.to_owned(), Arc::clone(&created));
        Some(created)
    }
    pub(crate) fn configure_models(&self, models: Vec<String>) {
        let mut guard = self.models.write();
        for id in models.into_iter().filter(|id| id.len() <= 1024) {
            if guard.len() >= self.max_scopes_per_kind && !guard.contains_key(&id) {
                break;
            }
            guard.entry(id).or_insert_with(|| {
                Arc::new(Mutex::new(Series::new(
                    self.started.elapsed().as_secs_f64(),
                )))
            });
        }
    }
    fn record(
        &self,
        model: Option<&str>,
        node: Option<(&str, u64)>,
        fleet: bool,
        counts: Counts,
        values: [Option<f64>; LATENCY_COUNT],
    ) {
        let elapsed = self.started.elapsed();
        let now = elapsed.as_secs();
        let created_at = elapsed.as_secs_f64();
        if fleet {
            self.fleet.lock().record(now, counts, values);
        }
        if let Some(model) = model
            && let Some(series) = self.get_or_create_scope(&self.models, model, created_at)
        {
            series.lock().record(now, counts, values);
        }
        if let Some((node, instance)) = node
            && let Some(series_lock) = self.get_or_create_scope(&self.nodes, node, created_at)
        {
            let mut series = series_lock.lock();
            if series.instance.is_some_and(|previous| previous > instance) {
                return;
            }
            if series.instance.is_some_and(|previous| previous < instance) {
                *series = Series::new(created_at);
            }
            series.instance = Some(instance);
            series.record(now, counts, values);
        }
    }
    pub(crate) fn sync_node(&self, node: NodeSnapshot, fresh: bool) {
        let now = self.started.elapsed().as_secs_f64();
        let at_unix_ms = unix_millis();
        self.apply_node_snapshot(node, fresh, now, at_unix_ms);
    }
    pub(crate) fn retire_node(&self, id: &str) {
        if let Some(series_lock) = self.nodes.read().get(id).cloned() {
            let mut series = series_lock.lock();
            series.retired = true;
            series.pressure = Pressure::default();
            series.engine = EngineTelemetry::default();
        }
    }
    fn apply_node_snapshot(&self, node: NodeSnapshot, fresh: bool, now: f64, at_unix_ms: u64) {
        let Some(series_lock) = self.get_or_create_scope(&self.nodes, &node.id, now) else {
            return;
        };
        let has_telemetry = node.provider.has_telemetry();
        let age = node
            .provider_telemetry_updated_unix_ms
            .map(|at| at_unix_ms.saturating_sub(at));
        let mut series = series_lock.lock();
        if series.instance.is_some_and(|id| id > node.instance_id) {
            series.retired = false;
            return;
        }
        if series.instance.is_some_and(|id| id < node.instance_id) {
            *series = Series::new(now);
        }
        series.instance = Some(node.instance_id);
        series.retired = false;
        let kv_usage = fresh.then_some(node.kv_cache_usage).flatten();
        series.pressure = Pressure {
            active: node.active,
            upstream_active: node.active,
            capacity: node.max_concurrency,
            pending_prefill_tokens: node.pending_prefill_tokens,
            pending_decode_tokens: node.pending_decode_tokens,
            running: fresh.then_some(node.upstream_running).flatten(),
            waiting: fresh.then_some(node.upstream_waiting).flatten(),
            kv_usage,
            kv_usage_avg: kv_usage,
            fresh_nodes: usize::from(has_telemetry && fresh),
            provider_nodes: usize::from(has_telemetry),
            vllm_nodes: usize::from(node.provider == ProviderKind::Vllm),
            orinfer_nodes: usize::from(node.provider == ProviderKind::Orinfer),
            telemetry_age_ms: age,
            ..Pressure::default()
        };
        series.engine = if fresh {
            node.engine
        } else {
            EngineTelemetry::aggregate(&[], usize::from(has_telemetry))
        };
    }
    pub(crate) fn sample(&self, nodes: Vec<(NodeSnapshot, bool)>, mut pressure: Pressure) {
        let now = self.started.elapsed().as_secs_f64();
        let at_unix_ms = unix_millis();
        let existing_nodes: Vec<Arc<Mutex<Series>>> = self.nodes.read().values().cloned().collect();
        for series_lock in &existing_nodes {
            series_lock.lock().retired = true;
        }
        let mut engines = Vec::new();
        let mut kv_sum = 0.0_f64;
        let mut kv_count = 0_usize;
        for (node, fresh) in nodes {
            pressure.upstream_active += node.active;
            pressure.capacity += node.max_concurrency;
            pressure.pending_prefill_tokens = pressure
                .pending_prefill_tokens
                .saturating_add(node.pending_prefill_tokens);
            pressure.pending_decode_tokens = pressure
                .pending_decode_tokens
                .saturating_add(node.pending_decode_tokens);
            let has_telemetry = node.provider.has_telemetry();
            let age = node
                .provider_telemetry_updated_unix_ms
                .map(|at| at_unix_ms.saturating_sub(at));
            if has_telemetry {
                pressure.provider_nodes += 1;
                pressure.vllm_nodes += usize::from(node.provider == ProviderKind::Vllm);
                pressure.orinfer_nodes += usize::from(node.provider == ProviderKind::Orinfer);
                pressure.fresh_nodes += usize::from(fresh);
                if fresh {
                    if let Some(running) = node.upstream_running {
                        pressure.running = Some(pressure.running.unwrap_or(0) + running);
                    }
                    if let Some(waiting) = node.upstream_waiting {
                        pressure.waiting = Some(pressure.waiting.unwrap_or(0) + waiting);
                    }
                    if let Some(kv) = node.kv_cache_usage {
                        pressure.kv_usage = Some(pressure.kv_usage.unwrap_or(0.0).max(kv));
                        kv_sum += kv;
                        kv_count += 1;
                    }
                    if let Some(age) = age {
                        pressure.telemetry_age_ms =
                            Some(pressure.telemetry_age_ms.unwrap_or(0).max(age));
                    }
                    engines.push(node.engine.clone());
                }
            }
            self.apply_node_snapshot(node, fresh, now, at_unix_ms);
        }
        if kv_count > 0 {
            pressure.kv_usage_avg = Some(kv_sum / kv_count as f64);
        }
        let fleet_engine = EngineTelemetry::aggregate(&engines, pressure.provider_nodes);
        {
            let mut fleet = self.fleet.lock();
            fleet.engine = fleet_engine;
            fleet.pressure = pressure;
            fleet.sample(now, at_unix_ms);
        }
        let all_nodes: Vec<Arc<Mutex<Series>>> = self.nodes.read().values().cloned().collect();
        for series_lock in all_nodes {
            let mut series = series_lock.lock();
            if series.retired {
                series.pressure = Pressure::default();
                series.engine = EngineTelemetry::default();
            }
            series.sample(now, at_unix_ms);
        }
        let all_models: Vec<Arc<Mutex<Series>>> = self.models.read().values().cloned().collect();
        for series_lock in all_models {
            let mut series = series_lock.lock();
            series.pressure.active = series.active_count();
            series.sample(now, at_unix_ms);
        }
    }
    pub fn snapshot(&self, kind: &str, id: &str, seconds: u64) -> Snapshot {
        let now = self.started.elapsed().as_secs_f64();
        let at_unix_ms = unix_millis();
        let node_entries: Vec<(String, Arc<Mutex<Series>>)> = self
            .nodes
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        let model_entries: Vec<(String, Arc<Mutex<Series>>)> = self
            .models
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();

        let mut selected = None;
        let mut history = Vec::new();
        let mut step_seconds = if seconds <= RETENTION_SHORT {
            STEP_SHORT
        } else if seconds <= RETENTION_MEDIUM {
            STEP_MEDIUM
        } else {
            STEP_LONG
        };

        let fleet = {
            let guard = self.fleet.lock();
            let snap = guard.snapshot("fleet", "", now, seconds);
            if !matches!(kind, "node" | "model") {
                selected = Some(guard.snapshot(kind, id, now, seconds));
                let (points, step) = guard.history_for(seconds, at_unix_ms);
                history = points;
                step_seconds = step;
            }
            snap
        };
        let mut nodes = Vec::with_capacity(node_entries.len());
        for (node_id, series_lock) in node_entries {
            let guard = series_lock.lock();
            let snap = guard.snapshot("node", &node_id, now, seconds);
            if kind == "node" && node_id == id {
                selected = Some(snap.clone());
                let (points, step) = guard.history_for(seconds, at_unix_ms);
                history = points;
                step_seconds = step;
            }
            nodes.push(snap);
        }
        let mut models = Vec::with_capacity(model_entries.len());
        for (model_id, series_lock) in model_entries {
            let guard = series_lock.lock();
            let snap = guard.snapshot("model", &model_id, now, seconds);
            if kind == "model" && model_id == id {
                selected = Some(snap.clone());
                let (points, step) = guard.history_for(seconds, at_unix_ms);
                history = points;
                step_seconds = step;
            }
            models.push(snap);
        }
        nodes.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        models.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        Snapshot {
            instance_id: self.instance_id.clone(),
            generated_at_unix_ms: at_unix_ms,
            retention_seconds: seconds,
            step_seconds,
            window_seconds: seconds,
            scope_limit_per_kind: self.max_scopes_per_kind,
            limited_events: self.limited_events.load(Ordering::Relaxed),
            fleet,
            nodes,
            models,
            selected,
            history,
        }
    }
    pub(crate) fn for_each_scope(&self, mut visit: impl FnMut(&str, &str, Counts, bool)) {
        let fleet_total = self.fleet.lock().total;
        visit("fleet", "", fleet_total, false);
        let node_entries: Vec<(String, Arc<Mutex<Series>>)> = self
            .nodes
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        for (id, series_lock) in node_entries {
            let guard = series_lock.lock();
            visit("node", &id, guard.total, guard.retired);
        }
        let model_entries: Vec<(String, Arc<Mutex<Series>>)> = self
            .models
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        for (id, series_lock) in model_entries {
            let guard = series_lock.lock();
            visit("model", &id, guard.total, guard.retired);
        }
    }
}

#[cfg(test)]
mod tests;
