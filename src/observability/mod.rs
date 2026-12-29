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
    Counts, Distribution, Peaks, Point, Pressure, Rate, Rates, ScopeSnapshot, Snapshot,
};
use parking_lot::{Mutex, RwLock};

use crate::{
    node::{EngineTelemetry, NodeSnapshot},
    time::unix_millis,
};
pub use request::Observation;
pub(crate) use request::{Delivery, Outcome};
pub(crate) use window::smooth;
use window::{Histogram, LATENCIES, RETENTION, STEP, Window};

const MAX_SCOPES_PER_KIND: usize = 32;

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
    history: VecDeque<Point>,
}
impl Series {
    fn new(created_at: f64) -> Self {
        Self {
            created_at,
            sampled_at: created_at,
            ..Self::default()
        }
    }
    fn record(&mut self, now: u64, counts: Counts, values: [Option<f64>; 7]) {
        self.total.add(counts);
        self.peak_active = self.peak_active.max(
            self.total
                .started
                .saturating_sub(self.total.completed())
                .try_into()
                .unwrap_or(usize::MAX),
        );
        self.window.record(now, counts, values);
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
        if self
            .history
            .back()
            .is_some_and(|point| point.at_unix_ms > at_unix_ms)
        {
            self.history.clear();
        }
        self.pressure.active = self
            .total
            .started
            .saturating_sub(self.total.completed())
            .try_into()
            .unwrap_or(usize::MAX);
        self.sampled_at = now;
        self.sampled_total = self.total;
        if self
            .history
            .back()
            .is_none_or(|point| point.at_unix_ms / (STEP * 1000) != at_unix_ms / (STEP * 1000))
        {
            let (_, histograms, _) = self.window.read(now, 300, self.created_at);
            self.history.push_back(Point {
                peaks: Peaks::default(),
                at_unix_ms,
                rates: self.rates,
                ttft_p95: histograms[0].snapshot().p95,
                queue_p95: histograms[4].snapshot().p95,
                pressure: self.pressure.clone(),
                engine: self.engine.clone(),
            });
        }
        if let Some(point) = self.history.back_mut() {
            point.peaks.include(self.rates, &self.pressure);
            point.peaks.active = point.peaks.active.max(self.peak_active);
        }
        self.peak_active = self
            .total
            .started
            .saturating_sub(self.total.completed())
            .try_into()
            .unwrap_or(usize::MAX);
        while self.history.len() > usize::try_from(RETENTION / STEP).unwrap_or(180)
            || self
                .history
                .front()
                .is_some_and(|point| point.at_unix_ms.saturating_add(RETENTION * 1000) < at_unix_ms)
        {
            self.history.pop_front();
        }
    }
    fn snapshot(&self, kind: &str, id: &str, now: f64, seconds: u64) -> ScopeSnapshot {
        let (counts, histograms, covered) = self.window.read(now, seconds, self.created_at);
        let completed = counts.completed();
        let mut pressure = self.pressure.clone();
        pressure.active = self
            .total
            .started
            .saturating_sub(self.total.completed())
            .try_into()
            .unwrap_or(usize::MAX);
        let mut peaks = Peaks::default();
        let at_unix_ms = unix_millis();
        for point in self
            .history
            .iter()
            .rev()
            .take_while(|point| point.at_unix_ms.saturating_add(seconds * 1000) >= at_unix_ms)
        {
            peaks.merge(&point.peaks);
        }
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
        values: [Option<f64>; 7],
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
        let is_vllm = node.provider == crate::config::ProviderKind::Vllm;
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
        series.pressure = Pressure {
            active: node.active,
            upstream_active: node.active,
            capacity: node.max_concurrency,
            running: fresh.then_some(node.upstream_running).flatten(),
            waiting: fresh.then_some(node.upstream_waiting).flatten(),
            kv_usage: fresh.then_some(node.kv_cache_usage).flatten(),
            fresh_nodes: usize::from(is_vllm && fresh),
            provider_nodes: usize::from(is_vllm),
            telemetry_age_ms: age,
            ..Pressure::default()
        };
        series.engine = if fresh {
            node.engine
        } else {
            EngineTelemetry::aggregate(&[], usize::from(is_vllm))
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
        for (node, fresh) in nodes {
            pressure.upstream_active += node.active;
            pressure.capacity += node.max_concurrency;
            let is_vllm = node.provider == crate::config::ProviderKind::Vllm;
            let age = node
                .provider_telemetry_updated_unix_ms
                .map(|at| at_unix_ms.saturating_sub(at));
            if is_vllm {
                pressure.provider_nodes += 1;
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
            series.pressure.active = series
                .total
                .started
                .saturating_sub(series.total.completed())
                .try_into()
                .unwrap_or(usize::MAX);
            series.sample(now, at_unix_ms);
        }
    }
    pub fn snapshot(&self, kind: &str, id: &str, seconds: u64) -> Snapshot {
        let now = self.started.elapsed().as_secs_f64();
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
        let fleet = {
            let guard = self.fleet.lock();
            let snap = guard.snapshot("fleet", "", now, seconds);
            if !matches!(kind, "node" | "model") {
                selected = Some(guard.snapshot(kind, id, now, seconds));
                history = guard.history.iter().cloned().collect();
            }
            snap
        };
        let mut nodes = Vec::with_capacity(node_entries.len());
        for (node_id, series_lock) in node_entries {
            let guard = series_lock.lock();
            let snap = guard.snapshot("node", &node_id, now, seconds);
            if kind == "node" && node_id == id {
                selected = Some(snap.clone());
                history = guard.history.iter().cloned().collect();
            }
            nodes.push(snap);
        }
        let mut models = Vec::with_capacity(model_entries.len());
        for (model_id, series_lock) in model_entries {
            let guard = series_lock.lock();
            let snap = guard.snapshot("model", &model_id, now, seconds);
            if kind == "model" && model_id == id {
                selected = Some(snap.clone());
                history = guard.history.iter().cloned().collect();
            }
            models.push(snap);
        }
        nodes.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        models.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        Snapshot {
            instance_id: self.instance_id.clone(),
            generated_at_unix_ms: unix_millis(),
            retention_seconds: RETENTION,
            step_seconds: STEP,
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
    pub(crate) fn for_each_scope(&self, mut visit: impl FnMut(&str, &str, Counts)) {
        let fleet_total = self.fleet.lock().total;
        visit("fleet", "", fleet_total);
        let node_entries: Vec<(String, Arc<Mutex<Series>>)> = self
            .nodes
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        for (id, series_lock) in node_entries {
            let total = series_lock.lock().total;
            visit("node", &id, total);
        }
        let model_entries: Vec<(String, Arc<Mutex<Series>>)> = self
            .models
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        for (id, series_lock) in model_entries {
            let total = series_lock.lock().total;
            visit("model", &id, total);
        }
    }
}

#[cfg(test)]
mod tests;
