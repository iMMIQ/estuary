//! Physics-grounded simulated vLLM continuous-batching and paged KV-cache engine.

use std::collections::{BTreeSet, HashMap, VecDeque};

use estuary::kv_cache::{BlockHash, CacheMutation};

/// Number of tokens per paged KV cache block (matches vLLM's default block size).
pub const BLOCK_SIZE: usize = 16;

/// Hardware and batching profile for a simulated vLLM worker node.
#[derive(Clone, Copy, Debug)]
pub struct NodeHardwareProfile {
    pub total_kv_blocks: usize,
    pub max_num_batched_tokens: usize,
    pub max_num_seqs: usize,
    pub step_overhead_ms: f64,
    pub prefill_ms_per_token: f64,
    pub cached_prefill_ms_per_token: f64,
    pub decode_ms_per_seq: f64,
    pub kv_read_ms_per_block: f64,
}

impl Default for NodeHardwareProfile {
    fn default() -> Self {
        Self {
            total_kv_blocks: 2_048,
            max_num_batched_tokens: 2_048,
            max_num_seqs: 64,
            step_overhead_ms: 4.0,
            prefill_ms_per_token: 0.08,
            cached_prefill_ms_per_token: 0.002,
            decode_ms_per_seq: 0.35,
            kv_read_ms_per_block: 0.012,
        }
    }
}

impl NodeHardwareProfile {
    /// Higher-capacity, 2x-faster worker used in heterogeneous fleet scenarios.
    pub fn strong() -> Self {
        Self {
            total_kv_blocks: 4_096,
            max_num_batched_tokens: 4_096,
            max_num_seqs: 96,
            step_overhead_ms: 3.0,
            prefill_ms_per_token: 0.04,
            cached_prefill_ms_per_token: 0.001,
            decode_ms_per_seq: 0.20,
            kv_read_ms_per_block: 0.006,
        }
    }
}

/// Deterministic KV block descriptor shared by prompt generation, simulated KV
/// pool, and Estuary's `ExactCacheDirectory`.
#[derive(Clone, Debug)]
pub struct BlockSpec {
    pub hash: u64,
    pub parent: Option<u64>,
    pub token_ids: [u64; BLOCK_SIZE],
    pub special: bool,
}

/// Execution payload handed to a [`SimVllmNode`] once a request is routed to it.
#[derive(Clone, Debug)]
pub struct EngineRequest {
    pub req_id: u64,
    pub prompt_tokens: usize,
    pub target_output_tokens: usize,
    pub prefix_blocks: Vec<BlockSpec>,
    pub prior_preemptions: usize,
    pub first_token_already_sent: bool,
}

/// Events produced by advancing a [`SimVllmNode`] by one continuous-batching step.
#[derive(Debug, Default)]
pub struct StepOutputs {
    pub first_tokens: Vec<FirstTokenEvent>,
    pub decode_progress: Vec<(u64, usize)>,
    pub completions: Vec<CompletionEvent>,
    pub kv_mutations: Vec<CacheMutation>,
    pub preemptions: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct FirstTokenEvent {
    pub req_id: u64,
    pub cached_tokens: usize,
    pub prompt_tokens: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct CompletionEvent {
    pub req_id: u64,
    pub output_tokens: usize,
    pub cached_tokens: usize,
    pub preemptions: usize,
}

#[derive(Debug)]
struct CachedBlock {
    ref_count: usize,
    last_used_tick: u64,
}

#[derive(Debug)]
struct KvBlockPool {
    total_blocks: usize,
    prefix_blocks: HashMap<u64, CachedBlock>,
    evictable_lru: BTreeSet<(u64, u64)>,
    pinned_prefix_blocks: usize,
    private_blocks: usize,
    lru_tick: u64,
}

impl KvBlockPool {
    fn new(total_blocks: usize) -> Self {
        Self {
            total_blocks: total_blocks.max(1),
            prefix_blocks: HashMap::new(),
            evictable_lru: BTreeSet::new(),
            pinned_prefix_blocks: 0,
            private_blocks: 0,
            lru_tick: 0,
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.lru_tick = self.lru_tick.wrapping_add(1);
        self.lru_tick
    }

    fn used_blocks(&self) -> usize {
        self.prefix_blocks.len().saturating_add(self.private_blocks)
    }

    fn pinned_blocks(&self) -> usize {
        self.pinned_prefix_blocks
            .saturating_add(self.private_blocks)
    }

    fn available_or_evictable(&self) -> usize {
        self.total_blocks.saturating_sub(self.pinned_blocks())
    }

    fn utilization(&self) -> f64 {
        (self.pinned_blocks() as f64 / self.total_blocks as f64).clamp(0.0, 1.0)
    }

    fn contains_prefix(&self, hash: u64) -> bool {
        self.prefix_blocks.contains_key(&hash)
    }

    fn is_pinned_prefix(&self, hash: u64) -> bool {
        self.prefix_blocks
            .get(&hash)
            .is_some_and(|block| block.ref_count > 0)
    }

    fn pin_existing(&mut self, hash: u64) -> bool {
        let Some(block) = self.prefix_blocks.get_mut(&hash) else {
            return false;
        };
        if block.ref_count == 0 {
            self.evictable_lru.remove(&(block.last_used_tick, hash));
            self.pinned_prefix_blocks += 1;
        }
        block.ref_count += 1;
        true
    }

    fn unpin(&mut self, hash: u64) {
        let Some(block) = self.prefix_blocks.get_mut(&hash) else {
            return;
        };
        if block.ref_count == 0 {
            return;
        }
        block.ref_count -= 1;
        if block.ref_count == 0 {
            self.pinned_prefix_blocks = self.pinned_prefix_blocks.saturating_sub(1);
            let tick = self.lru_tick.wrapping_add(1);
            self.lru_tick = tick;
            block.last_used_tick = tick;
            self.evictable_lru.insert((tick, hash));
        }
    }

    fn evict_one(&mut self) -> Option<u64> {
        let (_, hash) = self.evictable_lru.pop_first()?;
        self.prefix_blocks.remove(&hash);
        Some(hash)
    }

    /// Ensure at least one free physical block by evicting an LRU unreferenced
    /// prefix block if necessary.
    fn ensure_free_slot(&mut self, removed_hashes: &mut Vec<BlockHash>) -> bool {
        if self.used_blocks() < self.total_blocks {
            return true;
        }
        if let Some(evicted) = self.evict_one() {
            removed_hashes.push(BlockHash::Integer(evicted));
            true
        } else {
            false
        }
    }

    fn insert_and_pin_prefix(
        &mut self,
        hash: u64,
        removed_hashes: &mut Vec<BlockHash>,
    ) -> Result<bool, ()> {
        if self.pin_existing(hash) {
            return Ok(false);
        }
        if !self.ensure_free_slot(removed_hashes) {
            return Err(());
        }
        let tick = self.next_tick();
        self.prefix_blocks.insert(
            hash,
            CachedBlock {
                ref_count: 1,
                last_used_tick: tick,
            },
        );
        self.pinned_prefix_blocks += 1;
        Ok(true)
    }

    fn alloc_private(&mut self, removed_hashes: &mut Vec<BlockHash>) -> bool {
        if !self.ensure_free_slot(removed_hashes) {
            return false;
        }
        self.private_blocks += 1;
        true
    }

    fn free_private(&mut self, count: usize) {
        self.private_blocks = self.private_blocks.saturating_sub(count);
    }

    fn clear(&mut self) {
        self.prefix_blocks.clear();
        self.evictable_lru.clear();
        self.pinned_prefix_blocks = 0;
        self.private_blocks = 0;
    }
}

#[derive(Debug)]
struct RunningRequest {
    request: EngineRequest,
    cached_tokens: usize,
    /// Number of full prefix blocks already materialized & pinned by this request.
    materialized_blocks: usize,
    /// Total prompt tokens processed so far (starts at `cached_tokens`).
    prefilled_tokens: usize,
    /// Unaccounted cached tokens to include once in the first prefill step cost.
    pending_cached_read_tokens: usize,
    generated_tokens: usize,
    first_token_emitted: bool,
    pinned_hashes: Vec<u64>,
    private_blocks_held: usize,
}

impl RunningRequest {
    fn awaiting_first_token(&self) -> bool {
        !self.first_token_emitted
    }

    fn remaining_prefill(&self) -> usize {
        self.request
            .prompt_tokens
            .saturating_sub(self.prefilled_tokens)
    }

    fn active_kv_blocks(&self) -> usize {
        self.pinned_hashes
            .len()
            .saturating_add(self.private_blocks_held)
            .max(1)
    }
}

#[derive(Debug)]
struct PlannedStep {
    decode_req_ids: Vec<u64>,
    prefill_chunks: Vec<(u64, usize)>,
}

/// Simulated single-GPU / single-cache-domain vLLM worker node.
#[derive(Debug)]
pub struct SimVllmNode {
    pub id: String,
    pub hardware: NodeHardwareProfile,
    pub speed_multiplier: f64,
    pub failure_rate: f64,
    pub overload_429_rate: f64,
    pub down: bool,
    pub external_running: usize,
    pub external_waiting: usize,
    pool: KvBlockPool,
    waiting: VecDeque<EngineRequest>,
    running: Vec<RunningRequest>,
    planned: Option<PlannedStep>,
    next_step_at_us: Option<u64>,
    pub total_preemptions: usize,
    pub total_prompt_tokens: u64,
    pub total_cached_tokens: u64,
}

impl SimVllmNode {
    pub fn new(id: String, hardware: NodeHardwareProfile) -> Self {
        Self {
            id,
            pool: KvBlockPool::new(hardware.total_kv_blocks),
            hardware,
            speed_multiplier: 1.0,
            failure_rate: 0.0,
            overload_429_rate: 0.0,
            down: false,
            external_running: 0,
            external_waiting: 0,
            waiting: VecDeque::new(),
            running: Vec::new(),
            planned: None,
            next_step_at_us: None,
            total_preemptions: 0,
            total_prompt_tokens: 0,
            total_cached_tokens: 0,
        }
    }

    pub fn next_step_at_us(&self) -> Option<u64> {
        self.next_step_at_us
    }

    pub fn running_count(&self) -> usize {
        self.running.len().saturating_add(self.external_running)
    }

    pub fn waiting_count(&self) -> usize {
        self.waiting.len().saturating_add(self.external_waiting)
    }

    pub fn kv_cache_usage(&self) -> f64 {
        self.pool.utilization()
    }

    pub fn enqueue(&mut self, req: EngineRequest, now_us: u64) -> Option<u64> {
        self.waiting.push_back(req);
        if self.next_step_at_us.is_none() {
            let mut discarded_evictions = Vec::new();
            self.admit_waiting(false, &mut discarded_evictions);
            self.schedule_next_step(now_us);
        }
        self.next_step_at_us
    }

    /// Cancel an in-flight or waiting request (e.g., client TTFT timeout).
    pub fn cancel_request(&mut self, req_id: u64) -> bool {
        if let Some(pos) = self.waiting.iter().position(|req| req.req_id == req_id) {
            self.waiting.remove(pos);
            return true;
        }
        if let Some(pos) = self
            .running
            .iter()
            .position(|req| req.request.req_id == req_id)
        {
            let removed = self.running.remove(pos);
            self.release_request_blocks(&removed);
            return true;
        }
        false
    }

    /// Simulate a worker restart: abort all requests and clear KV cache.
    pub fn restart(&mut self) -> (Vec<u64>, CacheMutation) {
        let mut aborted = Vec::with_capacity(self.running.len() + self.waiting.len());
        for req in self.running.drain(..) {
            aborted.push(req.request.req_id);
        }
        for req in self.waiting.drain(..) {
            aborted.push(req.req_id);
        }
        self.planned = None;
        self.next_step_at_us = None;
        self.pool.clear();
        (aborted, CacheMutation::Clear)
    }

    /// Complete the step scheduled at `now_us` and plan the following step.
    pub fn complete_step(&mut self, now_us: u64) -> StepOutputs {
        let mut outputs = StepOutputs::default();
        let mut removed_hashes = Vec::new();
        let planned = self.planned.take();
        self.next_step_at_us = None;

        if let Some(step) = planned {
            self.apply_decode_step(&step.decode_req_ids, &mut outputs, &mut removed_hashes);
            self.apply_prefill_step(&step.prefill_chunks, &mut outputs, &mut removed_hashes);
        }

        self.admit_waiting(outputs.preemptions > 0, &mut removed_hashes);
        if !removed_hashes.is_empty() {
            outputs.kv_mutations.insert(
                0,
                CacheMutation::Remove {
                    hashes: removed_hashes,
                    group: 0,
                },
            );
        }
        self.schedule_next_step(now_us);
        outputs
    }

    fn release_request_blocks(&mut self, req: &RunningRequest) {
        for &hash in &req.pinned_hashes {
            self.pool.unpin(hash);
        }
        self.pool.free_private(req.private_blocks_held);
    }

    fn apply_decode_step(
        &mut self,
        decode_req_ids: &[u64],
        outputs: &mut StepOutputs,
        removed_hashes: &mut Vec<BlockHash>,
    ) {
        let mut completed_ids = Vec::new();
        for &req_id in decode_req_ids {
            let Some(pos) = self
                .running
                .iter()
                .position(|req| req.request.req_id == req_id)
            else {
                continue;
            };
            self.running[pos].generated_tokens += 1;
            let total_tokens = self.running[pos]
                .request
                .prompt_tokens
                .saturating_add(self.running[pos].generated_tokens);
            let needed_blocks = total_tokens.div_ceil(BLOCK_SIZE);
            let held_blocks = self.running[pos]
                .pinned_hashes
                .len()
                .saturating_add(self.running[pos].private_blocks_held);
            if needed_blocks > held_blocks {
                let mut allocated = self.pool.alloc_private(removed_hashes);
                while !allocated && self.preempt_newest_for(req_id, outputs) {
                    allocated = self.pool.alloc_private(removed_hashes);
                }
                if allocated
                    && let Some(new_pos) = self
                        .running
                        .iter()
                        .position(|req| req.request.req_id == req_id)
                {
                    self.running[new_pos].private_blocks_held += 1;
                }
            }
            if let Some(cur_pos) = self
                .running
                .iter()
                .position(|req| req.request.req_id == req_id)
            {
                let generated = self.running[cur_pos].generated_tokens;
                if generated >= self.running[cur_pos].request.target_output_tokens {
                    completed_ids.push(req_id);
                } else if generated > 1 && (generated - 1).is_multiple_of(16) {
                    outputs.decode_progress.push((req_id, 16));
                }
            }
        }
        for req_id in completed_ids {
            if let Some(pos) = self
                .running
                .iter()
                .position(|req| req.request.req_id == req_id)
            {
                let finished = self.running.remove(pos);
                self.release_request_blocks(&finished);
                outputs.completions.push(CompletionEvent {
                    req_id: finished.request.req_id,
                    output_tokens: finished.generated_tokens,
                    cached_tokens: finished.cached_tokens,
                    preemptions: finished.request.prior_preemptions,
                });
            }
        }
    }

    fn apply_prefill_step(
        &mut self,
        prefill_chunks: &[(u64, usize)],
        outputs: &mut StepOutputs,
        removed_hashes: &mut Vec<BlockHash>,
    ) {
        let mut completed_ids = Vec::new();
        for &(req_id, chunk) in prefill_chunks {
            let Some(pos) = self
                .running
                .iter()
                .position(|req| req.request.req_id == req_id)
            else {
                continue;
            };
            self.running[pos].pending_cached_read_tokens = 0;
            self.running[pos].prefilled_tokens = self.running[pos]
                .prefilled_tokens
                .saturating_add(chunk)
                .min(self.running[pos].request.prompt_tokens);

            let full_blocks_ready = (self.running[pos].prefilled_tokens / BLOCK_SIZE)
                .min(self.running[pos].request.prefix_blocks.len());
            let mut materialized = self.running[pos].materialized_blocks;
            let mut preempted_self = false;
            while materialized < full_blocks_ready {
                let spec = self.running[pos].request.prefix_blocks[materialized].clone();
                let mut alloc = self.pool.insert_and_pin_prefix(spec.hash, removed_hashes);
                while alloc.is_err() && self.preempt_newest_for(req_id, outputs) {
                    alloc = self.pool.insert_and_pin_prefix(spec.hash, removed_hashes);
                }
                let Some(cur_pos) = self
                    .running
                    .iter()
                    .position(|req| req.request.req_id == req_id)
                else {
                    preempted_self = true;
                    break;
                };
                if let Ok(inserted_new) = alloc {
                    self.running[cur_pos].pinned_hashes.push(spec.hash);
                    materialized += 1;
                    self.running[cur_pos].materialized_blocks = materialized;
                    if inserted_new {
                        outputs.kv_mutations.push(block_store_mutation(&spec));
                    }
                } else {
                    // Single giant request exceeded the entire node KV pool;
                    // track as uncached without looping forever.
                    materialized += 1;
                    self.running[cur_pos].materialized_blocks = materialized;
                }
            }
            if preempted_self {
                continue;
            }
            let Some(cur_pos) = self
                .running
                .iter()
                .position(|req| req.request.req_id == req_id)
            else {
                continue;
            };
            if self.running[cur_pos].remaining_prefill() == 0
                && !self.running[cur_pos].first_token_emitted
            {
                self.running[cur_pos].first_token_emitted = true;
                self.running[cur_pos].generated_tokens = 1;
                if !self.running[cur_pos].request.first_token_already_sent {
                    self.running[cur_pos].request.first_token_already_sent = true;
                    outputs.first_tokens.push(FirstTokenEvent {
                        req_id,
                        cached_tokens: self.running[cur_pos].cached_tokens,
                        prompt_tokens: self.running[cur_pos].request.prompt_tokens,
                    });
                }
                if self.running[cur_pos].generated_tokens
                    >= self.running[cur_pos].request.target_output_tokens
                {
                    completed_ids.push(req_id);
                }
            }
        }
        for req_id in completed_ids {
            if let Some(pos) = self
                .running
                .iter()
                .position(|req| req.request.req_id == req_id)
            {
                let finished = self.running.remove(pos);
                self.release_request_blocks(&finished);
                outputs.completions.push(CompletionEvent {
                    req_id: finished.request.req_id,
                    output_tokens: finished.generated_tokens,
                    cached_tokens: finished.cached_tokens,
                    preemptions: finished.request.prior_preemptions,
                });
            }
        }
    }

    /// Preempt the newest running request (vLLM FCFS LIFO-preemption rule).
    ///
    /// Returns `true` when another (newer) request was preempted so `requester_id`
    /// can immediately retry allocation, or `false` if `requester_id` itself was
    /// preempted (or is the sole running request and cannot be preempted).
    fn preempt_newest_for(&mut self, requester_id: u64, outputs: &mut StepOutputs) -> bool {
        if self.running.len() <= 1 {
            return false;
        }
        let victim = self.running.pop().expect("running.len() > 1");
        let preempted_other = victim.request.req_id != requester_id;
        self.release_request_blocks(&victim);
        self.total_preemptions += 1;
        outputs.preemptions += 1;
        // Re-queue at the front of waiting (matches vLLM FCFS preemption).
        let mut requeued = victim.request;
        requeued.prior_preemptions = requeued.prior_preemptions.saturating_add(1);
        requeued.target_output_tokens = requeued.target_output_tokens.max(1);
        self.waiting.push_front(requeued);
        preempted_other
    }

    fn admit_waiting(&mut self, preempted_this_step: bool, _removed_hashes: &mut Vec<BlockHash>) {
        if preempted_this_step && !self.running.is_empty() {
            return;
        }
        while self.running.len() < self.hardware.max_num_seqs {
            let Some(front) = self.waiting.front() else {
                break;
            };
            // Count contiguous prefix blocks already in the KV pool.
            let mut hit_blocks = 0usize;
            let mut newly_pinned_hits = 0usize;
            for block in &front.prefix_blocks {
                if block.special || !self.pool.contains_prefix(block.hash) {
                    break;
                }
                hit_blocks += 1;
                if !self.pool.is_pinned_prefix(block.hash) {
                    newly_pinned_hits += 1;
                }
            }
            let uncached_blocks = front.prefix_blocks.len().saturating_sub(hit_blocks);
            let pending_prefill_blocks: usize = self
                .running
                .iter()
                .map(|req| {
                    req.request
                        .prefix_blocks
                        .len()
                        .saturating_sub(req.materialized_blocks)
                })
                .sum();
            let effective_free = self
                .pool
                .available_or_evictable()
                .saturating_sub(pending_prefill_blocks);
            let min_needed = newly_pinned_hits
                .saturating_add(uncached_blocks)
                .saturating_add(1);
            // Allow at least one request even when tight, otherwise respect free headroom.
            if !self.running.is_empty() && effective_free < min_needed {
                break;
            }
            let request = self.waiting.pop_front().expect("checked non-empty");
            let mut pinned_hashes = Vec::with_capacity(hit_blocks);
            for block in request.prefix_blocks.iter().take(hit_blocks) {
                if self.pool.pin_existing(block.hash) {
                    pinned_hashes.push(block.hash);
                } else {
                    break;
                }
            }
            let actual_hit_blocks = pinned_hashes.len();
            let cached_tokens = (actual_hit_blocks * BLOCK_SIZE).min(request.prompt_tokens);
            self.total_prompt_tokens = self
                .total_prompt_tokens
                .saturating_add(request.prompt_tokens as u64);
            self.total_cached_tokens = self
                .total_cached_tokens
                .saturating_add(cached_tokens as u64);

            self.running.push(RunningRequest {
                cached_tokens,
                materialized_blocks: actual_hit_blocks,
                prefilled_tokens: cached_tokens,
                pending_cached_read_tokens: cached_tokens,
                generated_tokens: 0,
                first_token_emitted: false,
                pinned_hashes,
                private_blocks_held: 0,
                request,
            });
        }
    }

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn schedule_next_step(&mut self, now_us: u64) {
        if self.running.is_empty() {
            self.planned = None;
            self.next_step_at_us = None;
            return;
        }
        let mut budget = self.hardware.max_num_batched_tokens;
        let mut decode_req_ids = Vec::new();
        let mut prefill_chunks = Vec::new();
        let mut step_uncached_prefill = 0usize;
        let mut step_cached_read = 0usize;
        let mut step_active_kv_blocks = 0usize;

        for req in &self.running {
            step_active_kv_blocks = step_active_kv_blocks.saturating_add(req.active_kv_blocks());
            if !req.awaiting_first_token() && budget > 0 {
                budget -= 1;
                decode_req_ids.push(req.request.req_id);
            }
        }
        for req in &self.running {
            if !req.awaiting_first_token() {
                continue;
            }
            let remaining = req.remaining_prefill();
            if remaining == 0 {
                prefill_chunks.push((req.request.req_id, 0));
                step_cached_read = step_cached_read.saturating_add(req.pending_cached_read_tokens);
                continue;
            }
            if budget == 0 {
                break;
            }
            let chunk = remaining.min(budget);
            budget -= chunk;
            step_uncached_prefill = step_uncached_prefill.saturating_add(chunk);
            step_cached_read = step_cached_read.saturating_add(req.pending_cached_read_tokens);
            prefill_chunks.push((req.request.req_id, chunk));
        }

        let base_ms = self.hardware.step_overhead_ms
            + self.hardware.prefill_ms_per_token * step_uncached_prefill as f64
            + self.hardware.cached_prefill_ms_per_token * step_cached_read as f64
            + self.hardware.decode_ms_per_seq * decode_req_ids.len() as f64
            + self.hardware.kv_read_ms_per_block * step_active_kv_blocks as f64;
        let step_us = ((base_ms * self.speed_multiplier.max(0.1)) * 1_000.0)
            .round()
            .max(1_000.0) as u64;
        self.planned = Some(PlannedStep {
            decode_req_ids,
            prefill_chunks,
        });
        self.next_step_at_us = Some(now_us.saturating_add(step_us));
    }
}

fn block_store_mutation(spec: &BlockSpec) -> CacheMutation {
    if spec.special {
        CacheMutation::Ignore {
            hashes: vec![BlockHash::Integer(spec.hash)],
            group: 0,
        }
    } else {
        CacheMutation::Store {
            hashes: vec![BlockHash::Integer(spec.hash)],
            parent: spec.parent.map(BlockHash::Integer),
            token_ids: spec.token_ids.to_vec(),
            block_size: BLOCK_SIZE,
            group: 0,
        }
    }
}

/// Build deterministic chained [`BlockSpec`] entries from abstract prefix block
/// identifiers (e.g. Mooncake `hash_ids` or scenario prefix segments).
///
/// When `special_block_index` is set, only that specific block is marked
/// `special` (e.g., an image block with `extra_keys`), while subsequent blocks
/// remain plain-text children chained off it — matching vLLM chunked prefill.
pub fn build_block_chain(
    raw_block_ids: &[u64],
    special_block_index: Option<usize>,
) -> Vec<BlockSpec> {
    let mut chain = Vec::with_capacity(raw_block_ids.len());
    let mut parent: Option<u64> = None;
    for (index, &raw_id) in raw_block_ids.iter().enumerate() {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&parent.unwrap_or(0).to_le_bytes());
        hasher.update(&raw_id.to_le_bytes());
        let special = special_block_index == Some(index);
        hasher.update(&[u8::from(special)]);
        let digest = hasher.finalize();
        let bytes = digest.as_bytes();
        let hash = u64::from_le_bytes(bytes[0..8].try_into().expect("8 bytes"));
        let mut token_ids = [0_u64; BLOCK_SIZE];
        for (slot_idx, slot) in token_ids.iter_mut().enumerate() {
            // Deterministic token IDs per block, distinct across different block IDs.
            let mixed = raw_id
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .wrapping_add(slot_idx as u64);
            *slot = (mixed % 128_000) + 1;
        }
        chain.push(BlockSpec {
            hash,
            parent,
            token_ids,
            special,
        });
        parent = Some(hash);
    }
    chain
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_cache_hit_accelerates_ttft_and_eviction_emits_remove() {
        let hw = NodeHardwareProfile {
            total_kv_blocks: 8,
            ..NodeHardwareProfile::default()
        };
        let mut node = SimVllmNode::new("n0".to_owned(), hw);
        let blocks = build_block_chain(&[1, 2, 3, 4], None);

        // Cold request: 4 blocks (64 tokens), 2 output tokens.
        let mut now = 0_u64;
        node.enqueue(
            EngineRequest {
                req_id: 1,
                prompt_tokens: 64,
                target_output_tokens: 2,
                prefix_blocks: blocks.clone(),
                prior_preemptions: 0,
                first_token_already_sent: false,
            },
            now,
        );
        let mut cold_ttft = None;
        let mut stores = 0usize;
        while let Some(next) = node.next_step_at_us() {
            now = next;
            let out = node.complete_step(now);
            for ft in out.first_tokens {
                cold_ttft = Some((now, ft.cached_tokens));
            }
            for mutation in out.kv_mutations {
                if matches!(mutation, CacheMutation::Store { .. }) {
                    stores += 1;
                }
            }
        }
        let (cold_ttft_us, cold_cached) = cold_ttft.expect("cold first token");
        assert_eq!(cold_cached, 0);
        assert_eq!(stores, 4);

        // Warm request with the exact same prefix: full cache hit -> faster TTFT.
        let warm_start = now;
        node.enqueue(
            EngineRequest {
                req_id: 2,
                prompt_tokens: 64,
                target_output_tokens: 2,
                prefix_blocks: blocks,
                prior_preemptions: 0,
                first_token_already_sent: false,
            },
            warm_start,
        );
        let mut warm_ttft = None;
        while let Some(next) = node.next_step_at_us() {
            now = next;
            let out = node.complete_step(now);
            for ft in out.first_tokens {
                warm_ttft = Some((now - warm_start, ft.cached_tokens));
            }
        }
        let (warm_ttft_us, warm_cached) = warm_ttft.expect("warm first token");
        assert_eq!(warm_cached, 64);
        assert!(warm_ttft_us < cold_ttft_us);

        // Fill pool past 8 blocks with a new prompt -> triggers LRU eviction Remove.
        let other = build_block_chain(&[10, 11, 12, 13, 14, 15], None);
        node.enqueue(
            EngineRequest {
                req_id: 3,
                prompt_tokens: 96,
                target_output_tokens: 1,
                prefix_blocks: other,
                prior_preemptions: 0,
                first_token_already_sent: false,
            },
            now,
        );
        let mut removed = 0usize;
        while let Some(next) = node.next_step_at_us() {
            now = next;
            let out = node.complete_step(now);
            for mutation in out.kv_mutations {
                if let CacheMutation::Remove { hashes, .. } = mutation {
                    removed += hashes.len();
                }
            }
        }
        assert!(removed >= 2);
    }

    #[test]
    fn memory_pressure_triggers_preemption_and_eventual_completion() {
        let hw = NodeHardwareProfile {
            total_kv_blocks: 6,
            max_num_seqs: 4,
            ..NodeHardwareProfile::default()
        };
        let mut node = SimVllmNode::new("n0".to_owned(), hw);
        let mut now = 0_u64;
        for req_id in 1..=3 {
            node.enqueue(
                EngineRequest {
                    req_id,
                    prompt_tokens: 32,
                    target_output_tokens: 32,
                    prefix_blocks: build_block_chain(&[req_id * 100, req_id * 100 + 1], None),
                    prior_preemptions: 0,
                    first_token_already_sent: false,
                },
                now,
            );
        }
        let mut completed = 0usize;
        while let Some(next) = node.next_step_at_us() {
            now = next;
            let out = node.complete_step(now);
            completed += out.completions.len();
        }
        assert_eq!(completed, 3);
        assert!(node.total_preemptions > 0);
    }
}
