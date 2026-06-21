use crate::metrics::{PoolRecorder, Recorder};
use envoy_proxy_dynamic_modules_rust_sdk::envoy_log_warn;
use parking_lot::Mutex;
use std::cell::RefCell;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// An entry in the probe pool, constructed from the result of a probe to a replica, and
/// representing an option for replica selection.
///
/// Invariants:
/// - `uses_left` is greater than or equal to 1
///
/// Destructor never panics
#[derive(Clone, Debug, PartialEq)]
pub struct ProbeEntry {
  pub replica_idx: u32,
  pub rif: u32,
  pub latency_us: u32,
  pub received_at: Instant,
  uses_left: u32,
}

impl ProbeEntry {
  pub fn new(replica_idx: u32, rif: u32, latency_us: u32, received_at: Instant) -> Self {
    Self {
      replica_idx,
      rif,
      latency_us,
      received_at,
      uses_left: 1,
    }
  }
}

/// Which side of the RIF quantile boundary the HCL pick fell on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HclClassification {
  Hot,
  Cold,
}

#[derive(Clone)]
enum EvictionRule {
  Oldest,
  Worst,
}

/// Pool of probe responses used by the replica selector.
///
/// Invariants:
/// - `entries.len()` is less than or equal to `max_size`
/// - `entries` contains at most one entry per replica, identified by `replica_idx`
/// - `max_size` is greater than 0
/// - `max_age` is greater than 0
/// - `reuse_delta` is finite and greater than or equal to -1
/// - `b_reuse` is finite and greater than or equal to 1.0
/// - `b_reuse_remainder` is greater than or equal to 0 and less than 1
/// - `r_remove` is finite and greater than or equal to 0
/// - `r_remove_remainder` is finite and greater than or equal to 0 and less than 1
/// - `lower_bound_received_at` is less than or equal to the `received_at` of all entries in the
///   pool
///
/// Destructor never panics
#[derive(Clone)]
pub struct ProbePool {
  entries: Vec<ProbeEntry>,
  max_size: usize,
  max_age: Duration,
  reuse_delta: f32,
  b_reuse: f32,
  b_reuse_remainder: f32,
  r_remove: f32,
  r_remove_remainder: f32,
  next_eviction_rule: EvictionRule,
  lower_bound_received_at: Instant,
}

/// The probe pool together with its metrics.
/// Uses a Mutex to protect concurrent access from multiple threads.
#[derive(Clone)]
pub struct PoolState {
  inner: Arc<Mutex<PoolStateInner>>,
}

/// Inner state protected by the Mutex
pub struct PoolStateInner {
  pub pool: RefCell<ProbePool>,
  pub metrics: RefCell<Recorder>,
  pub last_sync_time: Instant,
}

impl PoolState {
  /// Create a new PoolState with current timestamp
  pub fn new(pool: ProbePool, metrics: Recorder) -> Self {
    Self {
      inner: Arc::new(Mutex::new(PoolStateInner {
        pool: RefCell::new(pool),
        metrics: RefCell::new(metrics),
        last_sync_time: Instant::now(),
      })),
    }
  }

  /// Lock the inner state for mutable access
  pub fn lock(&self) -> parking_lot::MutexGuard<'_, PoolStateInner> {
    self.inner.lock()
  }

  /// Synchronize this pool with another pool's recent entries
  /// Returns true if any entries were synchronized
  pub fn sync_with(&self, other: &PoolState, sync_window: Duration) -> bool {
    let sync_cutoff = Instant::now() - sync_window;
    let mut synced_any = false;
    let other_inner = other.lock();

    {
      let mut inner = self.lock();
      let other_pool = other_inner.pool.borrow();
      for entry in &other_pool.entries {
        // Only sync entries that are newer than our last sync and within the window
        if entry.received_at > inner.last_sync_time && entry.received_at >= sync_cutoff {
          // Check if we already have an entry for this replica
          let pool = inner.pool.borrow();
          if !pool
            .entries
            .iter()
            .any(|e| e.replica_idx == entry.replica_idx)
          {
            // Push a copy of the entry to our pool
            // Use RefCell to get mutable access to both pool and metrics
            let mut pool = inner.pool.borrow_mut();
            let mut metrics = inner.metrics.borrow_mut();
            pool.push(entry.clone(), &mut *metrics);
            synced_any = true;
          }
        }
      }

      if synced_any {
        inner.last_sync_time = Instant::now();
      }
    }

    synced_any
  }

  /// Get entries that would be useful for synchronization with other pools
  pub fn get_sync_candidates(&self, sync_window: Duration) -> Vec<ProbeEntry> {
    let sync_cutoff = Instant::now() - sync_window;
    let inner = self.lock();
    let pool = inner.pool.borrow();
    pool
      .entries
      .iter()
      .filter(|entry| entry.received_at >= sync_cutoff)
      .cloned()
      .collect()
  }
}

impl ProbePool {
  /// Creates a new probe pool with the given configuration.
  ///
  /// Preconditions:
  /// - `max_size` is greater than 0
  /// - `max_age` is greater than 0
  /// - `reuse_delta` is greater than or equal to -1
  /// - `r_remove` is finite and greater than or equal to 0
  ///
  /// This method never panics
  pub fn new(max_size: usize, max_age: Duration, reuse_delta: f32, r_remove: f32) -> Self {
    debug_assert!(max_size > 0);
    debug_assert!(max_age > Duration::ZERO);
    debug_assert!(reuse_delta.is_finite() && reuse_delta >= -1.0);
    debug_assert!(r_remove.is_finite() && r_remove >= 0.0);
    Self {
      entries: Vec::with_capacity(max_size),
      max_size,
      max_age,
      reuse_delta,
      b_reuse: 1.0,
      b_reuse_remainder: 0.0,
      r_remove,
      r_remove_remainder: 0.0,
      next_eviction_rule: EvictionRule::Oldest,
      lower_bound_received_at: Instant::now(),
    }
  }

  /// Recalculates the probe reuse budget for entries in the pool for the given number of replicas
  /// and probe rate.
  ///
  /// From Prequal §4 (arXiv:2312.10172):
  /// `b_reuse = max(1, (1 + reuse_delta) / ((1 - pool_size / num_replicas) * probe_rate -
  /// r_remove))`
  ///
  /// Preconditions:
  /// - `probe_rate` is finite and greater than or equal to 0
  ///
  /// Postconditions:
  /// - `b_reuse` is finite and 1.0 <= b_reuse <= f32::MAX
  ///
  /// This method never panics.
  pub fn refresh_b_reuse(&mut self, num_replicas: usize, probe_rate: f64) {
    debug_assert!(probe_rate.is_finite() && probe_rate >= 0.0);
    let denominator =
      (1.0 - self.max_size as f64 / num_replicas as f64) * probe_rate - self.r_remove as f64;
    if denominator.is_nan() || denominator <= 0.01 {
      envoy_log_warn!(
        "Calculated b_reuse is very big or infinite, decrease r_remove, increase probe rate, \
         reduce pool size, or increase num_replicas if this is unintended."
      );
      self.b_reuse = f32::MAX;
      return;
    }
    let b_reuse = (1.0 + self.reuse_delta as f64) / denominator;
    // Clamp to f32::MAX so it can never return infinity, which would corrupts next_budget.
    self.b_reuse = b_reuse.max(1.0).min(f32::MAX as f64) as f32;
  }


  /// Useful method for testing scenarios, to set b_reuse explicitly without calling
  /// `refresh_b_reuse`.
  ///
  /// Preconditions:
  /// - `b_reuse` is finite and greater than or equal to 1.0
  ///
  /// This method never panics
  pub fn set_b_reuse(&mut self, b_reuse: f32) {
    debug_assert!(b_reuse.is_finite() && b_reuse >= 1.0);
    self.b_reuse = b_reuse;
  }

  /// Adds a probe response. If a probe for the same replica already exists,
  /// only the fresher one (by `received_at`) is kept — a stale probe arriving
  /// after a newer one is rejected. The pool holds at most one probe per
  /// replica. If at capacity after de-dupe, evicts the oldest by `received_at`
  /// (FIFO).
  /// Prequal eviction mechanism I.
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  pub fn push(&mut self, mut e: ProbeEntry, recorder: &mut impl PoolRecorder) {
    if let Some(pos) = self
      .entries
      .iter()
      .position(|p| p.replica_idx == e.replica_idx)
    {
      if self.entries[pos].received_at < e.received_at {
        e.uses_left = self.next_budget();
        self.entries[pos] = e;
      }
      return;
    }

    if self.entries.len() >= self.max_size {
      self.remove_oldest(recorder);
    }

    // Make sure to uphold lower bound invariant
    if e.received_at < self.lower_bound_received_at {
      self.lower_bound_received_at = e.received_at;
    }

    e.uses_left = self.next_budget();
    self.entries.push(e);
    recorder.record_size(self.entries.len());
  }

  /// Records that the caller selected `replica_idx` to serve a query. Bumps
  /// the probe's RIF by one (paper §4 self-send compensation: the new query
  /// is now in flight on that replica) and increments its use count. Returns
  /// `Some(true)` if the probe reached its reuse limit and was evicted,
  /// `Some(false)` if it survived, or `None` if no probe for `replica_idx`
  /// exists in the pool.
  ///
  /// Prequal eviction mechanism II.
  ///
  /// Preconditions:
  /// - `pos` is smaller than `entries.len()`
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn mark_used(&mut self, pos: usize, recorder: &mut impl PoolRecorder) {
    debug_assert!(pos < self.entries.len());
    let entry = &mut self.entries[pos];

    if entry.uses_left <= 1 {
      recorder.record_used_eviction();
      self.entries.swap_remove(pos);
      return;
    }

    entry.uses_left -= 1;
    entry.rif += 1;
  }

  /// Per-query housekeeping. Evicts expired probes, records the self-send
  /// for `picked` if the selector chose a replica from this pool (paper §4
  /// self-send compensation), and applies the per-query "remove worst"
  /// pressure. Pass `picked = None` if the selector fell back to uniform
  /// random because pool occupancy was below the threshold.
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  pub fn select_replica(
    &mut self,
    now: Instant,
    rif_threshold: u32,
    recorder: &mut impl PoolRecorder,
  ) -> Option<u32> {
    self.evict_expired(now, recorder);

    if self.entries.is_empty() {
      return None;
    }

    let (pos, hcl_classification) = self.select_by_hcl(rif_threshold, recorder);
    let selected_replica_idx = self.entries[pos].replica_idx;
    recorder.record_hcl_selection(selected_replica_idx, hcl_classification);

    self.mark_used(pos, recorder);
    self.evict_per_query(rif_threshold, recorder);
    recorder.record_size(self.entries.len());
    Some(selected_replica_idx)
  }


  /// Returns a read-only iterator over the current entries.
  ///
  /// This method never panics
  pub fn iter(&self) -> impl Iterator<Item = &ProbeEntry> {
    self.entries.iter()
  }

  /// Returns the current pool occupancy.
  ///
  /// This method never panics
  pub fn len(&self) -> usize {
    self.entries.len()
  }

  /// Returns true if the pool is empty.
  ///
  /// This method never panics
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Computes the next reuse budget for pool entries. Uses the remainder for deterministic
  /// rounding, to respect the fractional part of `b_reuse` over time. Returns a value greater than
  /// or equal to 1.
  ///
  /// Postconditions:
  /// - Returned value is greater than or equal to 1
  ///
  /// This method never panics
  fn next_budget(&mut self) -> u32 {
    let budget = self.b_reuse + self.b_reuse_remainder;
    let floor = budget.floor();
    self.b_reuse_remainder = budget - floor;
    floor as u32
  }

  /// Computes the next number of probes to evict. Uses the remainder for deterministic rounding, to
  /// respect the fractional part of `r_remove` over time. Returns a value greater than or equal to
  /// 0.
  ///
  /// Postconditions:
  /// - Returned value is greater than or equal to 0
  ///
  /// This method never panics
  fn next_remove_count(&mut self) -> u32 {
    let count = self.r_remove + self.r_remove_remainder;
    let floor = count.floor();
    self.r_remove_remainder = count - floor;
    floor as u32
  }

  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn evict_per_query(&mut self, rif_threshold: u32, recorder: &mut impl PoolRecorder) {
    let remove_count = self.next_remove_count();
    for _ in 0 .. remove_count.min(self.entries.len() as u32) {
      self.next_eviction_rule = match self.next_eviction_rule {
        EvictionRule::Oldest => {
          self.remove_oldest(recorder);
          EvictionRule::Worst
        },
        EvictionRule::Worst => {
          self.remove_worst_hcl(rif_threshold, recorder);
          EvictionRule::Oldest
        },
      }
    }
  }


  /// Evict probes that have been received too long ago. Returns how many were
  /// dropped. Skips the scan when the oldest known probe is still within
  /// `max_age` (tracked via `lower_bound_received_at`).
  /// Prequal eviction mechanism III.
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn evict_expired(&mut self, now: Instant, recorder: &mut impl PoolRecorder) {
    if now.duration_since(self.lower_bound_received_at) < self.max_age {
      return;
    }

    let before = self.entries.len();
    self
      .entries
      .retain(|p| now.duration_since(p.received_at) < self.max_age);
    recorder.record_expired_eviction((before - self.entries.len()) as u64);

    self.lower_bound_received_at = self
      .entries
      .iter()
      .min_by_key(|p| p.received_at)
      .map_or(now, |p| p.received_at);
  }

  /// Removes the entry with the smallest `received_at`. Used by both the FIFO
  /// size-cap eviction in `push` and the "oldest" alternation rule in
  /// `evict_per_query`. Scans linearly rather than taking `entries[0]` because
  /// async probe arrival can deliver responses out of receipt order, so
  /// insertion order is not a safe proxy for age.
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn remove_oldest(&mut self, recorder: &mut impl PoolRecorder) {
    if let Some((pos, _)) = self
      .entries
      .iter()
      .enumerate()
      .min_by_key(|(_, p)| p.received_at)
    {
      self.lower_bound_received_at = self.entries[pos].received_at;
      recorder.record_oldest_eviction(self.lower_bound_received_at.elapsed().as_micros() as u64);
      self.entries.swap_remove(pos);
    }
  }

  /// Drop the entry for `replica_idx`, if it exists. Called when Envoy removes the host
  /// from the cluster so the selector cannot pick that replica anymore.
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  pub fn remove_replica(&mut self, replica_idx: u32, recorder: &mut impl PoolRecorder) {
    if let Some(pos) = self
      .entries
      .iter()
      .position(|p| p.replica_idx == replica_idx)
    {
      recorder.record_replica_removal_eviction();
      self.entries.swap_remove(pos);
    }
  }

  /// Preconditions:
  /// - `self.entries` is not empty.
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn remove_worst_hcl(&mut self, rif_threshold: u32, recorder: &mut impl PoolRecorder) {
    debug_assert!(!self.entries.is_empty());
    let (pos, hcl_classification) = self.select_by_inverse_hcl(rif_threshold, recorder);
    recorder.record_worst_eviction(hcl_classification);
    self.entries.swap_remove(pos);
  }

  /// Quite standard in-place partition algorithm
  ///
  /// Preconditions:
  /// - `self.entries` is not empty
  ///
  /// Postconditions:
  /// - `0 <= boundary_index <= self.entries.len()`
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn partition_cold_hot(&mut self, rif_threshold: u32, recorder: &mut impl PoolRecorder) -> usize {
    debug_assert!(!self.entries.is_empty());
    let mut boundary_index = 0;
    let mut upper = self.entries.len() - 1;
    loop {
      while boundary_index < upper && self.entries[upper].rif > rif_threshold {
        upper -= 1;
      }
      while boundary_index <= upper && self.entries[boundary_index].rif <= rif_threshold {
        boundary_index += 1;
      }
      if boundary_index >= upper {
        break;
      }

      self.entries.swap(boundary_index, upper);
      boundary_index += 1;
      upper -= 1;
    }

    recorder.record_partition(self.entries.len(), boundary_index, rif_threshold);
    boundary_index
  }

  /// Preconditions:
  /// - `self.entries` is not empty.
  ///
  /// Postconditions:
  /// - `0 <= pos < self.entries.len()`
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn select_by_hcl(
    &mut self,
    rif_threshold: u32,
    recorder: &mut impl PoolRecorder,
  ) -> (usize, HclClassification) {
    debug_assert!(!self.entries.is_empty());
    let boundary_index = self.partition_cold_hot(rif_threshold, recorder);

    if boundary_index == 0 {
      // If all probes in the pool are hot, then the one with lowest RIF is chosen
      let (pos, _) = self
        .entries
        .iter()
        .enumerate()
        .min_by_key(|(_, a)| a.rif)
        .unwrap(); // Safe due to preconditions
      (pos, HclClassification::Hot)
    } else {
      // Otherwise, the cold probe with the lowest latency is chosen
      let (pos, _) = self.entries[.. boundary_index]
        .iter()
        .enumerate()
        .min_by_key(|(_, a)| a.latency_us)
        .unwrap(); // Safe due to preconditions
      (pos, HclClassification::Cold)
    }
  }

  /// Preconditions:
  /// - `self.entries` is not empty.
  ///
  /// Postconditions:
  /// - `0 <= pos < self.entries.len()`
  ///
  /// This method never panics so long as `impl PoolRecorder` never panics.
  fn select_by_inverse_hcl(
    &mut self,
    rif_threshold: u32,
    recorder: &mut impl PoolRecorder,
  ) -> (usize, HclClassification) {
    debug_assert!(!self.entries.is_empty());
    let boundary_index = self.partition_cold_hot(rif_threshold, recorder);

    if boundary_index < self.entries.len() {
      // If there are hot probes, we pick the one with the highest RIF
      let (pos, _) = self.entries[boundary_index ..]
        .iter()
        .enumerate()
        .max_by_key(|(_, a)| a.rif)
        .unwrap(); // Safe due to preconditions
      (boundary_index + pos, HclClassification::Hot)
    } else {
      // If no probes are hot, we pick the probe with the highest latency
      let (pos, _) = self
        .entries
        .iter()
        .enumerate()
        .max_by_key(|(_, a)| a.latency_us)
        .unwrap(); // Safe due to preconditions
      (pos, HclClassification::Cold)
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  struct MockPoolRecorder {
    hcl_selection: Option<(u32, HclClassification)>,
    oldest_eviction_count: u64,
    oldest_eviction_age: Option<u64>,
    worst_eviction_count: u64,
    worst_eviction_classification: Option<HclClassification>,
    expired_eviction_count: u64,
    used_eviction_count: u64,
    replica_removal_eviction_count: u64,
    pool_size: usize,
    boundary_index: Option<usize>,
    boundary_rif: Option<u32>,
  }

  impl MockPoolRecorder {
    fn new() -> Self {
      Self {
        hcl_selection: None,
        oldest_eviction_count: 0,
        oldest_eviction_age: None,
        worst_eviction_count: 0,
        worst_eviction_classification: None,
        expired_eviction_count: 0,
        used_eviction_count: 0,
        replica_removal_eviction_count: 0,
        pool_size: 0,
        boundary_index: None,
        boundary_rif: None,
      }
    }
  }

  impl PoolRecorder for MockPoolRecorder {
    fn record_hcl_selection(&mut self, selected: u32, hcl_classification: HclClassification) {
      self.hcl_selection = Some((selected, hcl_classification));
    }

    fn record_oldest_eviction(&mut self, oldest_age: u64) {
      self.oldest_eviction_count += 1;
      self.oldest_eviction_age = Some(oldest_age);
    }

    fn record_worst_eviction(&mut self, hcl_classification: HclClassification) {
      self.worst_eviction_count += 1;
      self.worst_eviction_classification = Some(hcl_classification);
    }

    fn record_expired_eviction(&mut self, count: u64) {
      self.expired_eviction_count += count;
    }

    fn record_used_eviction(&mut self) {
      self.used_eviction_count += 1;
    }

    fn record_replica_removal_eviction(&mut self) {
      self.replica_removal_eviction_count += 1;
    }

    fn record_partition(&mut self, pool_size: usize, boundary_index: usize, rif_threshold: u32) {
      self.pool_size = pool_size;
      self.boundary_index = Some(boundary_index);
      self.boundary_rif = Some(rif_threshold);
    }

    fn record_size(&mut self, pool_size: usize) {
      self.pool_size = pool_size;
    }
  }

  fn pool(max_size: usize, b_reuse: f32, r_remove: f32) -> ProbePool {
    let mut p = ProbePool::new(max_size, Duration::from_millis(100), 0.0, r_remove);
    p.set_b_reuse(b_reuse);
    p
  }

  #[test]
  fn select_replica_chooses_correct_entry() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 100, 20, t), &mut rec); // hot
    p.push(ProbeEntry::new(2, 50, 20, t), &mut rec); // cold

    // selects cold by lowest latency (tied here, but it's the only cold)
    assert_eq!(p.select_replica(t, 75, &mut rec), Some(2));
  }

  #[test]
  fn select_replica_empty_pool_returns_none() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    assert_eq!(p.select_replica(t, 75, &mut rec), None);
  }

  #[test]
  fn push_dedupes_by_replica_freshest_wins() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 5, 10, t), &mut rec);
    p.push(
      ProbeEntry::new(1, 9, 99, t + Duration::from_millis(1)),
      &mut rec,
    );
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 9);
  }

  #[test]
  fn push_rejects_stale_probe_for_same_replica() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(
      ProbeEntry::new(1, 9, 99, t + Duration::from_millis(10)),
      &mut rec,
    ); // fresh first
    p.push(ProbeEntry::new(1, 5, 10, t), &mut rec); // stale arriving late
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 9); // fresh probe still wins
  }

  #[test]
  fn fifo_evicts_oldest_by_received_at_not_insertion_order() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(2, 1.0, 0.0);
    let t = Instant::now();
    p.push(
      ProbeEntry::new(1, 0, 0, t + Duration::from_millis(20)),
      &mut rec,
    );
    p.push(
      ProbeEntry::new(2, 0, 0, t + Duration::from_millis(10)),
      &mut rec,
    ); // older despite later push
    p.push(
      ProbeEntry::new(3, 0, 0, t + Duration::from_millis(30)),
      &mut rec,
    ); // triggers FIFO
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r.len(), 2);
    assert!(!r.contains(&2));
  }

  #[test]
  fn mark_used_bumps_rif_and_evicts_at_budget() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 2.0, 0.0);
    p.push(ProbeEntry::new(1, 5, 10, Instant::now()), &mut rec);

    p.mark_used(0, &mut rec);
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 6);

    p.mark_used(0, &mut rec);
    assert!(p.is_empty());
  }

  #[test]
  fn evict_per_query_alternates_oldest_then_worst() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 1, 1, t), &mut rec); // oldest
    p.push(
      ProbeEntry::new(2, 100, 1, t + Duration::from_millis(1)),
      &mut rec,
    ); // hot
    p.push(
      ProbeEntry::new(3, 1, 50, t + Duration::from_millis(2)),
      &mut rec,
    );

    p.evict_per_query(75, &mut rec);
    assert!(p.iter().all(|e| e.replica_idx != 1)); // oldest gone

    p.evict_per_query(75, &mut rec);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![3]); // hot replica 2 gone
  }

  #[test]
  fn remove_worst_falls_back_to_cold_max_latency() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 0, 1, t), &mut rec);
    p.push(
      ProbeEntry::new(2, 0, 50, t + Duration::from_millis(1)),
      &mut rec,
    );
    p.push(
      ProbeEntry::new(3, 0, 200, t + Duration::from_millis(2)),
      &mut rec,
    ); // max latency

    p.evict_per_query(0, &mut rec); // oldest = 1
    p.evict_per_query(0, &mut rec); // cold worst = 3
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn evict_expired_drops_aged_probes() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 0, 0, t), &mut rec); // 200ms old at on_query
    p.push(
      ProbeEntry::new(2, 0, 0, t + Duration::from_millis(150)),
      &mut rec,
    ); // 50ms old
    p.evict_expired(t + Duration::from_millis(200), &mut rec);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn on_query_with_picked_bumps_rif_and_can_evict() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 2.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 5, 10, t), &mut rec);
    p.select_replica(t + Duration::from_millis(1), 5, &mut rec);
    assert_eq!(p.iter().next().unwrap().rif, 6); // self-send compensation
    p.select_replica(t + Duration::from_millis(2), 5, &mut rec);
    assert!(p.is_empty()); // budget=2 reached
  }

  #[test]
  fn basic_hcl_hot_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 20, t), &mut rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &mut rec);
    let (selected, _) = p.select_by_hcl(75, &mut rec);
    assert_eq!(1, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_hot_only_hot_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 20, t), &mut rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &mut rec);
    let (selected, _) = p.select_by_hcl(0, &mut rec);
    assert_eq!(1, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_hot_inverse_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 20, t), &mut rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &mut rec);
    let (selected, _) = p.select_by_inverse_hcl(40, &mut rec);
    assert_eq!(0, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_cold_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 5, t), &mut rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &mut rec);
    let (selected, _) = p.select_by_hcl(100, &mut rec);
    assert_eq!(0, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_cold_test_inverse() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 5, t), &mut rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &mut rec);
    let (selected, _) = p.select_by_inverse_hcl(100, &mut rec);
    assert_eq!(1, p.entries[selected].replica_idx);
  }

  #[test]
  fn accurate_q_rif_hot_cold_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(10, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 10, 20, t), &mut rec);
    p.push(ProbeEntry::new(1, 30, 20, t), &mut rec);
    p.push(ProbeEntry::new(2, 50, 19, t), &mut rec);
    p.push(ProbeEntry::new(3, 70, 1, t), &mut rec);
    p.push(ProbeEntry::new(4, 90, 1, t), &mut rec);

    let boundary = p.partition_cold_hot(60, &mut rec);
    assert_eq!(boundary, 3);

    let cold_replicas: Vec<u32> = p.entries[.. boundary]
      .iter()
      .map(|e| e.replica_idx)
      .collect();
    let hot_replicas: Vec<u32> = p.entries[boundary ..]
      .iter()
      .map(|e| e.replica_idx)
      .collect();
    assert_eq!(cold_replicas, vec![0, 1, 2]);
    assert_eq!(hot_replicas, vec![3, 4]);
  }

  #[test]
  fn replica_remove_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 20, t), &mut rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &mut rec);
    let (selected, _) = p.select_by_hcl(40, &mut rec);
    assert_eq!(1, p.entries[selected].replica_idx);
    p.remove_replica(1, &mut rec);
    let (selected, _) = p.select_by_hcl(40, &mut rec);
    assert_eq!(0, p.entries[selected].replica_idx);

    p.remove_replica(99, &mut rec); // remove non-existent
  }

  #[test]
  fn remove_oldest_empty_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    p.remove_oldest(&mut rec);
  }

  #[test]
  fn hot_entry_never_picked_if_cold_available_test() {
    let mut rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 0, 1000, t), &mut rec);
    p.push(ProbeEntry::new(2, 100, 10, t), &mut rec);

    assert_eq!(p.select_replica(t, 50, &mut rec), Some(1));
  }

  #[test]
  fn remove_oldest_test() {
    let mut rec: MockPoolRecorder = MockPoolRecorder::new();
    let mut p = pool(10, 1.0, 0.0);
    let t = Instant::now();
    p.push(
      ProbeEntry::new(0, 10, 20, t + Duration::from_millis(1)),
      &mut rec,
    );
    p.push(ProbeEntry::new(1, 90, 1, t), &mut rec);

    p.remove_oldest(&mut rec);
    assert_eq!(
      p.iter().map(|e| e.replica_idx).collect::<Vec<u32>>(),
      vec![0]
    );
  }
}
