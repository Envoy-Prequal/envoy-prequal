use envoy_proxy_dynamic_modules_rust_sdk::envoy_log_warn;
use std::time::{Duration, Instant};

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
      uses_left: 0,
    }
  }
}

#[derive(Clone)]
enum EvictionRule {
  Oldest,
  Worst,
}

impl EvictionRule {
  fn apply_and_next(&self, pool: &mut ProbePool, rif_threshold: u32) -> Self {
    match self {
      Self::Oldest => {
        pool.remove_oldest();
        Self::Worst
      },
      Self::Worst => {
        pool.remove_worst_hcl(rif_threshold);
        Self::Oldest
      },
    }
  }
}

/// Probe reuse budget from Prequal §4 (arXiv:2312.10172):
///
/// `b_reuse = max(1, (1 + reuse_delta) / ((1 - pool_size / num_replicas) * probe_rate - r_remove))`
///
/// `reuse_delta > 0` governs the net rate at which probes accumulate in the pool,
/// `probe_rate` is the probing rate per query (r_probe in the paper), and
/// `r_remove` is the configured per-query removal rate. Degenerate inputs
/// (zero replicas, zero probe rate, or a non-positive denominator) produce
/// non-finite intermediate values that `f64::max` resolves back to the 1.0
/// floor.
fn calculate_b_reuse(
  pool_size: usize,
  num_replicas: usize,
  probe_rate: f64,
  r_remove: f32,
  reuse_delta: f32,
) -> f32 {
  let denominator = (1.0 - pool_size as f64 / num_replicas as f64) * probe_rate - r_remove as f64;
  if denominator <= 0.01 {
    envoy_log_warn!(
      "b_reuse denominator non-positive (pool_size too close to num_replicas); clamping b_reuse to \
       1.0 (no extra reuse). Reduce pool_size, increase probe_rate, or decrease r_remove if unintended."
    );
    return 1.0;
  }
  let b_reuse = (1.0 + reuse_delta as f64) / denominator;
  // Clamp to f32::MAX so it can never return infinity, which would corrupts next_budget.
  b_reuse.max(1.0).min(f32::MAX as f64) as f32
}

// Pool of probe responses used by the replica selector.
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

impl ProbePool {
  pub fn new(max_size: usize, max_age: Duration, reuse_delta: f32, r_remove: f32) -> Self {
    assert!(max_size >= 1, "max_size must be >= 1");
    assert!(r_remove >= 0.0, "r_remove must be >= 0");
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

  pub fn refresh_b_reuse(&mut self, num_replicas: usize, probe_rate: f64) {
    self.b_reuse = calculate_b_reuse(
      self.max_size,
      num_replicas,
      probe_rate,
      self.r_remove,
      self.reuse_delta,
    );
  }

  // Useful method for testing scenarios
  pub fn set_b_reuse(&mut self, b_reuse: f32) {
    self.b_reuse = b_reuse.max(1.0);
  }

  /// Adds a probe response. If a probe for the same replica already exists,
  /// only the fresher one (by `received_at`) is kept — a stale probe arriving
  /// after a newer one is rejected. The pool holds at most one probe per
  /// replica. If at capacity after de-dupe, evicts the oldest by `received_at`
  /// (FIFO).
  /// Prequal eviction mechanism I.
  pub fn push(&mut self, mut e: ProbeEntry) {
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
      self.remove_oldest();
    }

    e.uses_left = self.next_budget();
    self.entries.push(e);
  }

  /// Records that the caller selected `replica_idx` to serve a query. Bumps
  /// the probe's RIF by one (paper §4 self-send compensation: the new query
  /// is now in flight on that replica) and increments its use count. Returns
  /// `Some(true)` if the probe reached its reuse limit and was evicted,
  /// `Some(false)` if it survived, or `None` if no probe for `replica_idx`
  /// exists in the pool.
  ///
  /// Prequal eviction mechanism II.
  fn mark_used(&mut self, pos: usize) {
    let entry = &mut self.entries[pos];
    entry.uses_left -= 1;
    entry.rif += 1;

    if entry.uses_left == 0 {
      self.entries.swap_remove(pos);
    }
  }

  /// Per-query housekeeping. Evicts expired probes, records the self-send
  /// for `picked` if the selector chose a replica from this pool (paper §4
  /// self-send compensation), and applies the per-query "remove worst"
  /// pressure. Pass `picked = None` if the selector fell back to uniform
  /// random because pool occupancy was below the threshold.
  pub fn select_replica(&mut self, now: Instant, rif_threshold: u32) -> Option<u32> {
    self.evict_expired(now);

    if self.entries.is_empty() {
      return None;
    }

    let pos = self.select_by_hcl(rif_threshold)?;
    let selected_replica_idx = self.entries[pos].replica_idx;
    self.mark_used(pos);
    self.evict_per_query(rif_threshold);
    Some(selected_replica_idx)
  }

  /// Read-only iterator over the current probes. Used by the replica selector
  /// to evaluate HCL across the pool.
  pub fn iter(&self) -> impl Iterator<Item = &ProbeEntry> {
    self.entries.iter()
  }

  /// Current pool occupancy. Paper §4: the selector falls back to uniform
  /// random selection when this drops below 2.
  pub fn len(&self) -> usize {
    self.entries.len()
  }

  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  fn next_budget(&mut self) -> u32 {
    let budget = self.b_reuse + self.b_reuse_remainder;
    let floor = budget.floor();
    self.b_reuse_remainder = budget - floor;
    floor as u32
  }

  /// Compute the next number of probes to evict.
  /// Uses dithering for fractional rates
  fn next_remove_count(&mut self) -> u32 {
    let count = self.r_remove + self.r_remove_remainder;
    let floor = count.floor();
    self.r_remove_remainder = count - floor;
    floor as u32
  }

  fn evict_per_query(&mut self, rif_threshold: u32) {
    let k = self.next_remove_count();
    for _ in 0 .. std::cmp::min(k, self.entries.len() as u32) {
      let current_rule = self.next_eviction_rule.clone(); // Tmp for borrow checker
      self.next_eviction_rule = current_rule.apply_and_next(self, rif_threshold);
    }
  }

  /// Evict probes that have been received too long ago.
  /// Prequal eviction mechanism III.
  fn evict_expired(&mut self, now: Instant) {
    if now.duration_since(self.lower_bound_received_at) < self.max_age {
      return;
    }

    self
      .entries
      .retain(|p| now.duration_since(p.received_at) < self.max_age);

    self.lower_bound_received_at = self
      .entries
      .iter()
      .min_by_key(|p| p.received_at)
      .map_or_else(|| now, |p| p.received_at);
  }

  /// Removes the entry with the smallest `received_at`. Used by both the FIFO
  /// size-cap eviction in `push` and the "oldest" alternation rule in
  /// `evict_per_query`. Scans linearly rather than taking `entries[0]` because
  /// async probe arrival can deliver responses out of receipt order, so
  /// insertion order is not a safe proxy for age.
  fn remove_oldest(&mut self) {
    if let Some(pos) = self
      .entries
      .iter()
      .enumerate()
      .min_by_key(|(_, p)| p.received_at)
      .map(|(i, _)| i)
    {
      self.lower_bound_received_at = self.entries[pos].received_at;
      self.entries.swap_remove(pos);
    }
  }

  /// Drops all entries for `replica_idx`. Called when Envoy removes the host
  /// from the cluster so the selector cannot pick a replica that no longer
  /// exists.
  pub fn remove_replica(&mut self, replica_idx: u32) {
    if let Some(pos) = self
      .entries
      .iter()
      .position(|p| p.replica_idx == replica_idx)
    {
      self.entries.swap_remove(pos);
    }
  }

  fn remove_worst_hcl(&mut self, rif_threshold: u32) {
    if self.entries.is_empty() {
      return;
    }

    if let Some(pos) = self.select_by_inverse_hcl(rif_threshold) {
      self.entries.swap_remove(pos);
    }
  }

  fn partition_cold_hot(&mut self, rif_threshold: u32) -> usize {
    if self.entries.is_empty() {
      return 0;
    }

    // In-place partition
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
        return boundary_index;
      }

      self.entries.swap(boundary_index, upper);
      boundary_index += 1;
      upper -= 1;
    }
  }

  fn select_by_hcl(&mut self, rif_threshold: u32) -> Option<usize> {
    if self.entries.is_empty() {
      return None;
    }
    let boundary_index = self.partition_cold_hot(rif_threshold);

    if boundary_index == 0 {
      // "if all probes in the pool are hot, then the one with lowest RIF is chosen"
      self
        .entries
        .iter()
        .enumerate()
        .min_by_key(|(_, a)| a.rif)
        .map(|(i, _)| i)
    } else {
      // "otherwise, the cold probe with the lowest latency is chosen.
      self.entries[.. boundary_index]
        .iter()
        .enumerate()
        .min_by_key(|(_, a)| a.latency_us)
        .map(|(i, _)| i)
    }
  }

  fn select_by_inverse_hcl(&mut self, rif_threshold: u32) -> Option<usize> {
    if self.entries.is_empty() {
      return None;
    }
    let boundary_index = self.partition_cold_hot(rif_threshold);

    if boundary_index < self.entries.len() {
      // If there are hot probes, we want to evict the worst hot probe (highest RIF)
      self.entries[boundary_index ..]
        .iter()
        .enumerate()
        .max_by_key(|(_, a)| a.rif)
        .map(|(i, _)| i + boundary_index)
    } else {
      // If no hot probes, we evict the worst cold probe (highest latency)
      self
        .entries
        .iter()
        .enumerate()
        .max_by_key(|(_, a)| a.latency_us)
        .map(|(i, _)| i)
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn entry(replica: u32, rif: u32, latency_us: u32, at: Instant) -> ProbeEntry {
    ProbeEntry::new(replica, rif, latency_us, at)
  }

  fn pool(max_size: usize, b_reuse: f32, r_remove: f32) -> ProbePool {
    let mut p = ProbePool::new(max_size, Duration::from_millis(100), 0.0, r_remove);
    p.set_b_reuse(b_reuse);
    p
  }

  #[test]
  fn select_replica_chooses_correct_entry() {
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 100, 20, t)); // hot
    p.push(entry(2, 50, 20, t)); // cold

    // selects cold by lowest latency (tied here, but it's the only cold)
    assert_eq!(p.select_replica(t, 75), Some(2));
  }

  #[test]
  fn select_replica_empty_pool_returns_none() {
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    assert_eq!(p.select_replica(t, 75), None);
  }

  #[test]
  fn push_dedupes_by_replica_freshest_wins() {
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 5, 10, t));
    p.push(entry(1, 9, 99, t + Duration::from_millis(1)));
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 9);
  }

  #[test]
  fn push_rejects_stale_probe_for_same_replica() {
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 9, 99, t + Duration::from_millis(10))); // fresh first
    p.push(entry(1, 5, 10, t)); // stale arriving late
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 9); // fresh probe still wins
  }

  #[test]
  fn fifo_evicts_oldest_by_received_at_not_insertion_order() {
    let mut p = pool(2, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 0, 0, t + Duration::from_millis(20)));
    p.push(entry(2, 0, 0, t + Duration::from_millis(10))); // older despite later push
    p.push(entry(3, 0, 0, t + Duration::from_millis(30))); // triggers FIFO
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r.len(), 2);
    assert!(!r.contains(&2));
  }

  #[test]
  fn b_reuse_below_one_clamps_to_one() {
    let mut p = pool(4, 0.3, 0.0); // pool() clamps this to 1.0
    p.push(entry(1, 0, 0, Instant::now()));
    p.mark_used(0);
    assert!(p.is_empty()); // budget = 1, evicts on first use
  }

  #[test]
  fn mark_used_bumps_rif_and_evicts_at_budget() {
    let mut p = pool(4, 2.0, 0.0);
    p.push(entry(1, 5, 10, Instant::now()));

    p.mark_used(0);
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 6);

    p.mark_used(0);
    assert!(p.is_empty());
  }

  #[test]
  fn evict_per_query_alternates_oldest_then_worst() {
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(entry(1, 1, 1, t)); // oldest
    p.push(entry(2, 100, 1, t + Duration::from_millis(1))); // hot
    p.push(entry(3, 1, 50, t + Duration::from_millis(2)));

    p.evict_per_query(75);
    assert!(p.iter().all(|e| e.replica_idx != 1)); // oldest gone

    p.evict_per_query(75);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![3]); // hot replica 2 gone
  }

  #[test]
  fn remove_worst_falls_back_to_cold_max_latency() {
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(entry(1, 0, 1, t));
    p.push(entry(2, 0, 50, t + Duration::from_millis(1)));
    p.push(entry(3, 0, 200, t + Duration::from_millis(2))); // max latency

    p.evict_per_query(0); // oldest = 1
    p.evict_per_query(0); // cold worst = 3
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn evict_expired_drops_aged_probes() {
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(entry(1, 0, 0, t)); // 200ms old at on_query
    p.push(entry(2, 0, 0, t + Duration::from_millis(150))); // 50ms old
    p.evict_expired(t + Duration::from_millis(200));
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn on_query_with_picked_bumps_rif_and_can_evict() {
    let mut p = pool(4, 2.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 5, 10, t));
    p.select_replica(t + Duration::from_millis(1), 5);
    assert_eq!(p.iter().next().unwrap().rif, 6); // self-send compensation
    p.select_replica(t + Duration::from_millis(2), 5);
    assert!(p.is_empty()); // budget=2 reached
  }

  #[test]
  fn basic_hcl_hot_test() {
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(entry(0, 100, 20, t));
    p.push(entry(1, 50, 20, t));
    let selected = p.select_by_hcl(75).unwrap();
    assert_eq!(1, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_hot_only_hot_test() {
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(0, 100, 20, t));
    p.push(entry(1, 50, 20, t));
    let selected = p.select_by_hcl(0).unwrap();
    assert_eq!(1, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_hot_inverse_test() {
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(0, 100, 20, t));
    p.push(entry(1, 50, 20, t));
    let selected = p.select_by_inverse_hcl(40).unwrap();
    assert_eq!(0, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_cold_test() {
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(0, 100, 5, t));
    p.push(entry(1, 50, 20, t));
    let selected = p.select_by_hcl(100).unwrap();
    assert_eq!(0, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_cold_test_inverse() {
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(0, 100, 5, t));
    p.push(entry(1, 50, 20, t));
    let selected = p.select_by_inverse_hcl(100).unwrap();
    assert_eq!(1, p.entries[selected].replica_idx);
  }

  #[test]
  fn accurate_q_rif_hot_cold_test() {
    let mut p = pool(10, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(0, 10, 20, t));
    p.push(entry(1, 30, 20, t));
    p.push(entry(2, 50, 19, t));
    p.push(entry(3, 70, 1, t));
    p.push(entry(4, 90, 1, t));

    let boundary = p.partition_cold_hot(60);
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
  fn empty_pool_hcl_test() {
    let mut p = pool(4, 1.0, 0.0);
    assert_eq!(p.partition_cold_hot(60), 0);
    assert!(p.select_by_hcl(60).is_none());
    assert!(p.select_by_inverse_hcl(60).is_none());
  }

  #[test]
  fn replica_remove_test() {
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(entry(0, 100, 20, t));
    p.push(entry(1, 50, 20, t));
    let selected = p.select_by_hcl(40).unwrap();
    assert_eq!(1, p.entries[selected].replica_idx);
    p.remove_replica(1);
    let selected = p.select_by_hcl(40).unwrap();
    assert_eq!(0, p.entries[selected].replica_idx);

    p.remove_replica(99); // remove non-existent
  }
  #[test]
  fn empty_pool_remove_test() {
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    p.remove_worst_hcl(60); // Does not throw/panic
  }

  #[test]
  fn remove_oldest_empty_test() {
    let mut p = pool(4, 1.0, 0.0);
    p.remove_oldest();
  }

  #[test]
  fn hot_entry_never_picked_if_cold_available_test() {
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 0, 1000, t));
    p.push(entry(2, 100, 10, t));

    assert_eq!(p.select_replica(t, 50), Some(1));
  }

  #[test]
  fn remove_oldest_test() {
    let mut p = pool(10, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(0, 10, 20, t));
    p.push(entry(1, 90, 1, t));

    let boundary = p.partition_cold_hot(60);
    p.remove_oldest();

    let cold_replicas: Vec<u32> = p.entries[.. boundary]
      .iter()
      .map(|e| e.replica_idx)
      .collect();
    let hot_replicas: Vec<u32> = p.entries[boundary ..]
      .iter()
      .map(|e| e.replica_idx)
      .collect();
    assert_eq!(cold_replicas, vec![1]);
    assert!(hot_replicas.is_empty());
  }
}
