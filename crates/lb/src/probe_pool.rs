use crate::metrics::PoolRecorder;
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

// Pool of probe responses used by the replica selector.
pub struct ProbePool {
  entries: Vec<ProbeEntry>,
  max_size: usize,
  max_age: Duration,
  b_reuse: f32,
  b_reuse_remainder: f32,
  r_remove: f32,
  r_remove_remainder: f32,
  next_eviction_rule: EvictionRule,
  lower_bound_received_at: Instant,
}

impl ProbePool {
  pub fn new(max_size: usize, max_age: Duration, b_reuse: f32, r_remove: f32) -> Self {
    assert!(max_size >= 1, "max_size must be >= 1");
    assert!(r_remove >= 0.0, "r_remove must be >= 0");
    let b_reuse = b_reuse.max(1.0);
    Self {
      entries: Vec::with_capacity(max_size),
      max_size,
      max_age,
      b_reuse,
      b_reuse_remainder: 0.0,
      r_remove,
      r_remove_remainder: 0.0,
      next_eviction_rule: EvictionRule::Oldest,
      lower_bound_received_at: Instant::now(),
    }
  }

  /// Adds a probe response. If a probe for the same replica already exists,
  /// only the fresher one (by `received_at`) is kept — a stale probe arriving
  /// after a newer one is rejected. The pool holds at most one probe per
  /// replica. If at capacity after de-dupe, evicts the oldest by `received_at`
  /// (FIFO).
  /// Prequal eviction mechanism I.
  pub fn push(&mut self, mut e: ProbeEntry, recorder: &impl PoolRecorder) {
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
  fn mark_used(&mut self, pos: usize, recorder: &impl PoolRecorder) {
    let entry = &mut self.entries[pos];
    entry.uses_left -= 1;
    entry.rif += 1;

    if entry.uses_left == 0 {
      recorder.record_used_eviction();
      self.entries.swap_remove(pos);
    }
  }

  /// Per-query housekeeping. Evicts expired probes, records the self-send
  /// for `picked` if the selector chose a replica from this pool (paper §4
  /// self-send compensation), and applies the per-query "remove worst"
  /// pressure. Pass `picked = None` if the selector fell back to uniform
  /// random because pool occupancy was below the threshold.
  pub fn select_replica(
    &mut self,
    now: Instant,
    rif_threshold: u32,
    recorder: &impl PoolRecorder,
  ) -> Option<u32> {
    self.evict_expired(now, recorder);

    if self.entries.is_empty() {
      return None;
    }

    let (pos, hcl_classification) = self.select_by_hcl(rif_threshold, recorder)?;
    let selected_replica_idx = self.entries[pos].replica_idx;
    recorder.record_hcl_selection(selected_replica_idx, hcl_classification);
    self.mark_used(pos, recorder);
    self.evict_per_query(rif_threshold, recorder);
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

  fn evict_per_query(&mut self, rif_threshold: u32, recorder: &impl PoolRecorder) {
    let remove_count = self.next_remove_count().min(self.entries.len() as u32);
    for _ in 0 .. remove_count {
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
  fn evict_expired(&mut self, now: Instant, recorder: &impl PoolRecorder) {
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
  fn remove_oldest(&mut self, recorder: &impl PoolRecorder) {
    if let Some(pos) = self
      .entries
      .iter()
      .enumerate()
      .min_by_key(|(_, p)| p.received_at)
      .map(|(i, _)| i)
    {
      self.lower_bound_received_at = self.entries[pos].received_at;
      recorder.record_oldest_eviction(self.lower_bound_received_at.elapsed().as_micros() as u64);
      self.entries.swap_remove(pos);
    }
  }

  /// Drops all entries for `replica_idx`. Called when Envoy removes the host
  /// from the cluster so the selector cannot pick a replica that no longer
  /// exists.
  pub fn remove_replica(&mut self, replica_idx: u32, recorder: &impl PoolRecorder) {
    if let Some(pos) = self
      .entries
      .iter()
      .position(|p| p.replica_idx == replica_idx)
    {
      recorder.record_replica_removal_eviction();
      self.entries.swap_remove(pos);
    }
  }

  fn remove_worst_hcl(&mut self, rif_threshold: u32, recorder: &impl PoolRecorder) {
    if self.entries.is_empty() {
      return;
    }

    if let Some((pos, hcl_classification)) = self.select_by_inverse_hcl(rif_threshold, recorder) {
      recorder.record_worst_eviction(hcl_classification);
      self.entries.swap_remove(pos);
    }
  }

  fn partition_cold_hot(&mut self, rif_threshold: u32, recorder: &impl PoolRecorder) -> usize {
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
        break;
      }

      self.entries.swap(boundary_index, upper);
      boundary_index += 1;
      upper -= 1;
    }

    recorder.record_partition(self.entries.len(), boundary_index, rif_threshold);
    boundary_index
  }


  fn select_by_hcl(
    &mut self,
    rif_threshold: u32,
    recorder: &impl PoolRecorder,
  ) -> Option<(usize, HclClassification)> {
    if self.entries.is_empty() {
      return None;
    }
    let boundary_index = self.partition_cold_hot(rif_threshold, recorder);

    if boundary_index == 0 {
      // "if all probes in the pool are hot, then the one with lowest RIF is chosen"
      self
        .entries
        .iter()
        .enumerate()
        .min_by_key(|(_, a)| a.rif)
        .map(|(i, _)| (i, HclClassification::Hot))
    } else {
      // "otherwise, the cold probe with the lowest latency is chosen.
      self.entries[.. boundary_index]
        .iter()
        .enumerate()
        .min_by_key(|(_, a)| a.latency_us)
        .map(|(i, _)| (i, HclClassification::Cold))
    }
  }

  fn select_by_inverse_hcl(
    &mut self,
    rif_threshold: u32,
    recorder: &impl PoolRecorder,
  ) -> Option<(usize, HclClassification)> {
    if self.entries.is_empty() {
      return None;
    }
    let boundary_index = self.partition_cold_hot(rif_threshold, recorder);

    if boundary_index < self.entries.len() {
      // If there are hot probes, we want to evict the worst hot probe (highest RIF)
      self.entries[boundary_index ..]
        .iter()
        .enumerate()
        .max_by_key(|(_, a)| a.rif)
        .map(|(i, _)| (i + boundary_index, HclClassification::Hot))
    } else {
      // If no hot probes, we evict the worst cold probe (highest latency)
      self
        .entries
        .iter()
        .enumerate()
        .max_by_key(|(_, a)| a.latency_us)
        .map(|(i, _)| (i, HclClassification::Cold))
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::cell::RefCell;

  struct MockPoolRecorder {
    hcl_selection: RefCell<Option<(u32, HclClassification)>>,
    oldest_eviction_count: RefCell<u64>,
    oldest_eviction_age: RefCell<Option<u64>>,
    worst_eviction_count: RefCell<u64>,
    worst_eviction_classification: RefCell<Option<HclClassification>>,
    expired_eviction_count: RefCell<u64>,
    used_eviction_count: RefCell<u64>,
    replica_removal_eviction_count: RefCell<u64>,
    pool_size: RefCell<Option<usize>>,
    boundary_index: RefCell<Option<usize>>,
    boundary_rif: RefCell<Option<u32>>,
  }

  impl MockPoolRecorder {
    fn new() -> Self {
      Self {
        hcl_selection: RefCell::new(None),
        oldest_eviction_count: RefCell::new(0),
        oldest_eviction_age: RefCell::new(None),
        worst_eviction_count: RefCell::new(0),
        worst_eviction_classification: RefCell::new(None),
        expired_eviction_count: RefCell::new(0),
        used_eviction_count: RefCell::new(0),
        replica_removal_eviction_count: RefCell::new(0),
        pool_size: RefCell::new(None),
        boundary_index: RefCell::new(None),
        boundary_rif: RefCell::new(None),
      }
    }
  }

  impl PoolRecorder for MockPoolRecorder {
    fn record_hcl_selection(&self, selected: u32, hcl_classification: HclClassification) {
      *self.hcl_selection.borrow_mut() = Some((selected, hcl_classification));
    }

    fn record_oldest_eviction(&self, oldest_age: u64) {
      *self.oldest_eviction_count.borrow_mut() += 1;
      *self.oldest_eviction_age.borrow_mut() = Some(oldest_age);
    }

    fn record_worst_eviction(&self, hcl_classification: HclClassification) {
      *self.worst_eviction_count.borrow_mut() += 1;
      *self.worst_eviction_classification.borrow_mut() = Some(hcl_classification);
    }

    fn record_expired_eviction(&self, count: u64) {
      *self.expired_eviction_count.borrow_mut() += count;
    }

    fn record_used_eviction(&self) {
      *self.used_eviction_count.borrow_mut() += 1;
    }

    fn record_replica_removal_eviction(&self) {
      *self.replica_removal_eviction_count.borrow_mut() += 1;
    }

    fn record_partition(&self, pool_size: usize, boundary_index: usize, rif_threshold: u32) {
      *self.pool_size.borrow_mut() = Some(pool_size);
      *self.boundary_index.borrow_mut() = Some(boundary_index);
      *self.boundary_rif.borrow_mut() = Some(rif_threshold);
    }
  }

  fn pool(max_size: usize, b_reuse: f32, r_remove: f32) -> ProbePool {
    ProbePool::new(max_size, Duration::from_millis(100), b_reuse, r_remove)
  }

  #[test]
  fn select_replica_chooses_correct_entry() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 100, 20, t), &rec); // hot
    p.push(ProbeEntry::new(2, 50, 20, t), &rec); // cold

    // selects cold by lowest latency (tied here, but it's the only cold)
    assert_eq!(p.select_replica(t, 75, &rec), Some(2));
  }

  #[test]
  fn select_replica_empty_pool_returns_none() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    assert_eq!(p.select_replica(t, 75, &rec), None);
  }

  #[test]
  fn push_dedupes_by_replica_freshest_wins() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 5, 10, t), &rec);
    p.push(
      ProbeEntry::new(1, 9, 99, t + Duration::from_millis(1)),
      &rec,
    );
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 9);
  }

  #[test]
  fn push_rejects_stale_probe_for_same_replica() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(
      ProbeEntry::new(1, 9, 99, t + Duration::from_millis(10)),
      &rec,
    ); // fresh first
    p.push(ProbeEntry::new(1, 5, 10, t), &rec); // stale arriving late
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 9); // fresh probe still wins
  }

  #[test]
  fn fifo_evicts_oldest_by_received_at_not_insertion_order() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(2, 1.0, 0.0);
    let t = Instant::now();
    p.push(
      ProbeEntry::new(1, 0, 0, t + Duration::from_millis(20)),
      &rec,
    );
    p.push(
      ProbeEntry::new(2, 0, 0, t + Duration::from_millis(10)),
      &rec,
    ); // older despite later push
    p.push(
      ProbeEntry::new(3, 0, 0, t + Duration::from_millis(30)),
      &rec,
    ); // triggers FIFO
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r.len(), 2);
    assert!(!r.contains(&2));
  }

  #[test]
  fn b_reuse_below_one_clamps_to_one() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 0.3, 0.0); // would panic without clamp
    p.push(ProbeEntry::new(1, 0, 0, Instant::now()), &rec);
    p.mark_used(0, &rec);
    assert!(p.is_empty()); // budget = 1, evicts on first use
  }

  #[test]
  fn mark_used_bumps_rif_and_evicts_at_budget() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 2.0, 0.0);
    p.push(ProbeEntry::new(1, 5, 10, Instant::now()), &rec);

    p.mark_used(0, &rec);
    assert_eq!(p.len(), 1);
    assert_eq!(p.iter().next().unwrap().rif, 6);

    p.mark_used(0, &rec);
    assert!(p.is_empty());
  }

  #[test]
  fn evict_per_query_alternates_oldest_then_worst() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 1, 1, t), &rec); // oldest
    p.push(
      ProbeEntry::new(2, 100, 1, t + Duration::from_millis(1)),
      &rec,
    ); // hot
    p.push(
      ProbeEntry::new(3, 1, 50, t + Duration::from_millis(2)),
      &rec,
    );

    p.evict_per_query(75, &rec);
    assert!(p.iter().all(|e| e.replica_idx != 1)); // oldest gone

    p.evict_per_query(75, &rec);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![3]); // hot replica 2 gone
  }

  #[test]
  fn remove_worst_falls_back_to_cold_max_latency() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 0, 1, t), &rec);
    p.push(
      ProbeEntry::new(2, 0, 50, t + Duration::from_millis(1)),
      &rec,
    );
    p.push(
      ProbeEntry::new(3, 0, 200, t + Duration::from_millis(2)),
      &rec,
    ); // max latency

    p.evict_per_query(0, &rec); // oldest = 1
    p.evict_per_query(0, &rec); // cold worst = 3
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn evict_expired_drops_aged_probes() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 0, 0, t), &rec); // 200ms old at on_query
    p.push(
      ProbeEntry::new(2, 0, 0, t + Duration::from_millis(150)),
      &rec,
    ); // 50ms old
    p.evict_expired(t + Duration::from_millis(200), &rec);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn on_query_with_picked_bumps_rif_and_can_evict() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 2.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(1, 5, 10, t), &rec);
    p.select_replica(t + Duration::from_millis(1), 5, &rec);
    assert_eq!(p.iter().next().unwrap().rif, 6); // self-send compensation
    p.select_replica(t + Duration::from_millis(2), 5, &rec);
    assert!(p.is_empty()); // budget=2 reached
  }

  #[test]
  fn basic_hcl_hot_test() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 20, t), &rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &rec);
    let selected = p.select_by_hcl(75, &rec).unwrap();
    assert_eq!(1, p.entries[selected.0].replica_idx);
  }

  #[test]
  fn basic_hcl_cold_test() {
    let rec = MockPoolRecorder::new();
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(ProbeEntry::new(0, 100, 5, t), &rec);
    p.push(ProbeEntry::new(1, 50, 20, t), &rec);
    let selected = p.select_by_hcl(100, &rec).unwrap();
    assert_eq!(0, p.entries[selected.0].replica_idx);
  }
}
