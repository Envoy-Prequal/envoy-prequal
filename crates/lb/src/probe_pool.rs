use crate::logger::Logger;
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

/// Which side of the RIF quantile boundary the HCL pick fell on. Passed to the
/// [`Logger`] for the hot/cold selection counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Partition {
  Hot,
  Cold,
}

#[derive(Clone)]
enum EvictionRule {
  Oldest,
  Worst,
}

impl EvictionRule {
  fn flip(&self) -> Self {
    match self {
      Self::Oldest => Self::Worst,
      Self::Worst => Self::Oldest,
    }
  }
}

// Pool of probe responses used by the replica selector.
pub struct ProbePool {
  entries: Vec<ProbeEntry>, // paper sets size to 16 entries, Vec is fine
  // consider switching to VecDeque (ring buf) if actually need
  max_size: usize,
  max_age: Duration,
  b_reuse: f32,
  b_reuse_remainder: f32,
  r_remove: f32,
  r_remove_remainder: f32,
  q_rif: f32,
  next_eviction_rule: EvictionRule,
  lower_bound_received_at: Instant,
}

impl ProbePool {
  pub fn new(max_size: usize, max_age: Duration, b_reuse: f32, r_remove: f32, q_rif: f32) -> Self {
    assert!(max_size >= 1, "max_size must be >= 1");
    assert!(r_remove >= 0.0, "r_remove must be >= 0");
    // Paper formula 1: reuselimit = max{1, (1+δ) / ((1-m/n)·rprobe - removeworst)}.
    // The formula can produce sub-1 values; the paper clamps, so we do too.
    let b_reuse = b_reuse.max(1.0);
    Self {
      entries: Vec::with_capacity(max_size),
      max_size,
      max_age,
      b_reuse,
      b_reuse_remainder: 0.0,
      r_remove,
      r_remove_remainder: 0.0,
      q_rif,
      next_eviction_rule: EvictionRule::Oldest,
      lower_bound_received_at: Instant::now(),
    }
  }

  /// Adds a probe response. If a probe for the same replica already exists,
  /// only the fresher one (by `received_at`) is kept — a stale probe arriving
  /// after a newer one is rejected. The pool holds at most one probe per
  /// replica. If at capacity after dedupe, evicts the oldest by `received_at`
  /// (FIFO) and returns `true`; dedupe replacement returns `false`.
  /// Prequal eviction mechanism I.
  pub fn push(&mut self, mut e: ProbeEntry) -> bool {
    if let Some(pos) = self
      .entries
      .iter()
      .position(|p| p.replica_idx == e.replica_idx)
    {
      if self.entries[pos].received_at < e.received_at {
        e.uses_left = self.next_budget();
        self.entries[pos] = e;
      }
      return false;
    }

    let mut evicted = false;
    if self.entries.len() >= self.max_size {
      self.remove_oldest();
      evicted = true;
    }

    e.uses_left = self.next_budget();
    self.entries.push(e);
    evicted
  }

  /// Records that the caller selected `replica_idx` to serve a query. Bumps
  /// the probe's RIF by one (paper §4 self-send compensation: the new query
  /// is now in flight on that replica) and decrements its remaining budget.
  /// Returns `Some(true)` if the probe reached its reuse limit and was evicted,
  /// `Some(false)` if it survived, or `None` if no probe for `replica_idx`
  /// exists in the pool.
  ///
  /// Prequal eviction mechanism II.
  fn mark_used(&mut self, replica_idx: u32) -> Option<bool> {
    let pos = self
      .entries
      .iter()
      .position(|p| p.replica_idx == replica_idx)?;
    let entry = &mut self.entries[pos];
    entry.rif += 1;
    entry.uses_left -= 1;
    let evicted = entry.uses_left == 0;
    if evicted {
      self.entries.swap_remove(pos);
    }
    Some(evicted)
  }

  /// Selects a replica via hot/cold lexical (HCL), returning the chosen replica
  /// index. `None` on an empty pool. Reports the pick (partition + pool
  /// composition gauges) to `log`.
  pub fn select_replica(&mut self, log: &dyn Logger) -> Option<u32> {
    if self.entries.is_empty() {
      return None;
    }
    let (pos, partition) = self.select_by_hcl(self.q_rif)?;
    let replica_idx = self.entries[pos].replica_idx;

    // Pool composition for the selection gauges. `rif > threshold` is hot.
    let threshold = self.rif_threshold();
    let (hot, cold) = match threshold {
      Some(t) => self.entries.iter().fold((0u64, 0u64), |(h, c), e| {
        if e.rif > t { (h + 1, c) } else { (h, c + 1) }
      }),
      None => (0, 0),
    };
    log.selected_hcl(partition, hot, cold, threshold.unwrap_or(0) as u64);

    Some(replica_idx)
  }

  /// Per-query housekeeping. Evicts expired probes, records the self-send
  /// for `picked` if the selector chose a replica from this pool (paper §4
  /// self-send compensation), and applies the per-query "remove worst"
  /// pressure. Pass `picked = None` if the selector fell back to uniform
  /// random because pool occupancy was below the threshold. Reports every
  /// eviction to `log`.
  pub fn on_query(&mut self, now: Instant, picked: Option<u32>, log: &dyn Logger) {
    let expired = self.evict_expired(now);
    log.evicted_expired(expired);

    if picked.and_then(|r| self.mark_used(r)) == Some(true) {
      log.evicted_reuse_budget(1);
    }

    let (oldest, worst) = self.evict_per_query();
    log.evicted_oldest(oldest);
    log.evicted_worst(worst);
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

  /// RIF value at the configured `q_rif` boundary, or `None` on an empty pool.
  /// Probes with `rif > threshold` are hot, the rest cold. Drives the pool
  /// composition gauges in `select_replica`; kept consistent with `get_hot_cold`.
  fn rif_threshold(&self) -> Option<u32> {
    if self.entries.is_empty() {
      return None;
    }
    let mut rifs: Vec<u32> = self.entries.iter().map(|e| e.rif).collect();
    rifs.sort_unstable();

    let boundary_index = Self::hot_cold_boundary(rifs.len(), self.q_rif, |i| rifs[i]);
    if boundary_index == 0 {
      // All hot: threshold below the minimum so every probe counts as hot.
      return Some(rifs[0].saturating_sub(1));
    }
    // Largest cold RIF: hot probes are exactly those with `rif > threshold`.
    Some(rifs[boundary_index - 1])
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

  fn evict_per_query(&mut self) -> (u32, u32) {
    let k = self.next_remove_count();
    let mut oldest = 0;
    let mut worst = 0;
    for _ in 0 .. k {
      if self.entries.is_empty() {
        break;
      }

      match self.next_eviction_rule {
        EvictionRule::Oldest => {
          self.remove_oldest();
          oldest += 1;
        },
        EvictionRule::Worst => {
          self.remove_worst_hcl();
          worst += 1;
        },
      }

      self.next_eviction_rule = self.next_eviction_rule.flip();
    }
    (oldest, worst)
  }

  /// Evict probes that have been received too long ago. Returns how many were
  /// dropped. Skips the scan when the oldest known probe is still within
  /// `max_age` (tracked via `lower_bound_received_at`).
  /// Prequal eviction mechanism III.
  fn evict_expired(&mut self, now: Instant) -> u32 {
    if now.duration_since(self.lower_bound_received_at) < self.max_age {
      return 0;
    }

    let before = self.entries.len();
    self
      .entries
      .retain(|p| now.duration_since(p.received_at) < self.max_age);

    self.lower_bound_received_at = self
      .entries
      .iter()
      .min_by_key(|p| p.received_at)
      .map_or(now, |p| p.received_at);

    (before - self.entries.len()) as u32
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

  fn remove_worst_hcl(&mut self) {
    if self.entries.is_empty() {
      return;
    }

    if let Some(pos) = self.select_by_inverse_hcl(self.q_rif) {
      self.entries.swap_remove(pos);
    }
  }

  fn get_hot_cold(&mut self, q_rif: f32) -> usize {
    self.entries.sort_unstable_by_key(|a| a.rif);
    Self::hot_cold_boundary(self.entries.len(), q_rif, |i| self.entries[i].rif)
  }

  /// First hot index in an ascending-by-RIF sequence of length `len` under
  /// quantile `q_rif`: positions `[0, boundary)` are cold, `[boundary, len)`
  /// hot. `rif_at(i)` returns the RIF at sorted position `i`. Boundary ties
  /// advance into the hot side so equal-RIF probes never straddle the
  /// partition. Returns 0 when all probes are hot, `len` when all are cold.
  fn hot_cold_boundary(len: usize, q_rif: f32, rif_at: impl Fn(usize) -> u32) -> usize {
    let mut boundary_index = (len as f32 * q_rif).floor() as usize;
    if boundary_index == 0 {
      return 0;
    }
    while boundary_index < len && rif_at(boundary_index) == rif_at(boundary_index - 1) {
      boundary_index += 1;
    }
    boundary_index
  }

  fn select_by_hcl(&mut self, q_rif: f32) -> Option<(usize, Partition)> {
    if self.entries.is_empty() {
      return None;
    }
    let boundary_index = self.get_hot_cold(q_rif);

    if boundary_index == 0 {
      // "if all probes in the pool are hot, then the one with lowest RIF is chosen"
      Some((0, Partition::Hot))
    } else {
      // "otherwise, the cold probe with the lowest latency is chosen.
      let pos = self.entries[.. boundary_index]
        .iter()
        .enumerate()
        .min_by_key(|(_, a)| a.latency_us)
        .unwrap()
        .0;
      Some((pos, Partition::Cold))
    }
  }

  fn select_by_inverse_hcl(&mut self, q_rif: f32) -> Option<usize> {
    if self.entries.is_empty() {
      return None;
    }
    let boundary_index = self.get_hot_cold(q_rif);

    if boundary_index < self.entries.len() {
      // If there are hot probes, we want to evict the worst hot probe (highest RIF)
      Some(self.entries.len() - 1)
    } else {
      // If no hot probes, we evict the worst cold probe (highest latency)
      let pos = self.entries[.. boundary_index]
        .iter()
        .enumerate()
        .max_by_key(|&(_, a)| a.latency_us)
        .unwrap()
        .0;
      Some(pos)
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::logger::{Logger, NopLogger};
  use std::sync::atomic::{AtomicU32, Ordering};

  /// Test [`Logger`] that tallies the eviction events `on_query` emits, so tests
  /// can assert eviction counts without `ProbePool` returning them.
  #[derive(Default)]
  struct CountingLogger {
    oldest: AtomicU32,
    worst: AtomicU32,
    expired: AtomicU32,
    reuse_budget: AtomicU32,
  }

  impl CountingLogger {
    fn oldest(&self) -> u32 {
      self.oldest.load(Ordering::Relaxed)
    }
    fn worst(&self) -> u32 {
      self.worst.load(Ordering::Relaxed)
    }
    fn expired(&self) -> u32 {
      self.expired.load(Ordering::Relaxed)
    }
    fn reuse_budget(&self) -> u32 {
      self.reuse_budget.load(Ordering::Relaxed)
    }
  }

  impl Logger for CountingLogger {
    fn evicted_oldest(&self, n: u32) {
      self.oldest.fetch_add(n, Ordering::Relaxed);
    }
    fn evicted_worst(&self, n: u32) {
      self.worst.fetch_add(n, Ordering::Relaxed);
    }
    fn evicted_expired(&self, n: u32) {
      self.expired.fetch_add(n, Ordering::Relaxed);
    }
    fn evicted_reuse_budget(&self, n: u32) {
      self.reuse_budget.fetch_add(n, Ordering::Relaxed);
    }
    fn probes_dispatched(&self, _n: u64) {}
    fn flush_pending(&self) {}
    fn selected_hcl(&self, _partition: Partition, _hot: u64, _cold: u64, _rif_limit: u64) {}
    fn selected_random_fallback(&self) {}
    fn query_complete(&self, _pool_len: usize, _latency_us: u64) {}
    fn staged_probe_ok(&self, _replica_addr: &str, _rtt_us: u64) {}
    fn staged_probe_failed(&self, _replica_addr: &str, _timeout: bool) {}
    fn staged_push_eviction(&self) {}
  }

  fn entry(replica: u32, rif: u32, latency_us: u32, at: Instant) -> ProbeEntry {
    ProbeEntry::new(replica, rif, latency_us, at)
  }

  fn pool(max_size: usize, b_reuse: f32, r_remove: f32) -> ProbePool {
    ProbePool::new(
      max_size,
      Duration::from_millis(100),
      b_reuse,
      r_remove,
      0.75,
    )
  }

  #[test]
  fn select_replica_chooses_correct_entry() {
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 100, 20, t)); // hot
    p.push(entry(2, 50, 20, t)); // cold
    assert_eq!(p.select_replica(&NopLogger), Some(2)); // cold by lowest latency
  }

  #[test]
  fn select_replica_empty_pool_returns_none() {
    let mut p = pool(4, 100.0, 0.0);
    assert_eq!(p.select_replica(&NopLogger), None);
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
  fn push_reports_size_cap_eviction() {
    let mut p = pool(2, 1.0, 0.0);
    let t = Instant::now();
    assert!(!p.push(entry(1, 0, 0, t)));
    assert!(!p.push(entry(2, 0, 0, t + Duration::from_millis(1))));
    assert!(p.push(entry(3, 0, 0, t + Duration::from_millis(2)))); // size cap evicts
  }

  #[test]
  fn push_dedupe_does_not_count_as_eviction() {
    let mut p = pool(2, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 0, 0, t));
    assert!(!p.push(entry(1, 5, 0, t + Duration::from_millis(1)))); // replacement, not eviction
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
    let mut p = pool(4, 0.3, 0.0); // would panic without clamp
    p.push(entry(1, 0, 0, Instant::now()));
    assert_eq!(p.mark_used(1), Some(true)); // budget = 1, evicts on first use
  }

  #[test]
  fn mark_used_unknown_replica_returns_none() {
    let mut p = pool(4, 2.0, 0.0);
    assert_eq!(p.mark_used(99), None);
  }

  #[test]
  fn mark_used_bumps_rif_and_evicts_at_budget() {
    let mut p = pool(4, 2.0, 0.0);
    p.push(entry(1, 5, 10, Instant::now()));
    assert_eq!(p.mark_used(1), Some(false));
    assert_eq!(p.iter().next().unwrap().rif, 6);
    assert_eq!(p.mark_used(1), Some(true));
    assert!(p.is_empty());
  }

  #[test]
  fn evict_per_query_alternates_oldest_then_worst() {
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(entry(1, 1, 1, t)); // oldest
    p.push(entry(2, 100, 1, t + Duration::from_millis(1))); // hot
    p.push(entry(3, 1, 50, t + Duration::from_millis(2)));

    let log = CountingLogger::default();
    p.on_query(t + Duration::from_millis(10), None, &log);
    assert!(p.iter().all(|e| e.replica_idx != 1)); // oldest gone
    assert_eq!(log.oldest(), 1);

    p.on_query(t + Duration::from_millis(20), None, &log);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![3]); // hot replica 2 gone
    assert_eq!(log.worst(), 1);
  }

  #[test]
  fn remove_worst_falls_back_to_cold_max_latency() {
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(entry(1, 0, 1, t));
    p.push(entry(2, 0, 50, t + Duration::from_millis(1)));
    p.push(entry(3, 0, 200, t + Duration::from_millis(2))); // max latency

    p.on_query(t + Duration::from_millis(10), None, &NopLogger); // oldest = 1
    p.on_query(t + Duration::from_millis(20), None, &NopLogger); // cold worst = 3
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn evict_expired_drops_aged_probes() {
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(entry(1, 0, 0, t)); // 200ms old at on_query
    p.push(entry(2, 0, 0, t + Duration::from_millis(150))); // 50ms old
    let log = CountingLogger::default();
    p.on_query(t + Duration::from_millis(200), None, &log);
    assert_eq!(log.expired(), 1);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn on_query_with_picked_bumps_rif_and_can_evict() {
    let mut p = pool(4, 2.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 5, 10, t));
    let log = CountingLogger::default();
    p.on_query(t + Duration::from_millis(1), Some(1), &log);
    assert_eq!(p.iter().next().unwrap().rif, 6); // self-send compensation
    p.on_query(t + Duration::from_millis(2), Some(1), &log);
    assert!(p.is_empty()); // budget=2 reached
    assert_eq!(log.reuse_budget(), 1);
  }

  #[test]
  fn basic_hcl_hot_test() {
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(entry(0, 100, 20, t));
    p.push(entry(1, 50, 20, t));
    let (selected, _) = p.select_by_hcl(0.5).unwrap();
    assert_eq!(1, p.entries[selected].replica_idx);
  }

  #[test]
  fn basic_hcl_cold_test() {
    let mut p = pool(4, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(0, 100, 5, t));
    p.push(entry(1, 50, 20, t));
    let (selected, _) = p.select_by_hcl(1.0).unwrap();
    assert_eq!(0, p.entries[selected].replica_idx);
  }
}
