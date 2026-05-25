// Public API has no in-tree callers yet; the selector lands in a later issue.
#![allow(dead_code)]

use crate::hcl::select_by_hcl;
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq)]
pub struct ProbeEntry {
  pub replica_idx: u32,
  pub rif: u32,
  pub latency: Duration,
  pub received_at: Instant,
  uses: u32,
  budget: u32,
}

impl ProbeEntry {
  pub fn new(replica_idx: u32, rif: u32, latency: Duration, received_at: Instant) -> Self {
    Self {
      replica_idx,
      rif,
      latency,
      received_at,
      uses: 0,
      budget: 0,
    }
  }
}

/// Tally of evictions performed during a single `ProbePool::on_query` call.
/// Returned to the caller so observability counters can be incremented at the
/// call site — keeps `ProbePool` itself free of Envoy SDK types.
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct EvictReport {
  pub oldest: u32,
  pub worst: u32,
  pub expired: u32,
  pub reuse_budget: u32,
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
  b_reuse_acc: f32,
  r_remove: f32,
  r_remove_acc: f32,
  next_eviction_rule: EvictionRule,
}

impl ProbePool {
  pub fn new(max_size: usize, max_age: Duration, b_reuse: f32, r_remove: f32) -> Self {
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
      b_reuse_acc: 0.0,
      r_remove,
      r_remove_acc: 0.0,
      next_eviction_rule: EvictionRule::Oldest,
    }
  }

  /// Adds a probe response. If a probe for the same replica already exists,
  /// only the fresher one (by `received_at`) is kept — a stale probe arriving
  /// after a newer one is rejected. The pool holds at most one probe per
  /// replica. If at capacity after dedupe, evicts the oldest by `received_at`
  /// (FIFO).
  /// Prequal eviction mechanism I.
  ///
  /// Returns the number of entries evicted by the size cap (0 or 1). Dedupe
  /// removals are *not* counted as evictions — they overwrite a stale probe
  /// for the same replica, which is bookkeeping, not capacity pressure.
  pub fn push(&mut self, mut e: ProbeEntry) -> u32 {
    if let Some(pos) = self
      .entries
      .iter()
      .position(|p| p.replica_idx == e.replica_idx)
    {
      if self.entries[pos].received_at >= e.received_at {
        return 0;
      }
      self.entries.remove(pos);
    }

    e.uses = 0;
    e.budget = self.next_budget();

    let mut evicted = 0;
    if self.entries.len() >= self.max_size {
      self.remove_oldest();
      evicted = 1;
    }
    self.entries.push(e);
    evicted
  }

  /// Records that the caller selected `replica_idx` to serve a query. Bumps
  /// the probe's RIF by one (paper §4 self-send compensation: the new query
  /// is now in flight on that replica) and increments its use count. Returns
  /// `Some(true)` if the probe reached its reuse limit and was evicted,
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
    entry.uses += 1;
    entry.rif += 1;
    let evicted = entry.uses >= entry.budget;
    if evicted {
      self.entries.remove(pos);
    }
    Some(evicted)
  }

  /// Per-query housekeeping. Evicts expired probes, records the self-send
  /// for `picked` if the selector chose a replica from this pool (paper §4
  /// self-send compensation), and applies the per-query "remove worst"
  /// pressure. Pass `picked = None` if the selector fell back to uniform
  /// random because pool occupancy was below the threshold.
  pub fn on_query(&mut self, now: Instant, picked: Option<u32>) -> EvictReport {
    let expired = self.evict_expired(now);
    let reuse_budget = match picked.and_then(|r| self.mark_used(r)) {
      Some(true) => 1,
      _ => 0,
    };
    let (oldest, worst) = self.evict_per_query();
    EvictReport {
      oldest,
      worst,
      expired,
      reuse_budget,
    }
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
    let floor = self.b_reuse.floor();
    let frac = self.b_reuse - floor;
    self.b_reuse_acc += frac;

    if self.b_reuse_acc >= 1.0 {
      self.b_reuse_acc -= 1.0;
      floor as u32 + 1
    } else {
      floor as u32
    }
  }

  /// Compute the next number of probes to evict.
  /// Uses dithering for fractional rates
  fn next_remove_count(&mut self) -> u32 {
    let floor = self.r_remove.floor();
    let frac = self.r_remove - floor;
    self.r_remove_acc += frac;

    if self.r_remove_acc >= 1.0 {
      self.r_remove_acc -= 1.0;
      floor as u32 + 1
    } else {
      floor as u32
    }
  }

  /// Evict probes that have been received too long ago.
  /// Prequal eviction mehchanism III. Returns the number of probes dropped.
  fn evict_expired(&mut self, now: Instant) -> u32 {
    let before = self.entries.len();
    self
      .entries
      .retain(|p| now.duration_since(p.received_at) < self.max_age);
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
      self.entries.remove(pos);
    }
  }

  /// Drops all entries for `replica_idx`. Called when Envoy removes the host
  /// from the cluster so the selector cannot pick a replica that no longer
  /// exists.
  pub fn remove_replica(&mut self, replica_idx: u32) {
    self.entries.retain(|p| p.replica_idx != replica_idx);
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
          self.remove_worst_hcl(0.6); // Default q_rif for eviction
          worst += 1;
        },
      }

      self.next_eviction_rule = self.next_eviction_rule.flip();
    }
    (oldest, worst)
  }

  pub fn select_replica(&self, q_rif: f32) -> Option<u32> {
    if self.entries.is_empty() {
      None
    } else {
      Some(select_by_hcl(&self.entries, q_rif).replica_idx)
    }
  }

  fn remove_worst_hcl(&mut self, q_rif: f32) {
    if self.entries.is_empty() {
      return;
    }
    let worst_replica_idx = crate::hcl::select_by_inverse_hcl(&self.entries, q_rif).replica_idx;

    if let Some(pos) = self
      .entries
      .iter()
      .position(|p| p.replica_idx == worst_replica_idx)
    {
      self.entries.remove(pos);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn entry(replica: u32, rif: u32, latency_ms: u64, at: Instant) -> ProbeEntry {
    ProbeEntry::new(replica, rif, Duration::from_millis(latency_ms), at)
  }

  fn pool(max_size: usize, b_reuse: f32, r_remove: f32) -> ProbePool {
    ProbePool::new(max_size, Duration::from_millis(100), b_reuse, r_remove)
  }

  #[test]
  fn select_replica_chooses_correct_entry() {
    let mut p = pool(4, 100.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 100, 20, t)); // hot
    p.push(entry(2, 50, 20, t)); // cold
    assert_eq!(p.select_replica(0.5), Some(2)); // selects cold by lowest latency (tied here, but it's the only cold)
  }

  #[test]
  fn select_replica_empty_pool_returns_none() {
    let p = pool(4, 100.0, 0.0);
    assert_eq!(p.select_replica(0.5), None);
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

    let r1 = p.on_query(t + Duration::from_millis(10), None);
    assert!(p.iter().all(|e| e.replica_idx != 1)); // oldest gone
    assert_eq!(
      r1,
      EvictReport {
        oldest: 1,
        worst: 0,
        expired: 0,
        reuse_budget: 0
      }
    );

    let r2 = p.on_query(t + Duration::from_millis(20), None);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![3]); // hot replica 2 gone
    assert_eq!(
      r2,
      EvictReport {
        oldest: 0,
        worst: 1,
        expired: 0,
        reuse_budget: 0
      }
    );
  }

  #[test]
  fn remove_worst_falls_back_to_cold_max_latency() {
    let mut p = pool(4, 100.0, 1.0);
    let t = Instant::now();
    p.push(entry(1, 0, 1, t));
    p.push(entry(2, 0, 50, t + Duration::from_millis(1)));
    p.push(entry(3, 0, 200, t + Duration::from_millis(2))); // max latency

    let r1 = p.on_query(t + Duration::from_millis(10), None); // oldest = 1
    assert_eq!(r1.oldest, 1);
    assert_eq!(r1.worst, 0);
    let r2 = p.on_query(t + Duration::from_millis(20), None); // cold worst = 3
    assert_eq!(r2.oldest, 0);
    assert_eq!(r2.worst, 1);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn evict_expired_drops_aged_probes() {
    let mut p = pool(4, 1.0, 0.0); // max_age = 100ms
    let t = Instant::now();
    p.push(entry(1, 0, 0, t)); // 200ms old at on_query
    p.push(entry(2, 0, 0, t + Duration::from_millis(150))); // 50ms old
    let report = p.on_query(t + Duration::from_millis(200), None);
    assert_eq!(report.expired, 1);
    let r: Vec<u32> = p.iter().map(|e| e.replica_idx).collect();
    assert_eq!(r, vec![2]);
  }

  #[test]
  fn on_query_with_picked_bumps_rif_and_can_evict() {
    let mut p = pool(4, 2.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 5, 10, t));
    let r1 = p.on_query(t + Duration::from_millis(1), Some(1));
    assert_eq!(p.iter().next().unwrap().rif, 6); // self-send compensation
    assert_eq!(r1.reuse_budget, 0);
    let r2 = p.on_query(t + Duration::from_millis(2), Some(1));
    assert!(p.is_empty()); // budget=2 reached
    assert_eq!(r2.reuse_budget, 1);
  }

  #[test]
  fn push_reports_size_cap_eviction() {
    let mut p = pool(2, 1.0, 0.0);
    let t = Instant::now();
    assert_eq!(p.push(entry(1, 0, 0, t)), 0);
    assert_eq!(p.push(entry(2, 0, 0, t + Duration::from_millis(1))), 0);
    assert_eq!(
      p.push(entry(3, 0, 0, t + Duration::from_millis(2))),
      1,
      "size cap should report 1 eviction"
    );
  }

  #[test]
  fn push_dedupe_does_not_count_as_eviction() {
    let mut p = pool(2, 1.0, 0.0);
    let t = Instant::now();
    p.push(entry(1, 0, 0, t));
    assert_eq!(
      p.push(entry(1, 5, 0, t + Duration::from_millis(1))),
      0,
      "dedupe replacement is not an eviction"
    );
  }
}
