use crate::probe_pool::ProbeEntry;

/// Which side of the RIF quantile boundary a probe falls on. Returned alongside
/// the selected probe so callers can attribute the pick without recomputing
/// the partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Partition {
  Hot,
  Cold,
}

/// RIF value at the `q_rif` quantile boundary. Probes with `rif > threshold`
/// are hot; the rest are cold. Returns `None` on an empty pool.
pub fn rif_threshold(pool: &[ProbeEntry], q_rif: f32) -> Option<u32> {
  if pool.is_empty() {
    return None;
  }
  let mut sorted: Vec<&ProbeEntry> = pool.iter().collect();
  sorted.sort_unstable_by_key(|a| a.rif);
  let boundary_index = ((sorted.len() - 1) as f32 * q_rif).floor() as usize;
  Some(sorted[boundary_index].rif)
}

pub fn get_hot_cold(pool: &[ProbeEntry], q_rif: f32) -> (Vec<&ProbeEntry>, Vec<&ProbeEntry>) {
  let Some(threshold) = rif_threshold(pool, q_rif) else {
    return (vec![], vec![]);
  };
  // "classify pool elements as hot if their RIF exceeds a specified
  // quantile (QRIF) of the estimated distribution, otherwise cold."
  pool.iter().partition(|entry| entry.rif > threshold)
}

/// Selects the next replica via Hot-Cold Lex (HCL) and reports which partition
/// it came from. Panics if `pool` is empty — callers must check upstream.
pub fn select_by_hcl<'a>(pool: &'a [ProbeEntry], q_rif: f32) -> (&'a ProbeEntry, Partition) {
  // "QRIF ∈ [0.6, 0.9] is a good choice", 0 is RIF-only control
  if pool.is_empty() {
    panic!("select_by_hcl called with empty pool")
  }
  let (hot_pool, cold_pool) = get_hot_cold(pool, q_rif);

  if cold_pool.is_empty() {
    // "if all probes in the pool are hot, then the one with lowest RIF is chosen"
    (hot_pool.first().unwrap(), Partition::Hot)
  } else {
    // "otherwise, the cold probe with the lowest latency is chosen."
    let pick = cold_pool
      .iter()
      .min_by(|a, b| a.latency.cmp(&b.latency))
      .unwrap();
    (pick, Partition::Cold)
  }
}

pub fn select_by_inverse_hcl(pool: &[ProbeEntry], q_rif: f32) -> &ProbeEntry {
  // Always select the worst probe
  if pool.is_empty() {
    panic!("select_by_inverse_hcl called with empty pool")
  }
  let (hot_pool, cold_pool) = get_hot_cold(pool, q_rif);

  if !hot_pool.is_empty() {
    // If there are hot probes, we want to evict the worst hot probe (highest RIF)
    hot_pool.iter().max_by_key(|a| a.rif).unwrap()
  } else {
    // If no hot probes, we evict the worst cold probe (highest latency)
    cold_pool
      .iter()
      .max_by(|a, b| a.latency.cmp(&b.latency))
      .unwrap()
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::time::{Duration, Instant};

  #[test]
  fn basic_hcl_hot_test() {
    let p1: ProbeEntry = ProbeEntry::new(0, 100, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now());
    let pool = [p1, p2];
    let (pick, part) = select_by_hcl(&pool, 0.5);
    assert_eq!(&pool[1], pick);
    assert_eq!(part, Partition::Cold);
  }

  #[test]
  fn basic_hcl_cold_test() {
    let p1: ProbeEntry = ProbeEntry::new(0, 100, Duration::from_millis(5), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now());
    let pool = [p1, p2];
    let (pick, part) = select_by_hcl(&pool, 1.0);
    assert_eq!(&pool[0], pick);
    // q_rif = 1.0 → boundary index points to the highest-RIF probe (p1.rif=100),
    // so threshold = 100. No probe has rif > 100, so cold_pool = both.
    // Cold pick by min latency = p1 (5ms < 20ms) → Cold.
    assert_eq!(part, Partition::Cold);
  }

  #[test]
  fn rif_threshold_empty_returns_none() {
    assert_eq!(rif_threshold(&[], 0.5), None);
  }

  #[test]
  fn rif_threshold_picks_quantile_value() {
    let t = Instant::now();
    let pool = [
      ProbeEntry::new(0, 10, Duration::from_millis(1), t),
      ProbeEntry::new(1, 20, Duration::from_millis(1), t),
      ProbeEntry::new(2, 30, Duration::from_millis(1), t),
    ];
    // sorted rifs = [10, 20, 30]; boundary = floor(2 * 0.5) = 1 → 20.
    assert_eq!(rif_threshold(&pool, 0.5), Some(20));
  }
}
