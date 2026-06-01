use crate::probe_pool::ProbeEntry;

/// Which side of the RIF quantile boundary the HCL pick fell on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Partition {
  Hot,
  Cold,
}

/// RIF value at the `q_rif` quantile boundary; `None` on an empty pool. Probes
/// with `rif > threshold` are hot, the rest cold.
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

/// Selects the next replica via Hot-Cold Lex (HCL), returning the pick and its
/// partition. Panics on an empty pool — callers must check upstream.
pub fn select_by_hcl(pool: &[ProbeEntry], q_rif: f32) -> (&ProbeEntry, Partition) {
  if pool.is_empty() {
    panic!("select_by_hcl called with empty pool")
  }
  let (hot_pool, cold_pool) = get_hot_cold(pool, q_rif);

  if cold_pool.is_empty() {
    // Effectively unreachable: `threshold` is an RIF value taken from the pool
    // (the boundary sample), and that sample is itself cold (`rif > threshold`
    // is false), so cold_pool always holds >= 1 entry. Kept as a defensive
    // fallback for the paper's "all probes hot -> lowest RIF" rule.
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
  fn hcl_prefers_cold_over_hot() {
    // threshold = 50 (boundary sample), so rif=100 is hot, rif=50 is cold.
    // HCL picks the cold replica over the hot one.
    let pool = [
      ProbeEntry::new(0, 100, Duration::from_millis(20), Instant::now()),
      ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now()),
    ];
    let (pick, part) = select_by_hcl(&pool, 0.5);
    assert_eq!(&pool[1], pick);
    assert_eq!(part, Partition::Cold);
  }

  #[test]
  fn hcl_all_cold_picks_lowest_latency() {
    // q_rif=1.0 → threshold = max rif (100); nothing exceeds it, so both are
    // cold and the lowest-latency cold probe wins.
    let pool = [
      ProbeEntry::new(0, 100, Duration::from_millis(5), Instant::now()),
      ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now()),
    ];
    let (pick, part) = select_by_hcl(&pool, 1.0);
    assert_eq!(&pool[0], pick);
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
