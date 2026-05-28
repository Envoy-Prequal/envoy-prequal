use crate::probe_pool::ProbeEntry;

pub fn get_hot_cold(pool: &[ProbeEntry], q_rif: f32) -> (Vec<&ProbeEntry>, Vec<&ProbeEntry>) {
  if pool.is_empty() {
    return (vec![], vec![]);
  }
  // "classify pool elements as hot if their RIF exceeds a specified
  // quantile (QRIF) of the estimated distribution, otherwise cold."
  let mut sorted_pool: Vec<&ProbeEntry> = pool.iter().collect();
  sorted_pool.sort_unstable_by_key(|a| a.rif);
  let boundary_index = (sorted_pool.len() - 1) as f32 * q_rif;
  let threshold_rif = sorted_pool[boundary_index.floor() as usize].rif;

  sorted_pool
    .into_iter()
    .partition(|entry| entry.rif > threshold_rif)
}

pub fn select_by_hcl(pool: &[ProbeEntry], q_rif: f32) -> &ProbeEntry {
  // "QRIF ∈ [0.6, 0.9] is a good choice", 0 is RIF-only control
  if pool.is_empty() {
    panic!("select_by_hcl called with empty pool")
  }
  let (hot_pool, cold_pool) = get_hot_cold(pool, q_rif);

  // Assume pool is not empty
  if cold_pool.is_empty() {
    // "if all probes in the pool are hot, then the one with lowest RIF is chosen"
    hot_pool.first().unwrap()
  } else {
    // "otherwise, the cold probe with the lowest latency is chosen.
    cold_pool
      .iter()
      .min_by(|a, b| a.latency.cmp(&b.latency))
      .unwrap()
  }
}

pub fn select_by_inverse_hcl(pool: &[ProbeEntry], q_rif: f32) -> &ProbeEntry {
  // Always select the worst probe
  if pool.is_empty() {
    panic!("select_by_inverse_hcl called with empty pool")
  }
  let (hot_pool, cold_pool) = get_hot_cold(pool, q_rif);

  // Assume pool is not empty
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
    assert_eq!(&pool[1], select_by_hcl(&pool, 0.5));
  }

  #[test]
  fn basic_hcl_cold_test() {
    let p1: ProbeEntry = ProbeEntry::new(0, 100, Duration::from_millis(5), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now());
    let pool = [p1, p2];
    assert_eq!(&pool[0], select_by_hcl(&pool, 1.0));
  }
}
