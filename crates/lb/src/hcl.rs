use crate::probe_pool::ProbeEntry;

pub fn q_rif_sanity_check(q_rif: f32) -> bool {
  (0.0 ..= 1.0).contains(&q_rif)
}

pub fn get_hot_cold(pool: &[ProbeEntry], q_rif: f32) -> (Vec<&ProbeEntry>, Vec<&ProbeEntry>) {
  if pool.is_empty() {
    return (vec![], vec![]);
  }
  if !q_rif_sanity_check(q_rif) {
    panic!("get_hot_cold called out of range q_rif")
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
  if pool.is_empty() || !q_rif_sanity_check(q_rif) {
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
  fn basic_hcl_hot_only_hot_test() {
    let p1: ProbeEntry = ProbeEntry::new(0, 100, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now());
    let pool = [p1, p2];
    assert_eq!(&pool[1], select_by_hcl(&pool, 0.0));
  }
  #[test]
  fn basic_hcl_hot_inverse_test() {
    let p1: ProbeEntry = ProbeEntry::new(0, 100, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now());
    let pool = [p1, p2];
    assert_eq!(&pool[0], select_by_inverse_hcl(&pool, 0.5));
  }

  #[test]
  fn basic_hcl_cold_test() {
    // Since q_rif is one, we select the probe with lowest latency
    let p1: ProbeEntry = ProbeEntry::new(0, 100, Duration::from_millis(5), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now());
    let pool = [p1, p2];
    assert_eq!(&pool[0], select_by_hcl(&pool, 1.0));
  }
  #[test]
  fn basic_hcl_cold_test_inverse() {
    // Since q_rif is one, we select the probe with lowest latency
    let p1: ProbeEntry = ProbeEntry::new(0, 100, Duration::from_millis(5), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 50, Duration::from_millis(20), Instant::now());
    let pool = [p1, p2];
    assert_eq!(&pool[1], select_by_inverse_hcl(&pool, 1.0));
  }
  #[test]
  fn accurate_q_rif_hot_cold_test() {
    // Select the lowest latency cold probe
    let p1: ProbeEntry = ProbeEntry::new(0, 10, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 30, Duration::from_millis(20), Instant::now());
    let p3: ProbeEntry = ProbeEntry::new(2, 50, Duration::from_millis(19), Instant::now());
    let p4: ProbeEntry = ProbeEntry::new(3, 70, Duration::from_millis(1), Instant::now());
    let p5: ProbeEntry = ProbeEntry::new(4, 90, Duration::from_millis(1), Instant::now());
    let pool = [p1, p2, p3, p4, p5];
    let (hot_pool, cold_pool) = get_hot_cold(&pool, 0.6);

    assert_eq!(hot_pool, vec![&pool[3], &pool[4]]);
    assert_eq!(cold_pool, vec![&pool[0], &pool[1], &pool[2]]);
  }

  #[test]
  fn empty_pool_test() {
    let pool = [];
    let (hot_pool, cold_pool) = get_hot_cold(&pool, 0.6);
    assert!(hot_pool.is_empty());
    assert!(cold_pool.is_empty());
  }

  #[test]
  fn accurate_q_rif_test() {
    // Select the lowest latency cold probe
    let p1: ProbeEntry = ProbeEntry::new(0, 10, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 30, Duration::from_millis(20), Instant::now());
    let p3: ProbeEntry = ProbeEntry::new(2, 50, Duration::from_millis(19), Instant::now());
    let p4: ProbeEntry = ProbeEntry::new(3, 70, Duration::from_millis(1), Instant::now());
    let p5: ProbeEntry = ProbeEntry::new(4, 90, Duration::from_millis(1), Instant::now());
    let pool = [p1, p2, p3, p4, p5];
    let (hot_pool, cold_pool) = get_hot_cold(&pool, 0.6);

    assert_eq!(hot_pool, vec![&pool[3], &pool[4]]);
    assert_eq!(cold_pool, vec![&pool[0], &pool[1], &pool[2]]);
  }
  #[test]
  #[should_panic]
  fn invalid_q_rif_upper_test() {
    // Select the lowest latency cold probe
    let p1: ProbeEntry = ProbeEntry::new(0, 10, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 30, Duration::from_millis(20), Instant::now());
    let p3: ProbeEntry = ProbeEntry::new(2, 50, Duration::from_millis(19), Instant::now());
    let p4: ProbeEntry = ProbeEntry::new(3, 70, Duration::from_millis(1), Instant::now());
    let p5: ProbeEntry = ProbeEntry::new(4, 90, Duration::from_millis(1), Instant::now());
    let pool = [p1, p2, p3, p4, p5];
    select_by_hcl(&pool, 1.1);
  }
  #[test]
  #[should_panic]
  fn invalid_q_rif_lower_test() {
    // Select the lowest latency cold probe
    let p1: ProbeEntry = ProbeEntry::new(0, 10, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 30, Duration::from_millis(20), Instant::now());
    let p3: ProbeEntry = ProbeEntry::new(2, 50, Duration::from_millis(19), Instant::now());
    let p4: ProbeEntry = ProbeEntry::new(3, 70, Duration::from_millis(1), Instant::now());
    let p5: ProbeEntry = ProbeEntry::new(4, 90, Duration::from_millis(1), Instant::now());
    let pool = [p1, p2, p3, p4, p5];
    select_by_hcl(&pool, -0.1);
  }
  #[test]
  #[should_panic]
  fn get_got_cold_invalid_upper_q_rif_test() {
    // Select the lowest latency cold probe
    let p1: ProbeEntry = ProbeEntry::new(0, 10, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 30, Duration::from_millis(20), Instant::now());
    let p3: ProbeEntry = ProbeEntry::new(2, 50, Duration::from_millis(19), Instant::now());
    let p4: ProbeEntry = ProbeEntry::new(3, 70, Duration::from_millis(1), Instant::now());
    let p5: ProbeEntry = ProbeEntry::new(4, 90, Duration::from_millis(1), Instant::now());
    let pool = [p1, p2, p3, p4, p5];
    get_hot_cold(&pool, 1.1);
  }
  #[test]
  #[should_panic]
  fn get_got_cold_invalid_lower_q_rif_test() {
    // Select the lowest latency cold probe
    let p1: ProbeEntry = ProbeEntry::new(0, 10, Duration::from_millis(20), Instant::now());
    let p2: ProbeEntry = ProbeEntry::new(1, 30, Duration::from_millis(20), Instant::now());
    let p3: ProbeEntry = ProbeEntry::new(2, 50, Duration::from_millis(19), Instant::now());
    let p4: ProbeEntry = ProbeEntry::new(3, 70, Duration::from_millis(1), Instant::now());
    let p5: ProbeEntry = ProbeEntry::new(4, 90, Duration::from_millis(1), Instant::now());
    let pool = [p1, p2, p3, p4, p5];
    get_hot_cold(&pool, 1.1);
  }

  #[test]
  #[should_panic]
  fn inverse_panic_test() {
    let pool = [];
    select_by_inverse_hcl(&pool, 0.5);
  }
}
