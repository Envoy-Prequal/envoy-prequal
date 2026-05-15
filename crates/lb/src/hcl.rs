// Needs to be adapted later when probing is implemented
#[derive(PartialEq, Debug)]
pub struct ProbeEntry {
  pub replica_idx: u32,
  pub rif: u32,
  pub latency: u32,     //Duration,
  pub received_at: u32, //Instant,
  pub uses: u32,
}

pub fn get_hot_cold(
  mut pool: Vec<&ProbeEntry>,
  q_rif: f32,
) -> (Vec<&ProbeEntry>, Vec<&ProbeEntry>) {
  // "classify pool elements as hot if their RIF exceeds a specified
  // quantile (QRIF) of the estimated distribution, otherwise cold."
  //let mut sorted_pool: Vec<&ProbeEntry> = pool.clone();
  pool.sort_unstable_by_key(|a| a.rif);
  let boundary_index = pool.len().min(pool.len() - 1) as f32 * q_rif;
  let threshold_rif = pool[boundary_index.floor() as usize].rif;

  pool
    .into_iter()
    .partition(|entry| entry.rif > threshold_rif)
}

pub fn select_by_hcl(pool: Vec<&ProbeEntry>, q_rif: f32) -> &ProbeEntry {
  // "QRIF ∈ [0.6, 0.9] is a good choice", 0 is RIF-only control
  if pool.is_empty() {
    panic!()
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

pub fn select_by_inverse_hcl(pool: Vec<&ProbeEntry>, q_rif: f32) -> &ProbeEntry {
  // Always select the worst probe
  if pool.is_empty() {
    panic!()
  }
  let (hot_pool, cold_pool) = get_hot_cold(pool, q_rif);

  // Assume pool is not empty
  if cold_pool.is_empty() {
    // "if all probes in the pool are hot, then the one with lowest RIF is chosen"
    hot_pool.last().unwrap()
  } else {
    // "otherwise, the cold probe with the lowest latency is chosen.
    cold_pool
        .iter()
        .max_by(|a, b| a.latency.cmp(&b.latency))
        .unwrap()
  }
}

#[test]
pub fn basic_hcl_hot_test() {
  let p1: ProbeEntry = ProbeEntry {
    replica_idx: 0,
    rif: 100,
    latency: 0,
    received_at: 100,
    uses: 100,
  };
  let p2: ProbeEntry = ProbeEntry {
    replica_idx: 1,
    rif: 50,
    latency: 100,
    received_at: 100,
    uses: 100,
  };
  let pool = Vec::from([&p1, &p2]);
  assert_eq!(&p2, select_by_hcl(pool, 0.5));
}

#[test]
pub fn basic_hcl_cold_test() {
  let p1: ProbeEntry = ProbeEntry {
    replica_idx: 0,
    rif: 100,
    latency: 0,
    received_at: 100,
    uses: 100,
  };
  let p2: ProbeEntry = ProbeEntry {
    replica_idx: 1,
    rif: 50,
    latency: 100,
    received_at: 100,
    uses: 100,
  };
  let pool = Vec::from([&p1, &p2]);
  assert_eq!(&p1, select_by_hcl(pool, 1.0));
}