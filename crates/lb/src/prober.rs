use crate::probe_pool::{ProbeEntry, ProbePool};
use crate::rif_distribution::RifDistribution;
use envoy_proxy_dynamic_modules_rust_sdk::EnvoyLoadBalancer;
use prequal_common::ProbePayload;
use rand::rngs::ThreadRng;
use rand::seq::index::sample;
use reqwest::Client;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;
use tokio::task::JoinSet;

static PROBER_RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
  tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .enable_all()
    .build()
    .unwrap()
});

static HTTP_CLIENT: LazyLock<Client> = LazyLock::new(|| {
  Client::builder()
    .timeout(Duration::from_millis(3))
    .build()
    .unwrap()
});

/// Keeps track of the per-thread state for the prober
pub struct ProberState {
  probe_rate_remainder: f64,
}

impl ProberState {
  pub fn new() -> Self {
    ProberState {
      probe_rate_remainder: 0.0,
    }
  }
}

#[derive(Clone, Debug)]
struct Replica {
  address: String,
  index: usize,
  _priority: usize,
}

struct ProbeResult {
  rif: usize,
  latency_us: u32,
  replica: Replica,
}

fn get_probe_amount(probe_rate: f64, prober_state: &mut ProberState) -> usize {
  let mut probe_amount = probe_rate.floor() as usize;
  prober_state.probe_rate_remainder += probe_rate - probe_amount as f64;
  if prober_state.probe_rate_remainder >= 1.0 {
    prober_state.probe_rate_remainder -= 1.0;
    probe_amount += 1;
  }
  probe_amount
}

fn get_replica_ips_to_probe(
  envoy_lb: &dyn EnvoyLoadBalancer,
  prober_state: &mut ProberState,
  probe_rate: f64,
  healthy_host_count: usize,
) -> Vec<Replica> {
  // compute the number of probes to send based on the probe rate and the remainder from the
  // previous call
  let probe_amount = get_probe_amount(probe_rate, prober_state);

  // if a replica returns None as the ip it's filtered out here, so the amount of probes sent might
  // be lower than the computed probe amount.
  pick_replicas_to_probe(probe_amount, healthy_host_count)
    .iter()
    .filter_map(|index| {
      let address = envoy_lb.get_healthy_host_address(0, *index)?;
      Some(Replica {
        index: *index,
        address,
        _priority: 0,
      })
    })
    .collect::<Vec<Replica>>()
}

/// Uses a separate thread to send probes to replicas
pub fn send_probes_async(
  envoy_lb: &dyn EnvoyLoadBalancer,
  prober_state: &mut ProberState,
  probe_rate: f64,
  healthy_host_count: usize,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
) {
  let handle = PROBER_RUNTIME.handle();

  let replica_ips =
    get_replica_ips_to_probe(envoy_lb, prober_state, probe_rate, healthy_host_count);

  handle.spawn(async move {
    send_probes_and_update_pool(replica_ips, probe_pool, rif_distribution).await;
  });
}


pub fn send_probes_sync(
  envoy_lb: &dyn EnvoyLoadBalancer,
  prober_state: &mut ProberState,
  probe_rate: f64,
  healthy_host_count: usize,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
) {
  let replica_ips =
    get_replica_ips_to_probe(envoy_lb, prober_state, probe_rate, healthy_host_count);

  PROBER_RUNTIME.block_on(async move {
    let _ = tokio::time::timeout(
      Duration::from_millis(150),
      send_probes_and_update_pool(replica_ips, probe_pool, rif_distribution),
    )
    .await;
  });
}

fn pick_replicas_to_probe(probe_amount: usize, healthy_host_count: usize) -> Vec<usize> {
  let mut rng = ThreadRng::default();

  let distinct_indices = sample(
    &mut rng,
    healthy_host_count,
    probe_amount.min(healthy_host_count),
  );
  distinct_indices.into_vec()
}

async fn send_probes_and_update_pool(
  replicas: Vec<Replica>,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
) -> () {
  let mut probes = JoinSet::<Result<ProbeResult, reqwest::Error>>::new();

  for replica in replicas {
    probes.spawn(async move { send_probe(&replica).await });
  }

  while let Some(result) = probes.join_next().await {
    if let Ok(Ok(probe_result)) = result {
      let entry = ProbeEntry::new(
        probe_result.replica.index as u32,
        probe_result.rif as u32,
        probe_result.latency_us,
        Instant::now(),
      );

      if let Ok(mut pool) = probe_pool.lock() {
        pool.push(entry);
      }
      if let Ok(mut distribution) = rif_distribution.lock() {
        distribution.push(probe_result.rif as u32);
      }
    }
  }
}

async fn send_probe(replica: &Replica) -> Result<ProbeResult, reqwest::Error> {
  let url = format!("http://{}/probe", replica.address);
  let response = HTTP_CLIENT.get(&url).send().await?.error_for_status()?;

  let payload: ProbePayload = response.json().await?;

  Ok(ProbeResult {
    rif: payload.rif as usize,
    latency_us: payload.latency_us,
    replica: replica.clone(),
  })
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::collections::HashSet;

  #[test]
  fn test_prober_state_initialization() {
    let state = ProberState::new();
    assert_eq!(state.probe_rate_remainder, 0.0);
  }

  #[test]
  fn test_pick_replicas_to_probe_within_bounds() {
    let healthy_count = 10;
    let amount = 3;
    let replicas = pick_replicas_to_probe(amount, healthy_count);

    assert_eq!(replicas.len(), amount);

    let unique: HashSet<_> = replicas.iter().cloned().collect();
    assert_eq!(unique.len(), amount, "Should pick distinct unique indices");

    for &idx in &replicas {
      assert!(
        idx < healthy_count,
        "Index should be within 0..healthy_host_count"
      );
    }
  }

  #[test]
  fn test_pick_replicas_to_probe_exceeds_bounds() {
    // If we ask for more probes than the healthy host count,
    // it should cleanly cap at the healthy host count.
    let healthy_count = 5;
    let amount = 10;
    let replicas = pick_replicas_to_probe(amount, healthy_count);

    assert_eq!(replicas.len(), healthy_count);

    let unique: HashSet<_> = replicas.iter().cloned().collect();
    assert_eq!(
      unique.len(),
      healthy_count,
      "Should pick distinct unique indices"
    );
  }

  #[test]
  fn test_pick_replicas_to_probe_zero_amount() {
    let replicas = pick_replicas_to_probe(0, 10);
    assert!(replicas.is_empty());
  }

  #[test]
  fn test_pick_replicas_to_probe_zero_healthy() {
    let replicas = pick_replicas_to_probe(5, 0);
    assert!(replicas.is_empty());
  }
}
