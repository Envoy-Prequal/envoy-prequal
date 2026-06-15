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
pub struct Prober {
  probe_rate: f32,
  probe_rate_remainder: f32,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  sync_probing: bool,
}

impl Prober {
  pub fn new(
    probe_rate: f32,
    sync_probing: bool,
    probe_pool: Arc<Mutex<ProbePool>>,
    rif_distribution: Arc<Mutex<RifDistribution>>,
  ) -> Self {
    Prober {
      probe_rate,
      probe_rate_remainder: 0.0,
      probe_pool,
      rif_distribution,
      sync_probing,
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

  /// Probes a selection of replicas, either asynchronously (spawned on the prober runtime) or
  /// synchronously (blocking on the runtime with a bounded timeout) depending on `sync_probing`.
  pub fn send_probes(&mut self, envoy_lb: &dyn EnvoyLoadBalancer, healthy_host_count: usize) {
    let replica_ips = self.pick_replica_ips(envoy_lb, healthy_host_count);
    let probe_pool = self.probe_pool.clone();
    let rif_distribution = self.rif_distribution.clone();

    if self.sync_probing {
      PROBER_RUNTIME.block_on(async move {
        let _ = tokio::time::timeout(
          Duration::from_millis(150),
          Self::send_probes_and_update_pool(replica_ips, probe_pool, rif_distribution),
        )
        .await;
      });
    } else {
      PROBER_RUNTIME.handle().spawn(async move {
        Self::send_probes_and_update_pool(replica_ips, probe_pool, rif_distribution).await;
      });
    }
  }

  /// Picks the replicas to probe this round and resolves them to addressable `Replica`s.
  fn pick_replica_ips(
    &mut self,
    envoy_lb: &dyn EnvoyLoadBalancer,
    healthy_host_count: usize,
  ) -> Vec<Replica> {
    let probe_amount = self.next_probe_count();

    // if a replica returns None as the ip it's filtered out here, so the amount of probes sent
    // might be lower than the computed probe amount.
    Self::pick_replicas_to_probe(probe_amount, healthy_host_count)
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

  // compute the number of probes to send based on the probe rate and the remainder from the
  // previous calls
  fn next_probe_count(&mut self) -> usize {
    let count = self.probe_rate + self.probe_rate_remainder;
    let floor = count.floor();
    self.probe_rate_remainder = count - floor;
    floor as usize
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
      probes.spawn(async move { Self::send_probe(&replica).await });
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

#[cfg(test)]
mod tests {
  use super::*;
  use std::collections::HashSet;

  #[test]
  fn test_prober_state_initialization() {
    let probe_pool = Arc::new(Mutex::new(ProbePool::new(
      10,
      Duration::from_secs(60),
      0.5,
      0.5,
    )));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let prober = Prober::new(1.0, false, probe_pool.clone(), rif_distribution.clone());
    assert_eq!(prober.probe_rate_remainder, 0.0);
    assert_eq!(prober.probe_rate, 1.0);
    assert!(!prober.sync_probing);
    assert!(Arc::ptr_eq(&probe_pool, &prober.probe_pool));
    assert!(Arc::ptr_eq(&rif_distribution, &prober.rif_distribution));
  }

  #[test]
  fn test_pick_replicas_to_probe_within_bounds() {
    let healthy_count = 10;
    let amount = 3;
    let replicas = Prober::pick_replicas_to_probe(amount, healthy_count);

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
    let replicas = Prober::pick_replicas_to_probe(amount, healthy_count);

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
    let replicas = Prober::pick_replicas_to_probe(0, 10);
    assert!(replicas.is_empty());
  }

  #[test]
  fn test_pick_replicas_to_probe_zero_healthy() {
    let replicas = Prober::pick_replicas_to_probe(5, 0);
    assert!(replicas.is_empty());
  }
}
