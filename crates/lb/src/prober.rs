use crate::metrics::{ProbeRecorder, Recorder};
use crate::probe_pool::{ProbeEntry, ProbePool};
use crate::rif_distribution::RifDistribution;
use envoy_proxy_dynamic_modules_rust_sdk::EnvoyLoadBalancer;
use prequal_common::ProbePayload;
use rand::rngs::ThreadRng;
use rand::seq::index::sample;
use reqwest::Client;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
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
  recorder: Arc<Mutex<Recorder>>,
}

impl Prober {
  pub fn new(
    probe_rate: f32,
    probe_pool: Arc<Mutex<ProbePool>>,
    rif_distribution: Arc<Mutex<RifDistribution>>,
    recorder: Arc<Mutex<Recorder>>,
  ) -> Self {
    Prober {
      probe_rate,
      probe_rate_remainder: 0.0,
      probe_pool,
      rif_distribution,
      recorder,
    }
  }

  async fn send_probe(replica: &Replica) -> Result<ProbeResult, ProbeError> {
    let t0 = Instant::now();
    let url = format!("http://{}/probe", replica.address);
    let response = HTTP_CLIENT.get(&url).send().await?.error_for_status()?;

    let headers = response.headers();
    let get_from_header = |header_key: &str| headers.get(header_key).and_then(|v| v.to_str().ok());

    let payload = ProbePayload::from_header_values(
      get_from_header(prequal_common::HEADER_RIF),
      get_from_header(prequal_common::HEADER_LATENCY_US),
    )
    .ok_or(ProbeError::BadPayload)?;

    let t1 = Instant::now();
    let rtt_us = t1.duration_since(t0).as_micros() as u64;
    Ok(ProbeResult {
      rif: payload.rif as usize,
      latency_us: payload.latency_us,
      rtt_us,
      arrived_at: t1,
    })
  }

  /// Uses a separate thread to send probes to replicas
  pub fn send_probes(&mut self, envoy_lb: &dyn EnvoyLoadBalancer, healthy_host_count: usize) {
    let handle = PROBER_RUNTIME.handle();
    let probe_amount = self.next_probe_count();

    // if a replica returns None as the ip it's filtered out here, so the amount of probes sent
    // might be lower than the computed probe amount.
    let replica_ips = Self::pick_replicas_to_probe(probe_amount, healthy_host_count)
      .iter()
      .filter_map(|index| {
        let address = envoy_lb.get_healthy_host_address(0, *index)?;
        Some(Replica {
          index: *index,
          address,
          _priority: 0,
        })
      })
      .collect::<Vec<Replica>>();

    let probe_pool = self.probe_pool.clone();
    let rif_distribution = self.rif_distribution.clone();
    let recorder = self.recorder.clone();
    handle.spawn(async move {
      Self::send_probes_and_update_pool(replica_ips, probe_pool, rif_distribution, recorder).await;
    });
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
    recorder: Arc<Mutex<Recorder>>,
  ) {
    // Carry `Replica` with the result so a failure can be attributed to its
    // backend (reqwest::Error does not reliably hold the address).
    let mut probes = JoinSet::<(Replica, Result<ProbeResult, ProbeError>)>::new();

    for replica in replicas {
      recorder
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .record_probe_sent(replica.index as u32);

      probes.spawn(async move {
        let result = Self::send_probe(&replica).await;
        (replica, result)
      });
    }

    while let Some(joined) = probes.join_next().await {
      let Ok((replica, result)) = joined else {
        continue;
      };
      match result {
        Ok(probe_result) => {
          let entry = ProbeEntry::new(
            replica.index as u32,
            probe_result.rif as u32,
            probe_result.latency_us,
            probe_result.arrived_at,
          );

          if let Ok(mut distribution) = rif_distribution.lock() {
            distribution.push(probe_result.rif as u32);
          }

          let mut rec = recorder.lock().unwrap_or_else(PoisonError::into_inner);
          if let Ok(mut pool) = probe_pool.lock() {
            pool.push(entry, &mut *rec);
          }
          rec.record_probe_ok(replica.index as u32, probe_result.rtt_us);
        },
        Err(err) => {
          let mut rec = recorder.lock().unwrap_or_else(PoisonError::into_inner);
          if let ProbeError::Http(e) = err
            && e.is_timeout()
          {
            rec.record_probe_timeout(replica.index as u32);
          } else {
            rec.record_probe_failed(replica.index as u32);
          }
        },
      }
    }
  }
}

#[derive(Clone, Debug)]
struct Replica {
  pub address: String,
  pub index: usize,
  pub _priority: usize,
}

struct ProbeResult {
  rif: usize,
  latency_us: u32,
  rtt_us: u64,
  arrived_at: Instant,
}

enum ProbeError {
  Http(reqwest::Error),
  BadPayload,
}

impl From<reqwest::Error> for ProbeError {
  fn from(e: reqwest::Error) -> Self {
    ProbeError::Http(e)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::MockEnvoyLbConfig;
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
    let recorder = Arc::new(Mutex::new(Recorder::new(Arc::new(MockEnvoyLbConfig::new()))));
    let prober = Prober::new(1.0, probe_pool.clone(), rif_distribution.clone(), recorder);
    assert_eq!(prober.probe_rate_remainder, 0.0);
    assert_eq!(prober.probe_rate, 1.0);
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
