use crate::metrics::ProbeRecorder;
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

/// Uses a separate thread to send probes to replicas
pub fn send_probes(
  envoy_lb: &dyn EnvoyLoadBalancer,
  prober_state: &mut ProberState,
  probe_rate: f64,
  healthy_host_count: usize,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  recorder: Arc<Mutex<impl ProbeRecorder + Send + 'static>>,
) {
  let handle = PROBER_RUNTIME.handle();

  // compute the number of probes to send based on the probe rate and the remainder from the
  // previous call
  let mut probe_amount = probe_rate.floor() as usize;
  prober_state.probe_rate_remainder += probe_rate - probe_amount as f64;
  if prober_state.probe_rate_remainder >= 1.0 {
    prober_state.probe_rate_remainder -= 1.0;
    probe_amount += 1;
  }

  // if a replica returns None as the ip it's filtered out here, so the amount of probes sent might
  // be lower than the computed probe amount.
  let replica_ips = pick_replicas_to_probe(probe_amount, healthy_host_count)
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

  // Count probes actually dispatched (post-filter); best-effort.
  // let _ = envoy_lb_config.increment_counter(stats.probe.sent, replica_ips.len() as u64);

  handle.spawn(async move {
    send_probes_and_update_pool(replica_ips, probe_pool, rif_distribution, recorder).await;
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
  recorder: Arc<Mutex<impl ProbeRecorder + Send + 'static>>,
) -> () {
  // Carry `Replica` with the result so a failure can be attributed to its
  // backend (reqwest::Error does not reliably hold the address).
  let mut probes = JoinSet::<(Replica, Result<ProbeResult, ProbeError>)>::new();

  for replica in replicas {
    recorder
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .record_probe_sent(replica.index as u32);

    probes.spawn(async move {
      let result = send_probe(&replica).await;
      (replica, result)
    });
  }

  while let Some(result) = probes.join_next().await {
    let Ok((replica, result)) = result else {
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

        rif_distribution
          .lock()
          .unwrap_or_else(PoisonError::into_inner)
          .push(probe_result.rif as u32);

        let mut rec = recorder.lock().unwrap_or_else(PoisonError::into_inner);
        probe_pool
          .lock()
          .unwrap_or_else(PoisonError::into_inner)
          .push(entry, &mut *rec);
        rec.record_probe_ok(replica.index as u32, probe_result.rtt_us);
      },
      Err(err) => {
        if let ProbeError::Http(e) = err
          && e.is_timeout()
        {
          recorder
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record_probe_timeout(replica.index as u32);
        } else {
          recorder
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record_probe_failed(replica.index as u32);
        }
      },
    }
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
