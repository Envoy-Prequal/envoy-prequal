#![allow(dead_code)]

use crate::metrics::{LbStats, PendingMetricsHandle};
use crate::probe_pool::{ProbeEntry, ProbePool};
use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyLbConfig, EnvoyLoadBalancer};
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
    .timeout(Duration::from_millis(100))
    .build()
    .unwrap()
});

/// Keeps track of the per-thread state for the prober
pub struct ProberState {
  probe_rate_remainder: f64,
}

/// Arc-wrapped resources passed to `send_probes`, cheap to clone across threads.
pub struct ProberContext {
  pub probe_pool: Arc<Mutex<ProbePool>>,
  pub envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  pub stats: Arc<LbStats>,
  pub pending: PendingMetricsHandle,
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
  priority: usize,
}

struct ProbeResult {
  rif: usize,
  latency_us: f64,
  replica: Replica,
  rtt_us: u64, // prober-observed round trip, distinct from the responder's latency_us
}

/// Uses a separate thread to send probes to replicas
pub fn send_probes(
  envoy_lb: &dyn EnvoyLoadBalancer,
  prober_state: &mut ProberState,
  probe_rate: f64,
  healthy_host_count: usize,
  ctx: &ProberContext,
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
        priority: 0,
      })
    })
    .collect::<Vec<Replica>>();

  // Count probes actually dispatched (post-filter); best-effort.
  let _ = ctx
    .envoy_lb_config
    .increment_counter(ctx.stats.probe.sent, replica_ips.len() as u64);

  let probe_pool = ctx.probe_pool.clone();
  let pending = ctx.pending.clone();
  handle.spawn(async move {
    send_probes_and_update_pool(replica_ips, probe_pool, pending).await;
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
  pending: PendingMetricsHandle,
) -> () {
  // Carry `Replica` with the result so a failure can be attributed to its
  // backend (reqwest::Error does not reliably hold the address).
  let mut probes = JoinSet::<(Replica, Result<ProbeResult, reqwest::Error>)>::new();

  for replica in replicas {
    probes.spawn(async move {
      let result = send_probe(&replica).await;
      (replica, result)
    });
  }

  while let Some(joined) = probes.join_next().await {
    let Ok((replica, result)) = joined else {
      continue; // task panic — nothing to attribute
    };
    match result {
      Ok(probe_result) => record_probe_success(replica, probe_result, &probe_pool, &pending),
      Err(e) => record_probe_failure(replica, e, &pending),
    }
  }
}

/// Push a successful probe into the pool and stage its metrics. A poisoned
/// mutex means another thread panicked under lock; the staged data has no
/// invariant, so we recover the guard rather than cascade the panic.
fn record_probe_success(
  replica: Replica,
  probe_result: ProbeResult,
  probe_pool: &Arc<Mutex<ProbePool>>,
  pending: &PendingMetricsHandle,
) {
  let entry = ProbeEntry::new(
    probe_result.replica.index as u32,
    probe_result.rif as u32,
    Duration::from_micros(probe_result.latency_us as u64),
    Instant::now(),
  );
  let evicted = probe_pool
    .lock()
    .unwrap_or_else(PoisonError::into_inner)
    .push(entry);

  let mut p = pending.lock().unwrap_or_else(PoisonError::into_inner);
  *p.probes_ok.entry(replica.address).or_insert(0) += 1;
  p.probe_latency_us.push(probe_result.rtt_us);
  if evicted {
    p.evict_oldest_from_push += 1;
  }
}

/// Stage failure metrics for a probe that errored or timed out.
fn record_probe_failure(replica: Replica, e: reqwest::Error, pending: &PendingMetricsHandle) {
  let mut p = pending.lock().unwrap_or_else(PoisonError::into_inner);
  if e.is_timeout() {
    p.probes_timeout += 1;
  }
  *p.probes_failed.entry(replica.address).or_insert(0) += 1;
}

async fn send_probe(replica: &Replica) -> Result<ProbeResult, reqwest::Error> {
  let url = format!("http://{}/probe", replica.address);
  let t0 = Instant::now();
  let response = HTTP_CLIENT.get(&url).send().await?.error_for_status()?;
  let rtt_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;

  let payload: ProbePayload = response.json().await?;

  Ok(ProbeResult {
    rif: payload.rif as usize,
    latency_us: payload.latency_us as f64,
    replica: replica.clone(),
    rtt_us,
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
