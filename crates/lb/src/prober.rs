#![allow(dead_code)]

use crate::metrics::{LbStats, PendingMetricsHandle};
use crate::probe_pool::{ProbeEntry, ProbePool};
use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyLbConfig, EnvoyLoadBalancer};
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
    .timeout(Duration::from_millis(100))
    .build()
    .unwrap()
});

/// Keeps track of the per-thread state for the prober
pub struct ProberState {
  probe_rate_remainder: f64,
}

/// Shared resources passed to `send_probes`. All fields are `Arc`-wrapped and
/// cheap to clone across the thread boundary.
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
}

/// What `send_probe` produces on success: the decoded payload from the
/// responder, plus the round-trip time the prober actually observed (used as
/// the `probe_latency_us` histogram value).
struct ProbeOutcome {
  result: ProbeResult,
  rtt_us: u64,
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

  // Count probes actually dispatched (post-filter), not the raw probe_amount —
  // address lookup may have dropped entries.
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
  // Carry `Replica` alongside the result so failures can be attributed to the
  // backend whose probe failed (the reqwest::Error itself does not carry the
  // address reliably across redirects/timeouts).
  let mut probes = JoinSet::<(Replica, Result<ProbeOutcome, reqwest::Error>)>::new();

  for replica in replicas {
    probes.spawn(async move {
      let result = send_probe(&replica).await;
      (replica, result)
    });
  }

  while let Some(join_result) = probes.join_next().await {
    let (replica, probe_outcome) = match join_result {
      Ok(v) => v,
      Err(_) => continue, // task panic — extremely rare; nothing to attribute
    };

    match probe_outcome {
      Ok(outcome) => {
        let entry = ProbeEntry::new(
          outcome.result.replica.index as u32,
          outcome.result.rif as u32,
          Duration::from_micros(outcome.result.latency_us as u64),
          Instant::now(),
        );

        let evicted = match probe_pool.lock() {
          Ok(mut pool) => pool.push(entry),
          Err(_) => false,
        };

        if let Ok(mut p) = pending.lock() {
          *p.probes_ok.entry(replica.address.clone()).or_insert(0) += 1;
          p.probe_latency_us.push(outcome.rtt_us);
          if evicted {
            p.evict_oldest_from_push += 1;
          }
        }
      },
      Err(e) if e.is_timeout() => {
        if let Ok(mut p) = pending.lock() {
          p.probes_timeout += 1;
          *p.probes_failed.entry(replica.address.clone()).or_insert(0) += 1;
        }
      },
      Err(_) => {
        if let Ok(mut p) = pending.lock() {
          *p.probes_failed.entry(replica.address.clone()).or_insert(0) += 1;
        }
      },
    }
  }
}

async fn send_probe(replica: &Replica) -> Result<ProbeOutcome, reqwest::Error> {
  let url = format!("http://{}/probe", replica.address);
  let t0 = Instant::now();
  let response = HTTP_CLIENT.get(&url).send().await?.error_for_status()?;
  let rtt_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;

  let payload: ProbePayload = response.json().await?;

  Ok(ProbeOutcome {
    result: ProbeResult {
      rif: payload.rif as usize,
      latency_us: payload.latency_us as f64,
      replica: replica.clone(),
    },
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
