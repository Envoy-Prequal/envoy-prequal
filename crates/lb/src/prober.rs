use crate::probe_pool::{ProbeEntry, ProbePool};
use bytes::Bytes;
use envoy_proxy_dynamic_modules_rust_sdk::EnvoyLoadBalancer;
use prequal_common::parse_load_header;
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
    .http2_prior_knowledge()
    .connect_timeout(Duration::from_millis(50))
    .timeout(Duration::from_millis(300))
    .build()
    .unwrap()
});

/// Service name used in the `HealthCheckRequest` body. The responder routes on
/// `:path` alone and ignores this field, but it keeps the proto well-formed.
const PROBE_SERVICE: &str = "backend";

/// Pre-built gRPC request body for `grpc.health.v1.Health/Check`.
///
/// Built once at first use; every probe clones the `Bytes` handle (zero-copy).
static HEALTH_CHECK_REQUEST: LazyLock<Bytes> =
  LazyLock::new(|| build_health_check_frame(PROBE_SERVICE).into());

/// Hand-encodes a gRPC request body without a proto library.
///
/// Produces two nested layers:
///
/// **Inner — protobuf `HealthCheckRequest { service = "<service>" }`:**
/// ```text
/// 0x0A        field 1 (service), wire type 2 (length-delimited)
/// <len>       single-byte varint string length  [see assert below]
/// <service>   UTF-8 bytes
/// ```
///
/// **Outer — gRPC length-prefix frame:**
/// ```text
/// 0x00        compression flag (not compressed)
/// [u32 BE]    4-byte big-endian byte length of the protobuf above
/// <protobuf>  payload
/// ```
///
/// The single-byte varint shortcut is only valid for `service.len() < 128`;
/// the `debug_assert` enforces this for all realistic cluster names.
fn build_health_check_frame(service: &str) -> Vec<u8> {
  let svc = service.as_bytes();
  debug_assert!(
    svc.len() < 128,
    "service name must fit a single varint byte"
  );

  // Protobuf: field tag + 1-byte length varint + string bytes
  let mut proto = Vec::with_capacity(2 + svc.len());
  proto.push(0x0A);            // field 1, wire type 2 (length-delimited)
  proto.push(svc.len() as u8); // varint length of the service string
  proto.extend_from_slice(svc);

  // gRPC frame: compression flag + 4-byte big-endian length + protobuf
  let mut frame = Vec::with_capacity(5 + proto.len());
  frame.push(0x00);            // compression flag = uncompressed
  frame.extend_from_slice(&(proto.len() as u32).to_be_bytes());
  frame.extend_from_slice(&proto);
  frame
}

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

#[derive(Debug)]
enum ProbeError {
  Transport(reqwest::Error),
  MissingLoad,
  BadLoad,
}

impl From<reqwest::Error> for ProbeError {
  fn from(e: reqwest::Error) -> Self {
    ProbeError::Transport(e)
  }
}

/// Uses a separate thread to send probes to replicas
pub fn send_probes(
  envoy_lb: &dyn EnvoyLoadBalancer,
  prober_state: &mut ProberState,
  probe_rate: f64,
  healthy_host_count: usize,
  probe_pool: Arc<Mutex<ProbePool>>,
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

  handle.spawn(async move {
    send_probes_and_update_pool(replica_ips, probe_pool).await;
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
) -> () {
  let mut probes = JoinSet::<Result<ProbeResult, ProbeError>>::new();

  for replica in replicas {
    probes.spawn(async move { send_probe(&replica).await });
  }

  let mut entries_to_add = Vec::new();

  while let Some(result) = probes.join_next().await {
    if let Ok(Ok(probe_result)) = result {
      let entry = ProbeEntry::new(
        probe_result.replica.index as u32,
        probe_result.rif as u32,
        probe_result.latency_us,
        Instant::now(),
      );
      entries_to_add.push(entry);
    }
  }

  if !entries_to_add.is_empty() {
    let Ok(mut pool) = probe_pool.lock() else {
      return;
    };
    for entry in entries_to_add {
      pool.push(entry);
    }
  }
}

/// Sends one gRPC Health/Check probe, reads header: `q=<rif>,l=<latency_us>`.
/// Returns `None` on any transport error, non-2xx status, or missing/malformed load.
async fn send_probe(replica: &Replica) -> Result<ProbeResult, ProbeError> {
  // TODO: Add observability on failures (e.g. Envoy stats for probes sent/failed/parse errors)
  let url = format!("http://{}/grpc.health.v1.Health/Check", replica.address);
  let response = HTTP_CLIENT
    .post(&url)
    .header("content-type", "application/grpc")
    .header("x-rpc-caller", "prequal-prober")
    .header("x-rpc-encoding", "proto")
    .header("x-rpc-service", PROBE_SERVICE)
    .header("grpc-timeout", "200m")
    .header("te", "trailers")
    .body(HEALTH_CHECK_REQUEST.clone())
    .send()
    .await?
    .error_for_status()?;

  let load = response
    .headers()
    .get("load")
    .ok_or(ProbeError::MissingLoad)?
    .to_str()
    .map_err(|_| ProbeError::BadLoad)?;
  let payload = parse_load_header(load).ok_or(ProbeError::BadLoad)?;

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
