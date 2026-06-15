use crate::probe_pool::{ProbeEntry, ProbePool};
use crate::rif_distribution::RifDistribution;
use bytes::Bytes;
use envoy_proxy_dynamic_modules_rust_sdk::EnvoyLoadBalancer;
use h2::RecvStream;
use h2::client::SendRequest;
use http::{HeaderMap, Method, Request, StatusCode};
use parking_lot::Mutex;
use prequal_common::{ProbePayload, parse_load_header};
use rand::rngs::ThreadRng;
use rand::seq::index::sample;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::task::JoinSet;
use tokio::time::timeout;

static PROBER_RUNTIME: LazyLock<Option<Runtime>> = LazyLock::new(|| {
  tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .enable_all()
    .build()
    .ok()
});

pub(crate) fn runtime_available() -> bool {
  PROBER_RUNTIME.is_some()
}

const PROBE_TIMEOUT: Duration = Duration::from_millis(200);
const CONNECT_TIMEOUT: Duration = Duration::from_millis(50);

/// One h2 `SendRequest` per backend; cloned per probe, evicted on connection death.
static CONN_POOL: LazyLock<Mutex<HashMap<String, SendRequest<Bytes>>>> =
  LazyLock::new(|| Mutex::new(HashMap::new()));

/// Builds a gRPC-framed `HealthCheckRequest { service }` without a proto library.
///
/// gRPC frame: 1-byte compression flag + 4-byte big-endian length + protobuf body.
/// Body: tag 0x0A (field 1, wire type 2) + LEB128 varint(`service` length) + bytes,
/// so any cluster-name length works. Built in one allocation; the gRPC length is
/// backfilled once the body size is known.
fn build_health_check_frame(service: &str) -> Vec<u8> {
  let svc = service.as_bytes();

  // 1 flag + 4 length + 1 tag + ≤5 varint bytes + body, so any name fits one alloc.
  let mut frame = Vec::with_capacity(11 + svc.len());
  frame.extend_from_slice(&[0x00, 0, 0, 0, 0, 0x0A]); // flag, length placeholder, tag

  // LEB128 varint: 7 bits per byte, LSB first, high bit (0x80) means "more follow".
  let mut len = svc.len() as u64;
  loop {
    let byte = (len & 0x7f) as u8;
    len >>= 7;
    frame.push(if len == 0 { byte } else { byte | 0x80 });
    if len == 0 {
      break;
    }
  }

  frame.extend_from_slice(svc);
  let body_len = (frame.len() - 5) as u32;
  frame[1 .. 5].copy_from_slice(&body_len.to_be_bytes());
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

/// Why (failure categories) a probe produced no usable sample.
/// TODO: can expose as Envoy stats.
/// Caller currently drops all errors, hence `#[allow(dead_code)]`.
#[allow(dead_code)]
#[derive(Debug)]
enum ProbeError {
  Transport,   // Connect, handshake, timeout, or a non-200 HTTP status.
  MissingLoad, // HTTP 200 but no `load` key in either headers or trailers.
  BadLoad,     // `load` was present but not valid UTF-8 or not `q=<u32>,l=<u32>`.
}

impl From<h2::Error> for ProbeError {
  fn from(_: h2::Error) -> Self {
    ProbeError::Transport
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
) {
  let Some(runtime) = PROBER_RUNTIME.as_ref() else {
    return; // No runtime: probing disabled, selection degrades to random.
  };
  let handle = runtime.handle();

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

  // Carried in the HealthCheckRequest.service field.
  let cluster_name = envoy_lb.get_cluster_name();

  handle.spawn(async move {
    send_probes_and_update_pool(cluster_name, replica_ips, probe_pool, rif_distribution).await;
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
  cluster_name: String,
  replicas: Vec<Replica>,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
) -> () {
  let mut probes = JoinSet::<Result<ProbeResult, ProbeError>>::new();

  let service: Arc<str> = Arc::from(cluster_name);
  let body: Bytes = build_health_check_frame(&service).into();

  for replica in replicas {
    let service = Arc::clone(&service);
    let body = body.clone();
    probes.spawn(async move { send_probe(&replica, &service, body).await });
  }

  // At most one entry per spawned probe; size up front to skip the regrowth churn.
  let mut entries_to_add = Vec::with_capacity(probes.len());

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

  if entries_to_add.is_empty() {
    return;
  }

  // Each lock is taken once per batch; the explicit scopes drop the distribution
  // guard before the pool guard is taken, so the two sinks never block together.
  {
    let mut distribution = rif_distribution.lock();
    for entry in &entries_to_add {
      distribution.push(entry.rif);
    }
  }
  {
    let mut pool = probe_pool.lock();
    for entry in entries_to_add {
      pool.push(entry);
    }
  }
}

/// Sends one probe to `replica`, bounded by [`PROBE_TIMEOUT`]. Returns an error on
/// any transport failure, non-200 status, or missing/malformed load.
async fn send_probe(
  replica: &Replica,
  service: &str,
  body: Bytes,
) -> Result<ProbeResult, ProbeError> {
  let result = timeout(PROBE_TIMEOUT, probe_once(&replica.address, service, body))
    .await
    .unwrap_or(Err(ProbeError::Transport)); // timeout maps to Transport

  match result {
    Ok(payload) => Ok(ProbeResult {
      rif: payload.rif as usize,
      latency_us: payload.latency_us,
      replica: replica.clone(),
    }),
    // A transport failure (timeout included) may mean the pooled connection is
    // dead or hung; evict so the next probe redials, at worst costing one
    // redial. MissingLoad/BadLoad are application-level — the connection is
    // fine, keep it.
    Err(ProbeError::Transport) => {
      evict_connection(&replica.address);
      Err(ProbeError::Transport)
    },
    Err(error) => Err(error),
  }
}

/// Issues one gRPC `Health/Check` request and extracts the `load` metadata.
///
/// Per the probe contract, the load string (`q=<rif>,l=<latency_us>`) may arrive
/// in the response headers **or** in the gRPC trailers; headers win. The body is
/// always drained inline — it is a single tiny frame sent back-to-back with the
/// headers, and draining it gives the server a clean end-of-stream instead of a
/// RST_STREAM cancellation.
async fn probe_once(address: &str, service: &str, body: Bytes) -> Result<ProbePayload, ProbeError> {
  let mut sender = ready_sender(address).await?;
  let request = build_probe_request(address, service)?;

  // Send headers (no end-of-stream), then the single body frame with end-of-stream.
  let (response, mut body_tx) = sender.send_request(request, false)?;
  body_tx.send_data(body, true)?;

  let response = response.await?;
  if response.status() != StatusCode::OK {
    return Err(ProbeError::Transport);
  }

  let header_payload = load_from(response.headers())?;
  let trailers = drain_body(response.into_body()).await?;

  // Initial headers win; fall back to the trailers.
  if let Some(payload) = header_payload {
    return Ok(payload);
  }
  match trailers {
    Some(trailers) => load_from(&trailers)?.ok_or(ProbeError::MissingLoad),
    None => Err(ProbeError::MissingLoad),
  }
}

/// Drains the response body (releasing flow-control capacity) and returns the
/// trailers, if any. The body itself is ignored per the probe contract.
async fn drain_body(mut body: RecvStream) -> Result<Option<HeaderMap>, h2::Error> {
  while let Some(chunk) = body.data().await {
    let chunk = chunk?;
    let _ = body.flow_control().release_capacity(chunk.len());
  }
  body.trailers().await
}

/// Reads the `load` metadata out of a header or trailer map.
///
/// - `Ok(Some(..))`: a parsed sample.
/// - `Ok(None)`: no `load` key here.
/// - `Err(BadLoad)`: `load` key was present but malformed.
fn load_from(headers: &HeaderMap) -> Result<Option<ProbePayload>, ProbeError> {
  let Some(value) = headers.get("load") else {
    return Ok(None);
  };
  let s = value.to_str().map_err(|_| ProbeError::BadLoad)?;
  Ok(Some(parse_load_header(s).ok_or(ProbeError::BadLoad)?))
}

/// Returns a ready-to-send HTTP/2 handle for `address`, reusing a pooled
/// connection when one is alive and dialing a fresh h2c connection otherwise.
async fn ready_sender(address: &str) -> Result<SendRequest<Bytes>, ProbeError> {
  if let Some(sender) = get_pooled_sender(address).await {
    return Ok(sender);
  }
  get_dial_sender(address).await
}

/// Fast path: returns the pooled sender for `address` if it is still alive.
/// A dead connection is evicted so the caller's dial replaces it.
async fn get_pooled_sender(address: &str) -> Option<SendRequest<Bytes>> {
  let sender = CONN_POOL.lock().get(address).cloned()?;
  match sender.ready().await {
    Ok(ready) => Some(ready),
    Err(_) => {
      evict_connection(address);
      None
    },
  }
}

/// Slow path: opens a new HTTP/2 connection (!!! prior knowledge / h2c, no TLS !!!),
/// caches it in [`CONN_POOL`], and returns it readied.
async fn get_dial_sender(address: &str) -> Result<SendRequest<Bytes>, ProbeError> {
  let tcp = timeout(CONNECT_TIMEOUT, TcpStream::connect(address))
    .await
    .map_err(|_| ProbeError::Transport)? // connect timed out
    .map_err(|_| ProbeError::Transport)?; // connect failed
  let _ = tcp.set_nodelay(true);

  let (sender, connection) = h2::client::handshake(tcp).await?;
  // The connection future must be driven for streams to make progress.
  tokio::spawn(async move {
    let _ = connection.await;
  });

  // Cache a clone for the next probe to this host, then ready ours to send.
  CONN_POOL.lock().insert(address.to_string(), sender.clone());
  Ok(sender.ready().await?)
}

/// Drops the pooled connection for `address`, forcing the next probe to redial.
///
/// Called both on transport failure and when a host leaves the cluster, so a
/// departed backend's idle (possibly half-open, never-dying) connection cannot
/// linger in the pool forever.
pub(crate) fn evict_connection(address: &str) {
  CONN_POOL.lock().remove(address);
}

/// Builds the gRPC `Health/Check` request headers for one probe.
fn build_probe_request(address: &str, service: &str) -> Result<Request<()>, ProbeError> {
  static TIMEOUT_HDR: LazyLock<String> =
    LazyLock::new(|| format!("{}m", PROBE_TIMEOUT.as_millis()));

  Request::builder()
    .method(Method::POST)
    .uri(format!("http://{address}/grpc.health.v1.Health/Check"))
    .header("content-type", "application/grpc")
    .header("user-agent", "Envoy/HC")
    .header("x-rpc-caller", "prequal-prober")
    .header("x-rpc-encoding", "proto")
    .header("x-rpc-service", service)
    .header("grpc-timeout", TIMEOUT_HDR.as_str())
    .header("te", "trailers")
    .body(())
    .map_err(|_| ProbeError::Transport)
}

#[cfg(test)]
mod tests {
  use super::*;
  use h2::server;
  use http::{HeaderValue, Response};
  use std::collections::HashSet;
  use tokio::net::TcpListener;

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

  /// Multi-thread runtime for the async probe tests (the probe path spawns the
  /// h2 connection driver, so a single-threaded runtime is not enough).
  fn test_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
      .worker_threads(2)
      .enable_all()
      .build()
      .unwrap()
  }

  /// Spawns a one-shot h2c server answering a single `Health/Check`, returning its
  /// `host:port`. Mirrors the responder: a canonical SERVING data frame plus a
  /// `grpc-status: 0` trailer are always sent; `load` is placed in the initial
  /// headers and/or trailers per the arguments.
  async fn spawn_probe_server(
    header_load: Option<&'static str>,
    trailer_load: Option<&'static str>,
  ) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
      let (tcp, _) = listener.accept().await.unwrap();
      let mut conn = server::handshake(tcp).await.unwrap();
      // Driving `accept()` also drives connection I/O (flushing our writes).
      while let Some(accepted) = conn.accept().await {
        let Ok((_req, mut respond)) = accepted else {
          break;
        };

        let mut builder = Response::builder()
          .status(200)
          .header("content-type", "application/grpc");
        if let Some(load) = header_load {
          builder = builder.header("load", load);
        }
        let response = builder.body(()).unwrap();

        // Errors are ignored: the prober's background drain is bounded by a
        // timeout, so a slow test scheduler can still surface a reset here.
        if let Ok(mut stream) = respond.send_response(response, false) {
          let _ = stream.send_data(Bytes::from_static(&GRPC_SERVING_FRAME_TEST), false);
          let mut trailers = HeaderMap::new();
          trailers.insert("grpc-status", HeaderValue::from_static("0"));
          if let Some(load) = trailer_load {
            trailers.insert("load", HeaderValue::from_str(load).unwrap());
          }
          let _ = stream.send_trailers(trailers);
        }
      }
    });
    addr
  }

  /// `HealthCheckResponse { status: SERVING }`, same bytes the responder sends.
  const GRPC_SERVING_FRAME_TEST: [u8; 7] = [0x00, 0x00, 0x00, 0x00, 0x02, 0x08, 0x01];

  /// Probes a one-shot server that serves `load` in the initial headers and/or
  /// trailers per the arguments.
  fn run_probe(
    header_load: Option<&'static str>,
    trailer_load: Option<&'static str>,
  ) -> Result<ProbePayload, ProbeError> {
    test_rt().block_on(async {
      let addr = spawn_probe_server(header_load, trailer_load).await;
      let body: Bytes = build_health_check_frame("test-cluster").into();
      probe_once(&addr, "test-cluster", body).await
    })
  }

  #[test]
  fn probe_reads_load_from_trailers() {
    let payload = run_probe(None, Some("q=3,l=1500")).expect("probe should succeed");
    assert_eq!(
      payload,
      ProbePayload {
        rif: 3,
        latency_us: 1500
      }
    );
  }

  #[test]
  fn probe_initial_headers_win_over_trailers() {
    // `load` is present in both places; the initial headers must win.
    let payload = run_probe(Some("q=5,l=900"), Some("q=99,l=99")).expect("probe should succeed");
    assert_eq!(
      payload,
      ProbePayload {
        rif: 5,
        latency_us: 900
      }
    );
  }

  #[test]
  fn probe_missing_load_anywhere_errors() {
    assert!(matches!(
      run_probe(None, None),
      Err(ProbeError::MissingLoad)
    ));
  }

  #[test]
  fn probe_reads_load_from_initial_headers_only() {
    let payload = run_probe(Some("q=8,l=80"), None).expect("probe should succeed");
    assert_eq!(
      payload,
      ProbePayload {
        rif: 8,
        latency_us: 80
      }
    );
  }

  #[test]
  fn probe_malformed_load_is_bad_load() {
    // Malformed load in the initial headers is terminal; the valid trailer
    // value must not rescue the probe.
    let result = run_probe(Some("q=abc,l=5"), Some("q=1,l=2"));
    assert!(matches!(result, Err(ProbeError::BadLoad)));
  }

  /// Asserts the request the prober puts on the wire matches the agreed
  /// contract: gRPC `Health/Check` POST with the rpc metadata headers and a
  /// single length-prefixed `HealthCheckRequest { service }` frame.
  #[test]
  fn probe_request_matches_grpc_health_contract() {
    test_rt().block_on(async {
      let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
      let addr = listener.local_addr().unwrap().to_string();
      let (tx, rx) = tokio::sync::oneshot::channel();

      tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut conn = server::handshake(tcp).await.unwrap();
        let mut tx = Some(tx);
        while let Some(accepted) = conn.accept().await {
          let Ok((request, mut respond)) = accepted else {
            break;
          };
          let (parts, mut body) = request.into_parts();
          let mut bytes = Vec::new();
          while let Some(chunk) = body.data().await {
            let chunk = chunk.unwrap();
            let _ = body.flow_control().release_capacity(chunk.len());
            bytes.extend_from_slice(&chunk);
          }
          if let Some(tx) = tx.take() {
            let _ = tx.send((parts, bytes));
          }

          let response = Response::builder()
            .status(200)
            .header("content-type", "application/grpc")
            .header("load", "q=1,l=2")
            .body(())
            .unwrap();
          let _ = respond.send_response(response, true);
        }
      });

      let body: Bytes = build_health_check_frame("test-cluster").into();
      probe_once(&addr, "test-cluster", body.clone())
        .await
        .expect("probe should succeed");

      let (parts, request_body) = rx.await.expect("server should capture the request");
      assert_eq!(parts.method, Method::POST);
      assert_eq!(parts.uri.path(), "/grpc.health.v1.Health/Check");
      assert_eq!(parts.uri.authority().unwrap().as_str(), addr);
      for (name, value) in [
        ("content-type", "application/grpc"),
        ("user-agent", "Envoy/HC"),
        ("x-rpc-caller", "prequal-prober"),
        ("x-rpc-encoding", "proto"),
        ("x-rpc-service", "test-cluster"),
        ("grpc-timeout", "200m"),
      ] {
        assert_eq!(
          parts.headers.get(name).map(|v| v.to_str().unwrap()),
          Some(value),
          "header {name}"
        );
      }
      assert_eq!(request_body, body, "gRPC frame bytes");
    });
  }

  #[test]
  fn health_check_frame_layout() {
    // Long name forces a multi-byte varint length (200 > 127).
    let service = "c".repeat(200);
    let frame = build_health_check_frame(&service);

    assert_eq!(frame[0], 0x00, "compression flag");
    let len = u32::from_be_bytes(frame[1 .. 5].try_into().unwrap()) as usize;
    assert_eq!(len, frame.len() - 5, "frame length prefix");

    let proto = &frame[5 ..];
    assert_eq!(proto[0], 0x0A, "field 1, length-delimited");
    // varint(200) = 0xC8 0x01
    assert_eq!(&proto[1 .. 3], &[0xC8, 0x01]);
    assert_eq!(&proto[3 ..], service.as_bytes());
  }
}
