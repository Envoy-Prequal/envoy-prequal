use crate::metrics::ProbeRecorder;
use crate::probe_pool::{PoolState, ProbeEntry};
use crate::rif_distribution::RifDistribution;
use envoy_proxy_dynamic_modules_rust_sdk::EnvoyLoadBalancer;
use parking_lot::Mutex;
use prequal_common::ProbePayload;
use rand::rngs::ThreadRng;
use rand::seq::index::sample;
use reqwest::Client;
use std::sync::{Arc, LazyLock};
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
  probe_rate: f64,
  probe_rate_remainder: f64,
  probe_pool: Arc<Mutex<PoolState>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  recorder: Arc<Mutex<ProbeRecorder>>,
}

impl Prober {
  pub fn new(
    probe_rate: f64,
    probe_pool: Arc<Mutex<PoolState>>,
    rif_distribution: Arc<Mutex<RifDistribution>>,
    recorder: Arc<Mutex<ProbeRecorder>>,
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
    // RTT is only ever fed to the `probe_rtt_us` histogram; without the
    // `observability` feature it is never measured.
    #[cfg(feature = "observability")]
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
    #[cfg(feature = "observability")]
    let rtt_us = t1.duration_since(t0).as_micros() as u64;
    Ok(ProbeResult {
      rif: payload.rif as usize,
      latency_us: payload.latency_us,
      #[cfg(feature = "observability")]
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

  // Without the `observability` feature the `recorder` is a no-op ZST that is
  // never read, and the `Err` arm's `err` is only inspected to classify the
  // failure metric — both become unused once metric recording compiles out.
  #[cfg_attr(not(feature = "observability"), allow(unused_variables))]
  async fn send_probes_and_update_pool(
    replicas: Vec<Replica>,
    probe_pool: Arc<Mutex<PoolState>>,
    rif_distribution: Arc<Mutex<RifDistribution>>,
    recorder: Arc<Mutex<ProbeRecorder>>,
  ) {
    // Carry `Replica` with the result so a failure can be attributed to its
    // backend (reqwest::Error does not reliably hold the address).
    let mut probes = JoinSet::<(Replica, Result<ProbeResult, ProbeError>)>::new();

    for replica in replicas {
      #[cfg(feature = "observability")]
      recorder.lock().record_probe_sent(replica.index as u32);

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

          rif_distribution.lock().push(probe_result.rif as u32);

          {
            let mut pool = probe_pool.lock();
            let st = &mut *pool;
            st.pool.push(entry, &mut st.metrics);
          }
          #[cfg(feature = "observability")]
          recorder
            .lock()
            .record_probe_ok(replica.index as u32, probe_result.rtt_us);
        },
        Err(err) => {
          #[cfg(feature = "observability")]
          {
            let mut rec = recorder.lock();
            if let ProbeError::Http(e) = err
              && e.is_timeout()
            {
              rec.record_probe_timeout(replica.index as u32);
            } else {
              rec.record_probe_failed(replica.index as u32);
            }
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
  #[cfg(feature = "observability")]
  rtt_us: u64,
  arrived_at: Instant,
}

// The error payload is only inspected to split failures into timeout vs error
// metrics, which compile out without the `observability` feature.
#[cfg_attr(not(feature = "observability"), allow(dead_code))]
enum ProbeError {
  Http(reqwest::Error),
  BadPayload,
}

impl From<reqwest::Error> for ProbeError {
  fn from(e: reqwest::Error) -> Self {
    ProbeError::Http(e)
  }
}

#[cfg(all(test, feature = "observability"))]
mod tests {
  use super::*;
  use crate::metrics::Recorder;
  use crate::probe_pool::ProbePool;
  use std::collections::HashSet;

  type TestDeps = (
    Arc<Mutex<PoolState>>,
    Arc<Mutex<RifDistribution>>,
    Arc<Mutex<ProbeRecorder>>,
  );

  type ProberSetup = (
    Prober,
    Arc<Mutex<PoolState>>,
    Arc<Mutex<RifDistribution>>,
    Arc<Mutex<ProbeRecorder>>,
  );

  // Helper to create standard test dependencies
  fn setup_prober_deps() -> TestDeps {
    (
      Arc::new(Mutex::new(PoolState {
        pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
        metrics: Recorder::new(),
      })),
      Arc::new(Mutex::new(RifDistribution::new(10, 0.5))),
      Arc::new(Mutex::new(ProbeRecorder::default())),
    )
  }

  fn setup_prober(rate: f64) -> ProberSetup {
    let (pool, rif, rec) = setup_prober_deps();
    let prober = Prober::new(rate, pool.clone(), rif.clone(), rec.clone());
    (prober, pool, rif, rec)
  }

  // Helper to poll a condition with timeout
  async fn wait_for_condition<F>(mut condition: F, timeout_iterations: usize) -> bool
  where
    F: FnMut() -> bool,
  {
    for _ in 0 .. timeout_iterations {
      if condition() {
        return true;
      }
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
  }

  /// Serves sequential keep-alive requests on a single connection, replying
  /// with `response` each time, until the peer closes. Keeping the connection
  /// open lets a warmed-up pooled connection be reused by the probe under test.
  async fn respond_with(mut socket: tokio::net::TcpStream, response: &str) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = [0; 1024];
    loop {
      match socket.read(&mut buf).await {
        Ok(0) | Err(_) => return, // peer closed or errored
        Ok(_) => {
          if socket.write_all(response.as_bytes()).await.is_err() {
            return;
          }
        },
      }
    }
  }

  /// Starts a mock server that replies with `response` to every connection,
  /// each kept alive for reuse. Keeps accepting so a test can warm the
  /// connection pool with an extra request before the one it measures.
  async fn start_mock_server(response: String) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
      while let Ok((socket, _)) = listener.accept().await {
        let response = response.clone();
        tokio::spawn(async move { respond_with(socket, &response).await });
      }
    });
    addr
  }

  /// Establishes a warm, pooled `HTTP_CLIENT` connection to `addr` on
  /// `PROBER_RUNTIME` so the measured probe never pays cold-start cost. Probes
  /// run on `PROBER_RUNTIME` and reqwest connections are bound to the runtime
  /// that created them, while the 3ms probe timeout is too tight to absorb a
  /// cold TCP handshake — which would misclassify an HTTP error as a timeout.
  /// We retry until one request lands within that budget; the resulting
  /// keep-alive connection then stays in the pool for the probe to reuse.
  async fn warm_probe_connection(addr: std::net::SocketAddr) {
    let url = format!("http://{addr}/probe");
    PROBER_RUNTIME
      .spawn(async move {
        for _ in 0 .. 200 {
          if HTTP_CLIENT.get(&url).send().await.is_ok() {
            return;
          }
          tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("failed to warm probe connection to {url}");
      })
      .await
      .unwrap();
  }

  #[test]
  fn test_prober_state_initialization() {
    let (probe_pool, rif_distribution, _recorder) = setup_prober_deps();
    let prober = Prober::new(
      1.0,
      probe_pool.clone(),
      rif_distribution.clone(),
      Arc::new(Mutex::new(ProbeRecorder::default())),
    );
    assert_eq!(prober.probe_rate_remainder, 0.0);
    assert_eq!(prober.probe_rate, 1.0);
    assert!(Arc::ptr_eq(&probe_pool, &prober.probe_pool));
    assert!(Arc::ptr_eq(&rif_distribution, &prober.rif_distribution));
  }

  #[tokio::test]
  async fn test_send_probes_full_loop_success() {
    let response = format!(
      "HTTP/1.1 200 OK\r\n{}: 5\r\n{}: 100\r\nContent-Length: 0\r\n\r\n",
      prequal_common::HEADER_RIF,
      prequal_common::HEADER_LATENCY_US
    );
    let addr = start_mock_server(response).await;
    let (mut prober, pool, rif, recorder) = setup_prober(1.0);

    // Warm the connection so cold-start TCP setup doesn't exhaust the 3ms probe
    // timeout and turn this success into a timeout.
    warm_probe_connection(addr).await;

    prober.send_probes(
      &MockEnvoyLoadBalancer {
        hosts: vec![Some(addr.to_string())],
      },
      1,
    );

    assert!(wait_for_condition(|| recorder.lock().ok.first().cloned().unwrap_or(0) > 0, 100).await);
    assert_eq!(rif.lock().get_rif_threshold(), 5);
    assert_eq!(pool.lock().pool.len(), 1);
  }

  #[tokio::test]
  async fn test_send_probes_http_error() {
    let response = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n".to_string();
    let addr = start_mock_server(response).await;
    let (mut prober, _, _, recorder) = setup_prober(1.0);

    // Warm the connection so the cold-start TCP handshake doesn't exhaust the
    // 3ms probe timeout, which would record this 500 as a timeout, not a failure.
    warm_probe_connection(addr).await;

    prober.send_probes(
      &MockEnvoyLoadBalancer {
        hosts: vec![Some(addr.to_string())],
      },
      1,
    );

    assert!(
      wait_for_condition(
        || recorder.lock().failed.first().cloned().unwrap_or(0) > 0,
        100
      )
      .await
    );
  }

  #[tokio::test]
  async fn test_send_probes_timeout() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
      if let Ok((_socket, _)) = listener.accept().await {
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    });

    let (mut prober, _, _, recorder) = setup_prober(1.0);
    prober.send_probes(
      &MockEnvoyLoadBalancer {
        hosts: vec![Some(addr.to_string())],
      },
      1,
    );
    assert!(
      wait_for_condition(
        || recorder.lock().timeout.first().cloned().unwrap_or(0) > 0,
        100
      )
      .await
    );
  }

  #[tokio::test]
  async fn test_send_probes_bad_payload() {
    let addr = start_mock_server("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_string()).await;
    let (mut prober, _, _, recorder) = setup_prober(1.0);

    // Warm the connection so cold-start TCP setup doesn't exhaust the 3ms probe
    // timeout and record this bad payload as a timeout instead of a failure.
    warm_probe_connection(addr).await;

    prober.send_probes(
      &MockEnvoyLoadBalancer {
        hosts: vec![Some(addr.to_string())],
      },
      1,
    );
    assert!(
      wait_for_condition(
        || recorder.lock().failed.first().cloned().unwrap_or(0) > 0,
        100
      )
      .await
    );
  }

  #[test]
  fn test_pick_replicas_to_probe_within_bounds() {
    let (healthy_count, amount) = (10, 3);
    let replicas = Prober::pick_replicas_to_probe(amount, healthy_count);

    assert_eq!(replicas.len(), amount);
    assert_eq!(
      replicas.iter().cloned().collect::<HashSet<_>>().len(),
      amount
    );
    for &idx in &replicas {
      assert!(idx < healthy_count);
    }
  }

  #[test]
  fn test_pick_replicas_to_probe_exceeds_bounds() {
    let (healthy_count, amount) = (5, 10);
    let replicas = Prober::pick_replicas_to_probe(amount, healthy_count);

    assert_eq!(replicas.len(), healthy_count);
    assert_eq!(
      replicas.iter().cloned().collect::<HashSet<_>>().len(),
      healthy_count
    );
  }

  #[test]
  fn test_pick_replicas_to_probe_zero_amount() {
    let indices = Prober::pick_replicas_to_probe(0, 10);
    assert!(indices.is_empty());
  }

  #[test]
  fn test_pick_replicas_to_probe_zero_healthy() {
    let indices = Prober::pick_replicas_to_probe(5, 0);
    assert!(indices.is_empty());
  }

  #[test]
  fn test_send_probes_skips_none_addresses() {
    let (mut prober, _, _, recorder) = setup_prober(10.0);
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![None; 10],
    };

    prober.send_probes(&lb, 10);
    std::thread::sleep(Duration::from_millis(10));

    let sent_count = recorder.lock().sent.iter().sum::<u64>();
    assert_eq!(sent_count, 0);
  }

  #[test]
  fn test_next_probe_count_remainder_accumulation() {
    let (mut prober, ..) = setup_prober(1.5);

    assert_eq!(prober.next_probe_count(), 1);
    assert_eq!(prober.probe_rate_remainder, 0.5);
    assert_eq!(prober.next_probe_count(), 2);
    assert_eq!(prober.probe_rate_remainder, 0.0);
    assert_eq!(prober.next_probe_count(), 1);
    assert_eq!(prober.probe_rate_remainder, 0.5);
    assert_eq!(prober.next_probe_count(), 2);
    assert_eq!(prober.probe_rate_remainder, 0.0);
  }

  struct MockEnvoyLoadBalancer {
    hosts: Vec<Option<String>>,
  }

  impl EnvoyLoadBalancer for MockEnvoyLoadBalancer {
    fn get_healthy_host_address(&self, _priority: u32, index: usize) -> Option<String> {
      self.hosts.get(index).cloned().flatten()
    }

    fn get_cluster_name(&self) -> String {
      "mock-cluster".to_string()
    }

    fn get_hosts_count(&self, _priority: u32) -> usize {
      self.hosts.len()
    }

    fn get_healthy_hosts_count(&self, _priority: u32) -> usize {
      self.hosts.iter().filter(|h| h.is_some()).count()
    }

    fn get_degraded_hosts_count(&self, _priority: u32) -> usize {
      0
    }

    fn get_priority_set_size(&self) -> usize {
      1
    }

    fn get_healthy_host_weight(&self, _priority: u32, _index: usize) -> u32 {
      1
    }

    fn get_host_health(
      &self,
      _priority: u32,
      _index: usize,
    ) -> envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health {
      envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health::Healthy
    }

    fn get_host_health_by_address(
      &self,
      _address: &str,
    ) -> Option<envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health>
    {
      Some(
        envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health::Healthy,
      )
    }

    fn get_host_address(&self, _priority: u32, index: usize) -> Option<String> {
      self.hosts.get(index).cloned().flatten()
    }

    fn get_host_weight(&self, _priority: u32, _index: usize) -> u32 {
      1
    }

    fn get_host_stat(
      &self,
      _priority: u32,
      _index: usize,
      _stat: envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_stat,
    ) -> u64 {
      0
    }

    fn get_host_locality(&self, _priority: u32, _index: usize) -> Option<(String, String, String)> {
      None
    }

    fn set_host_data(&self, _priority: u32, _index: usize, _data: usize) -> bool {
      true
    }

    fn get_host_data(&self, _priority: u32, _index: usize) -> Option<usize> {
      None
    }

    fn get_host_metadata_string(
      &self,
      _priority: u32,
      _index: usize,
      _key: &str,
      _sub_key: &str,
    ) -> Option<String> {
      None
    }

    fn get_host_metadata_number(
      &self,
      _priority: u32,
      _index: usize,
      _key: &str,
      _sub_key: &str,
    ) -> Option<f64> {
      None
    }

    fn get_host_metadata_bool(
      &self,
      _priority: u32,
      _index: usize,
      _key: &str,
      _sub_key: &str,
    ) -> Option<bool> {
      None
    }

    fn get_locality_count(&self, _priority: u32) -> usize {
      1
    }

    fn get_locality_host_count(&self, _priority: u32, _locality_index: usize) -> usize {
      self.hosts.len()
    }

    fn get_locality_host_address(
      &self,
      _priority: u32,
      _locality_index: usize,
      host_index: usize,
    ) -> Option<String> {
      self.hosts.get(host_index).cloned().flatten()
    }

    fn get_locality_weight(&self, _priority: u32, _locality_index: usize) -> u32 {
      1
    }

    fn get_member_update_host_address(&self, _index: usize, _is_healthy: bool) -> Option<String> {
      None
    }

    fn has_context(&self) -> bool {
      false
    }

    fn context_compute_hash_key(&self) -> Option<u64> {
      None
    }

    fn context_get_downstream_headers_size(&self) -> usize {
      0
    }

    fn context_get_downstream_headers(&self) -> Option<Vec<(String, String)>> {
      None
    }

    fn context_get_downstream_header(&self, _key: &str, _index: usize) -> Option<(String, usize)> {
      None
    }

    fn context_get_host_selection_retry_count(&self) -> u32 {
      0
    }

    fn context_should_select_another_host(&self, _priority: u32, _index: usize) -> bool {
      false
    }

    fn context_get_override_host(&self) -> Option<(String, bool)> {
      None
    }
  }

  #[test]
  fn test_send_probes_dispatches_correct_amount() {
    let (mut prober, _, _, recorder) = setup_prober(2.0);
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![
        Some("1.1.1.1:80".to_string()),
        None,
        Some("2.2.2.2:80".to_string()),
      ],
    };

    prober.send_probes(&lb, 3);
    let sent_count = recorder.lock().sent.iter().sum::<u64>();
    assert!(sent_count <= 2);
  }

  #[test]
  fn test_mock_envoy_load_balancer_coverage() {
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![
        Some("1.1.1.1:80".to_string()),
        Some("2.2.2.2:80".to_string()),
      ],
    };

    // Host/address methods
    assert_eq!(lb.get_cluster_name(), "mock-cluster");
    assert_eq!(lb.get_hosts_count(0), 2);
    assert_eq!(lb.get_healthy_hosts_count(0), 2);
    assert_eq!(lb.get_degraded_hosts_count(0), 0);
    assert_eq!(lb.get_priority_set_size(), 1);
    assert_eq!(lb.get_healthy_host_weight(0, 0), 1);
    assert_eq!(lb.get_host_address(0, 0), Some("1.1.1.1:80".to_string()));
    assert_eq!(lb.get_host_weight(0, 0), 1);

    // Health methods
    assert_eq!(
      lb.get_host_health(0, 0),
      envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health::Healthy
    );
    assert_eq!(
      lb.get_host_health_by_address("1.1.1.1:80"),
      Some(
        envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health::Healthy
      )
    );

    // Stats and data methods
    // We skip testing get_host_stat with a specific enum variant because we don't want to
    // depend on specific ABI variants in this test, and we've removed the unsafe zeroed call.
    assert_eq!(lb.get_host_locality(0, 0), None);
    assert!(lb.set_host_data(0, 0, 42));
    assert_eq!(lb.get_host_data(0, 0), None);

    // Metadata methods
    assert_eq!(lb.get_host_metadata_string(0, 0, "key", "subkey"), None);
    assert_eq!(lb.get_host_metadata_number(0, 0, "key", "subkey"), None);
    assert_eq!(lb.get_host_metadata_bool(0, 0, "key", "subkey"), None);

    // Locality methods
    assert_eq!(lb.get_locality_count(0), 1);
    assert_eq!(lb.get_locality_host_count(0, 0), 2);
    assert_eq!(
      lb.get_locality_host_address(0, 0, 0),
      Some("1.1.1.1:80".to_string())
    );
    assert_eq!(
      lb.get_locality_host_address(0, 0, 1),
      Some("2.2.2.2:80".to_string())
    );
    assert_eq!(lb.get_locality_weight(0, 0), 1);

    // Member update methods
    assert_eq!(lb.get_member_update_host_address(0, true), None);

    // Context methods
    assert!(!lb.has_context());
    assert_eq!(lb.context_compute_hash_key(), None);
    assert_eq!(lb.context_get_downstream_headers_size(), 0);
    assert_eq!(lb.context_get_downstream_headers(), None);
    assert_eq!(lb.context_get_downstream_header("key", 0), None);
    assert_eq!(lb.context_get_host_selection_retry_count(), 0);
    assert!(!lb.context_should_select_another_host(0, 0));
    assert_eq!(lb.context_get_override_host(), None);
  }

  #[test]
  fn test_mock_envoy_load_balancer_with_none_hosts() {
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![None, None, Some("1.1.1.1:80".to_string())],
    };

    // Test that healthy hosts count filters out None values
    assert_eq!(lb.get_hosts_count(0), 3);
    assert_eq!(lb.get_healthy_hosts_count(0), 1);

    // Test that None addresses are handled correctly
    assert_eq!(lb.get_healthy_host_address(0, 0), None);
    assert_eq!(lb.get_healthy_host_address(0, 1), None);
    assert_eq!(
      lb.get_healthy_host_address(0, 2),
      Some("1.1.1.1:80".to_string())
    );

    assert_eq!(lb.get_host_address(0, 0), None);
    assert_eq!(lb.get_locality_host_address(0, 0, 0), None);
    assert_eq!(
      lb.get_locality_host_address(0, 0, 2),
      Some("1.1.1.1:80".to_string())
    );
  }

  #[test]
  fn test_mock_envoy_load_balancer_empty_hosts() {
    let lb = MockEnvoyLoadBalancer { hosts: vec![] };

    assert_eq!(lb.get_hosts_count(0), 0);
    assert_eq!(lb.get_healthy_hosts_count(0), 0);
    assert_eq!(lb.get_priority_set_size(), 1);
    assert_eq!(lb.get_locality_count(0), 1);
    assert_eq!(lb.get_locality_host_count(0, 0), 0);
    assert_eq!(lb.get_healthy_host_address(0, 0), None);
  }
}
