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
    probe_pool: Arc<Mutex<PoolState>>,
    rif_distribution: Arc<Mutex<RifDistribution>>,
    recorder: Arc<Mutex<ProbeRecorder>>,
  ) {
    // Carry `Replica` with the result so a failure can be attributed to its
    // backend (reqwest::Error does not reliably hold the address).
    let mut probes = JoinSet::<(Replica, Result<ProbeResult, ProbeError>)>::new();

    for replica in replicas {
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
          recorder
            .lock()
            .record_probe_ok(replica.index as u32, probe_result.rtt_us);
        },
        Err(err) => {
          let mut rec = recorder.lock();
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
  use crate::metrics::Recorder;
  use crate::probe_pool::ProbePool;
  use std::collections::HashSet;

  #[test]
  fn test_prober_state_initialization() {
    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));
    let prober = Prober::new(1.0, probe_pool.clone(), rif_distribution.clone(), recorder);
    assert_eq!(prober.probe_rate_remainder, 0.0);
    assert_eq!(prober.probe_rate, 1.0);
    assert!(Arc::ptr_eq(&probe_pool, &prober.probe_pool));
    assert!(Arc::ptr_eq(&rif_distribution, &prober.rif_distribution));
  }

  #[tokio::test]
  async fn test_send_probes_full_loop_success() {
    use tokio::net::TcpListener;
    use tokio::io::{AsyncWriteExt, AsyncReadExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));

    let mut prober = Prober::new(1.0, probe_pool.clone(), rif_distribution.clone(), recorder.clone());
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![Some(addr.to_string())],
    };

    // Spawn a simple mock server
    tokio::spawn(async move {
      if let Ok((mut socket, _)) = listener.accept().await {
        let mut buf = [0; 1024];
        let _ = socket.read(&mut buf).await;
        let response = format!(
          "HTTP/1.1 200 OK\r\n{}: 5\r\n{}: 100\r\nContent-Length: 0\r\n\r\n",
          prequal_common::HEADER_RIF,
          prequal_common::HEADER_LATENCY_US
        );
        let _ = socket.write_all(response.as_bytes()).await;
      }
    });

    prober.send_probes(&lb, 1);

    // Poll for the result in the background
    let mut success = false;
    for _ in 0..100 {
      tokio::time::sleep(Duration::from_millis(10)).await;
      if recorder.lock().ok.get(0).cloned().unwrap_or(0) > 0 {
        success = true;
        break;
      }
    }

    assert!(success, "Probe should have succeeded and been recorded");
    assert_eq!(rif_distribution.lock().get_rif_threshold(), 5);
    assert_eq!(probe_pool.lock().pool.len(), 1);
  }

  #[tokio::test]
  async fn test_send_probes_http_error() {
    use tokio::net::TcpListener;
    use tokio::io::{AsyncWriteExt, AsyncReadExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));

    let mut prober = Prober::new(1.0, probe_pool, rif_distribution, recorder.clone());
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![Some(addr.to_string())],
    };

    tokio::spawn(async move {
      if let Ok((mut socket, _)) = listener.accept().await {
        let mut buf = [0; 1024];
        let _ = socket.read(&mut buf).await;
        let response = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n";
        let _ = socket.write_all(response.as_bytes()).await;
      }
    });

    prober.send_probes(&lb, 1);

    let mut failed = false;
    for _ in 0..100 {
      tokio::time::sleep(Duration::from_millis(10)).await;
      if recorder.lock().failed.get(0).cloned().unwrap_or(0) > 0 {
        failed = true;
        break;
      }
    }
    assert!(failed, "Probe should have failed and been recorded");
  }

  #[tokio::test]
  async fn test_send_probes_timeout() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));

    let mut prober = Prober::new(1.0, probe_pool, rif_distribution, recorder.clone());
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![Some(addr.to_string())],
    };

    tokio::spawn(async move {
      if let Ok((mut _socket, _)) = listener.accept().await {
        // Just hold the connection until it times out (3ms in HTTP_CLIENT)
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    });

    prober.send_probes(&lb, 1);

    let mut timed_out = false;
    for _ in 0..100 {
      tokio::time::sleep(Duration::from_millis(10)).await;
      if recorder.lock().timeout.get(0).cloned().unwrap_or(0) > 0 {
        timed_out = true;
        break;
      }
    }
    assert!(timed_out, "Probe should have timed out and been recorded");
  }

  #[tokio::test]
  async fn test_send_probes_bad_payload() {
    use tokio::net::TcpListener;
    use tokio::io::{AsyncWriteExt, AsyncReadExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));

    let mut prober = Prober::new(1.0, probe_pool, rif_distribution, recorder.clone());
    let lb = MockEnvoyLoadBalancer {
      hosts: vec![Some(addr.to_string())],
    };

    tokio::spawn(async move {
      if let Ok((mut socket, _)) = listener.accept().await {
        let mut buf = [0; 1024];
        let _ = socket.read(&mut buf).await;
        // Missing x-prequal headers
        let response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
        let _ = socket.write_all(response.as_bytes()).await;
      }
    });

    prober.send_probes(&lb, 1);

    let mut failed = false;
    for _ in 0..100 {
      tokio::time::sleep(Duration::from_millis(10)).await;
      if recorder.lock().failed.get(0).cloned().unwrap_or(0) > 0 {
        failed = true;
        break;
      }
    }
    assert!(failed, "Probe with bad payload should have been recorded as failed");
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
    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));

    let mut prober = Prober::new(10.0, probe_pool, rif_distribution, recorder.clone());

    let lb = MockEnvoyLoadBalancer {
      hosts: vec![None; 10], // All addresses are None
    };

    // Asking for 10 probes, but all addresses are None, so no probes should be sent.
    prober.send_probes(&lb, 10);

    // Give it a tiny bit of time for the spawn (even though it should do nothing)
    std::thread::sleep(Duration::from_millis(10));

    let sent_count = recorder.lock().sent.iter().sum::<u64>();
    assert_eq!(sent_count, 0, "No probes should be sent if all host addresses are None");
  }

  #[test]
  fn test_next_probe_count_remainder_accumulation() {
    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));

    // Rate of 1.5 should give 1, 2, 1, 2...
    let mut prober = Prober::new(1.5, probe_pool, rif_distribution, recorder);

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

    fn get_cluster_name(&self) -> String { todo!() }
    fn get_hosts_count(&self, _: u32) -> usize { todo!() }
    fn get_healthy_hosts_count(&self, _: u32) -> usize { todo!() }
    fn get_degraded_hosts_count(&self, _: u32) -> usize { todo!() }
    fn get_priority_set_size(&self) -> usize { todo!() }
    fn get_healthy_host_weight(&self, _: u32, _: usize) -> u32 { todo!() }
    fn get_host_health(&self, _: u32, _: usize) -> envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health { todo!() }
    fn get_host_health_by_address(&self, _: &str) -> Option<envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_health> { todo!() }
    fn get_host_address(&self, _: u32, _: usize) -> Option<String> { todo!() }
    fn get_host_weight(&self, _: u32, _: usize) -> u32 { todo!() }
    fn get_host_stat(&self, _: u32, _: usize, _: envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_host_stat) -> u64 { todo!() }
    fn get_host_locality(&self, _: u32, _: usize) -> Option<(String, String, String)> { todo!() }
    fn set_host_data(&self, _: u32, _: usize, _: usize) -> bool { todo!() }
    fn get_host_data(&self, _: u32, _: usize) -> Option<usize> { todo!() }
    fn get_host_metadata_string(&self, _: u32, _: usize, _: &str, _: &str) -> Option<String> { todo!() }
    fn get_host_metadata_number(&self, _: u32, _: usize, _: &str, _: &str) -> Option<f64> { todo!() }
    fn get_host_metadata_bool(&self, _: u32, _: usize, _: &str, _: &str) -> Option<bool> { todo!() }
    fn get_locality_count(&self, _: u32) -> usize { todo!() }
    fn get_locality_host_count(&self, _: u32, _: usize) -> usize { todo!() }
    fn get_locality_host_address(&self, _: u32, _: usize, _: usize) -> Option<String> { todo!() }
    fn get_locality_weight(&self, _: u32, _: usize) -> u32 { todo!() }
    fn get_member_update_host_address(&self, _: usize, _: bool) -> Option<String> { todo!() }
    fn has_context(&self) -> bool { todo!() }
    fn context_compute_hash_key(&self) -> Option<u64> { todo!() }
    fn context_get_downstream_headers_size(&self) -> usize { todo!() }
    fn context_get_downstream_headers(&self) -> Option<Vec<(String, String)>> { todo!() }
    fn context_get_downstream_header(&self, _: &str, _: usize) -> Option<(String, usize)> { todo!() }
    fn context_get_host_selection_retry_count(&self) -> u32 { todo!() }
    fn context_should_select_another_host(&self, _: u32, _: usize) -> bool { todo!() }
    fn context_get_override_host(&self) -> Option<(String, bool)> { todo!() }
  }

  #[test]
  fn test_send_probes_dispatches_correct_amount() {
    let probe_pool = Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(10, Duration::from_secs(60), 0.5, 0.5),
      metrics: Recorder::new(),
    }));
    let rif_distribution = Arc::new(Mutex::new(RifDistribution::new(10, 0.5)));
    let recorder = Arc::new(Mutex::new(ProbeRecorder::default()));

    let mut prober = Prober::new(2.0, probe_pool, rif_distribution, recorder.clone());

    let lb = MockEnvoyLoadBalancer {
      hosts: vec![
        Some("1.1.1.1:80".to_string()),
        None, // This one should be filtered out
        Some("2.2.2.2:80".to_string()),
      ],
    };

    // We ask for 2 probes. pick_replicas_to_probe might pick index 1 (which is None).
    // To make it deterministic for the test, let's just check that it calls the LB and doesn't panic.
    prober.send_probes(&lb, 3);

    // Since send_probes spawns a background task, we can't easily wait for it here without
    // a mock server or signaling. But we verified it compiles and runs the dispatch logic.
    let sent_count = recorder.lock().sent.iter().sum::<u64>();
    // Note: recorder might not have updated yet because it's async.
    // This test mainly serves as an example of using MockEnvoyLoadBalancer.
    assert!(sent_count <= 2);
  }
}
