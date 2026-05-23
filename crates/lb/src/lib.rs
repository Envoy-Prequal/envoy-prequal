// allow dead code for now because of prober state, but it's not actually fully wired up yet
#![allow(unpredictable_function_pointer_comparisons, dead_code)]

mod hcl;
mod probe_pool;
mod prober;

use crate::prober::ProberState;
use envoy_proxy_dynamic_modules_rust_sdk::*;
use rand::RngExt;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

fn program_init() -> bool {
  true
}

fn new_lb_config(
  _name: &str,
  _config: &[u8],
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
) -> Option<Box<dyn LoadBalancerConfig>> {
  // TODO: load settings from config file

  let max_size: usize = 16; // The maximum number of entries to keep in the pool
  let max_age = Duration::from_millis(100); // How long a probe is considered fresh/valid
  let b_reuse: f32 = 2.0; // The reuse budget (how many times a probe can be used before eviction)
  let r_remove: f32 = 0.5; // The per-query algorithmic eviction pressure (remove worst/oldest probes)

  Some(Box::new(PrequalLbConfig {
    envoy_lb_config,
    probe_pool: Arc::new(Mutex::new(probe_pool::ProbePool::new(
      max_size, max_age, b_reuse, r_remove,
    ))),
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      probe_pool: self.probe_pool.clone(),
      prober_state: ProberState::new(),
    })
  }
}

struct PrequalLoadBalancer {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
  prober_state: ProberState,
}

impl LoadBalancer for PrequalLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    // TODO: load probe rate from config file
    let probe_rate: f64 = 2.0; // The rate at which to send probes (probes per query)
    let q_rif: f32 = 0.6; // The RIF quantile threshold for Hot-Cold Latency

    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }

    prober::send_probes(
      envoy_lb,
      &mut self.prober_state,
      probe_rate,
      healthy_host_count,
      self.probe_pool.clone(),
    );

    let mut pool = self.probe_pool.lock().unwrap();

    let selected_index = if pool.len() >= 2 {
      pool
        .select_replica(q_rif)
        .unwrap_or_else(|| rand::rng().random_range(0 .. healthy_host_count) as u32)
    } else {
      rand::rng().random_range(0 .. healthy_host_count) as u32
    };

    pool.on_query(Instant::now(), Some(selected_index));

    Some(HostSelection::at_default_priority(selected_index))
  }
}
