// allow dead code for now because of prober state, but it's not actually fully wired up yet
#![allow(unpredictable_function_pointer_comparisons, dead_code)]

mod config;
mod hcl;
pub mod probe_pool;
mod prober;

use crate::config::PrequalLbConfig as LbConfig;
use crate::prober::ProberState;
use envoy_proxy_dynamic_modules_rust_sdk::*;
use rand::RngExt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn program_init() -> bool {
  true // so true!!!
}

fn new_lb_config(
  _name: &str,
  _config: &[u8],
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
) -> Option<Box<dyn LoadBalancerConfig>> {
  // Envoy's lb_policy_config Any with a custom @type is silently stripped
  // (no registered descriptor), so _config is always empty in practice. The
  // LB reads its config from an out-of-band file instead.
  let lb_config = config::load();
  Some(Box::new(PrequalLbConfig {
    envoy_lb_config,
    probe_pool: Arc::new(Mutex::new(probe_pool::ProbePool::new(
      lb_config.effective_pool_size(),
      Duration::from_millis(lb_config.effective_max_age_ms()),
      lb_config.effective_b_reuse(),
      lb_config.effective_r_remove(),
      lb_config.effective_q_rif(),
    ))),
    lb_config,
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
  lb_config: LbConfig,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      probe_pool: self.probe_pool.clone(),
      prober_state: ProberState::new(),
      probe_rate: self.lb_config.effective_probe_rate(),
      sync_probing: self.lb_config.effective_sync_probing(),
    })
  }
}

struct PrequalLoadBalancer {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
  prober_state: ProberState,
  probe_rate: f64,
  sync_probing: bool,
}

impl LoadBalancer for PrequalLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }


    if self.sync_probing {
      prober::send_probes_sync(
        envoy_lb,
        &mut self.prober_state,
        self.probe_rate,
        healthy_host_count,
        self.probe_pool.clone(),
      );
    } else {
      prober::send_probes_async(
        envoy_lb,
        &mut self.prober_state,
        self.probe_rate,
        healthy_host_count,
        self.probe_pool.clone(),
      );
    }

    let mut pool = self.probe_pool.lock().unwrap();

    let selected_index = if pool.len() >= 2 {
      pool
        .select_replica()
        .unwrap_or_else(|| rand::rng().random_range(0 .. healthy_host_count) as u32)
    } else {
      rand::rng().random_range(0 .. healthy_host_count) as u32
    };

    pool.on_query(Instant::now(), Some(selected_index));

    Some(HostSelection::at_default_priority(selected_index))
  }
}
