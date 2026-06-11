// Needed for declare_load_balancer_init_functions
#![allow(unpredictable_function_pointer_comparisons)]

mod config;
pub mod probe_pool;
mod prober;
mod rif_distribution;

use crate::config::PrequalLbConfig as LbConfig;
use crate::probe_pool::ProbePool;
use crate::prober::ProberState;
use crate::rif_distribution::RifDistribution;
use envoy_proxy_dynamic_modules_rust_sdk::*;
use rand::RngExt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn program_init() -> bool {
  true
}

fn new_lb_config(
  _name: &str,
  _config: &[u8],
  _envoy_lb_config: Arc<dyn EnvoyLbConfig>,
) -> Option<Box<dyn LoadBalancerConfig>> {
  // Envoy's lb_policy_config Any with a custom @type is silently stripped
  // (no registered descriptor), so _config is always empty in practice. The
  // LB reads its config from an out-of-band file instead.
  let lb_config = config::load();
  Some(Box::new(PrequalLbConfig {
    probe_pool: Arc::new(Mutex::new(ProbePool::new(
      lb_config.effective_pool_size(),
      Duration::from_millis(lb_config.effective_max_age_ms()),
      lb_config.effective_b_reuse(),
      lb_config.effective_r_remove(),
    ))),
    rif_distribution: Arc::new(Mutex::new(RifDistribution::new(
      lb_config.effective_window_size(),
      lb_config.effective_q_rif(),
    ))),
    lb_config,
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  lb_config: LbConfig,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    Box::new(PrequalLoadBalancer {
      probe_pool: self.probe_pool.clone(),
      rif_distribution: self.rif_distribution.clone(),
      prober_state: ProberState::new(),
      probe_rate: self.lb_config.effective_probe_rate(),
      q_rif: self.lb_config.effective_q_rif(),
    })
  }
}

struct PrequalLoadBalancer {
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  prober_state: ProberState,
  probe_rate: f64,
  q_rif: f32,
}

impl LoadBalancer for PrequalLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }

    prober::send_probes(
      envoy_lb,
      &mut self.prober_state,
      self.probe_rate,
      healthy_host_count,
      self.probe_pool.clone(),
      self.rif_distribution.clone(),
    );

    // A/B EXPERIMENT — rif estimator OFF: use the empirical q_rif-quantile of the
    // current pool's RIF (the pre-estimator HCL threshold) instead of the Gaussian
    // RifDistribution. The estimator still runs in send_probes; only its output is
    // bypassed here, so main vs this branch isolates the estimator's effect.
    let mut pool = self.probe_pool.lock().unwrap();
    let rif_threshold = pool.empirical_rif_threshold(self.q_rif);

    let selected_index = if pool.len() >= 2 {
      pool
        .select_replica(Instant::now(), rif_threshold)
        .unwrap_or_else(|| rand::rng().random_range(0 .. healthy_host_count) as u32)
    } else {
      rand::rng().random_range(0 .. healthy_host_count) as u32
    };

    Some(HostSelection::at_default_priority(selected_index))
  }
}
