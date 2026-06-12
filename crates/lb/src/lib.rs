#![allow(unpredictable_function_pointer_comparisons)]

mod config;
pub mod metrics;
pub mod probe_pool;
mod prober;
mod rif_distribution;

use crate::config::PrequalLbConfig as LbConfig;
use crate::metrics::{LbStats, Recorder};
use crate::probe_pool::ProbePool;
use crate::prober::ProberState;
use crate::rif_distribution::RifDistribution;
use envoy_proxy_dynamic_modules_rust_sdk::*;
use rand::RngExt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

fn program_init() -> bool {
  true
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
  let stats = LbStats::register(&*envoy_lb_config)?;

  Some(Box::new(PrequalLbConfig {
    envoy_lb_config,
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
    lb_stats: stats,
    recorder_commit_lock: Arc::new(Mutex::new(())),
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  lb_config: LbConfig,
  lb_stats: Arc<LbStats>,
  recorder_commit_lock: Arc<Mutex<()>>,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      probe_pool: self.probe_pool.clone(),
      rif_distribution: self.rif_distribution.clone(),
      prober_state: ProberState::new(),
      probe_rate: self.lb_config.effective_probe_rate(),
      recorder: Arc::new(Mutex::new(Recorder::new(self.lb_stats.clone()))),
      envoy_lb_config_lock: self.recorder_commit_lock.clone(),
    })
  }
}

struct PrequalLoadBalancer {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<ProbePool>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  prober_state: ProberState,
  probe_rate: f64,
  recorder: Arc<Mutex<Recorder>>,
  // This will have to get refactored later, scheduling maybe?
  envoy_lb_config_lock: Arc<Mutex<()>>,
}

fn backup_selection(healthy_host_count: usize, recorder: &mut Recorder) -> u32 {
  let selected = rand::rng().random_range(0 .. healthy_host_count) as u32;
  recorder.record_random_fallback(selected);
  selected
}

impl LoadBalancer for PrequalLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    let t0 = Instant::now();

    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }

    // self.recorder.drain_pending();

    prober::send_probes(
      envoy_lb,
      &mut self.prober_state,
      self.probe_rate,
      healthy_host_count,
      self.probe_pool.clone(),
      self.rif_distribution.clone(),
      self.recorder.clone(),
    );

    // Lock acquired only temporarily, it gets unlocked immediately after this statement
    let rif_threshold = self.rif_distribution.lock().unwrap().get_rif_threshold();

    // A prober panic under lock poisons the pool permanently; unwrapping would
    // panic choose_host on every request and kill the LB. The pool has no broken
    // invariant on panic, so recover the guard and keep serving.
    let mut rec = self.recorder.lock().unwrap_or_else(PoisonError::into_inner);
    let mut pool = self
      .probe_pool
      .lock()
      .unwrap_or_else(PoisonError::into_inner);

    // Below 2 probes, HCL has nothing to compare; fall back to uniform random.
    let selected_index = if pool.len() >= 2 {
      pool
        .select_replica(Instant::now(), rif_threshold, &mut *rec)
        .unwrap_or_else(|| backup_selection(healthy_host_count, &mut rec))
    } else {
      backup_selection(healthy_host_count, &mut rec)
    };
    drop(pool);

    // Commit done before, so that this call is included in the measured time
    let lock = self
      .envoy_lb_config_lock
      .lock()
      .unwrap_or_else(PoisonError::into_inner);
    rec.commit_recorded(self.envoy_lb_config.as_ref(), envoy_lb);
    drop(lock);

    rec.record_choose_host_latency(t0.elapsed().as_micros().min(u64::MAX as u128) as u64);

    Some(HostSelection::at_default_priority(selected_index))
  }
}
