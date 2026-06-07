#![allow(unpredictable_function_pointer_comparisons)]

mod config;
pub mod logger;
pub mod probe_pool;
mod prober;

use crate::config::PrequalLbConfig as LbConfig;
use crate::logger::{EnvoyLogger, LbStats, Logger, PendingMetrics, PendingMetricsHandle};
use crate::prober::{ProberContext, ProberState};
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
  // Envoy strips the lb_policy_config Any (no registered descriptor), so
  // _config is always empty; config comes from a file instead.
  let lb_config = config::load();
  let stats = LbStats::register(&*envoy_lb_config)?;

  Some(Box::new(PrequalLbConfig {
    envoy_lb_config,
    probe_pool: Arc::new(Mutex::new(probe_pool::ProbePool::new(
      lb_config.effective_pool_size(),
      Duration::from_millis(lb_config.effective_max_age_ms()),
      lb_config.effective_b_reuse(),
      lb_config.effective_r_remove(),
      lb_config.effective_q_rif(),
    ))),
    stats,
    pending: Arc::new(Mutex::new(PendingMetrics::default())),
    lb_config,
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
  lb_config: LbConfig,
  stats: Arc<LbStats>,
  pending: PendingMetricsHandle,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    // Per-worker emitter; the shared stat handles + pending queue come from the
    // config, `seen_replicas` is worker-local.
    let logger: Arc<dyn Logger> = Arc::new(EnvoyLogger::new(
      self.envoy_lb_config.clone(),
      self.stats.clone(),
      self.pending.clone(),
    ));
    Box::new(PrequalLoadBalancer {
      probe_pool: self.probe_pool.clone(),
      prober_state: ProberState::new(),
      logger,
      probe_rate: self.lb_config.effective_probe_rate(),
    })
  }
}

struct PrequalLoadBalancer {
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
  prober_state: ProberState,
  logger: Arc<dyn Logger>,
  probe_rate: f64,
}

impl LoadBalancer for PrequalLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    let t0 = Instant::now();

    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }

    self.logger.flush_pending();

    prober::send_probes(
      envoy_lb,
      &mut self.prober_state,
      self.probe_rate,
      healthy_host_count,
      &ProberContext {
        probe_pool: self.probe_pool.clone(),
        logger: self.logger.clone(),
      },
    );

    // A prober panic under lock poisons the pool permanently; unwrapping would
    // panic choose_host on every request and kill the LB. The pool has no broken
    // invariant on panic, so recover the guard and keep serving.
    let mut pool = self
      .probe_pool
      .lock()
      .unwrap_or_else(PoisonError::into_inner);
    // Below 2 probes, HCL has nothing to compare; fall back to uniform random.
    let hcl_pick = if pool.len() >= 2 {
      pool.select_replica(&*self.logger)
    } else {
      None
    };
    // `picked` is `Some` only on the HCL path: `on_query` applies self-send
    // compensation to it, which must not fire for a uniform-random fallback
    // even if the random index happens to match a pooled probe.
    let (selected_index, picked) = match hcl_pick {
      Some(idx) => (idx, Some(idx)),
      None => {
        self.logger.selected_random_fallback();
        (rand::rng().random_range(0 .. healthy_host_count) as u32, None)
      },
    };
    pool.on_query(Instant::now(), picked, &*self.logger);
    let pool_len = pool.len();
    drop(pool);

    self.logger.query_complete(
      pool_len,
      t0.elapsed().as_micros().min(u64::MAX as u128) as u64,
    );

    Some(HostSelection::at_default_priority(selected_index))
  }
}
