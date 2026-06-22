#![allow(unpredictable_function_pointer_comparisons)]

mod config;
pub mod metrics;
pub mod probe_pool;
mod prober;
mod rif_distribution;

use crate::config::PrequalLbConfig as LbConfig;
#[cfg(feature = "observability")]
use crate::metrics::LbStats;
use crate::metrics::{ProbeRecorder, Recorder};
use crate::probe_pool::{PoolState, ProbePool};
use crate::prober::Prober;
use crate::rif_distribution::RifDistribution;
use envoy_proxy_dynamic_modules_rust_sdk::*;
use parking_lot::Mutex;
use rand::RngExt;
use std::sync::Arc;
#[cfg(feature = "observability")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Upper bound on how often a worker flushes accumulated metrics to the ABI.
#[cfg(feature = "observability")]
const COMMIT_INTERVAL_US: u64 = 100_000;

fn program_init() -> bool {
  true
}

fn new_lb_config(
  _name: &str,
  _config: &[u8],
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
) -> Option<Box<dyn LoadBalancerConfig>> {
  // Set panic hook to capture backtrace, if this is enabled. Register after config load, so that
  // invalid config panic still goes through.
  std::panic::set_hook(Box::new(|info| {
    envoy_log_error!("LB panicked with: {}", info);
    envoy_log_error!(
      "Captured backtrace: {:?}",
      std::backtrace::Backtrace::capture()
    );
  }));

  // Envoy's lb_policy_config Any with a custom @type is silently stripped
  // (no registered descriptor), so _config is always empty in practice. The
  // LB reads its config from an out-of-band file instead.
  let lb_config = config::load()?;
  Some(Box::new(new_lb_config_from_parsed(
    lb_config,
    envoy_lb_config,
  )))
}

/// Build a `PrequalLbConfig` from an already-parsed `LbConfig`. Returns the concrete type (not a
/// boxed trait object) so tests can construct one and inspect its internal state directly.
fn new_lb_config_from_parsed(
  lb_config: LbConfig,
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
) -> PrequalLbConfig {
  #[cfg(feature = "observability")]
  let lb_stats = LbStats::register(&*envoy_lb_config);
  #[cfg(feature = "observability")]
  if let Some(stats) = &lb_stats {
    stats.publish_config(&*envoy_lb_config, lb_config.effective_q_rif());
  }

  PrequalLbConfig {
    envoy_lb_config: envoy_lb_config.clone(),
    probe_pool: Arc::new(Mutex::new(PoolState {
      pool: ProbePool::new(
        lb_config.effective_pool_size(),
        Duration::from_millis(lb_config.effective_max_age_ms()),
        lb_config.effective_reuse_delta(),
        lb_config.effective_r_remove(),
      ),
      metrics: Recorder::new(),
    })),
    rif_distribution: Arc::new(Mutex::new(RifDistribution::new(
      lb_config.effective_window_size(),
      lb_config.effective_q_rif(),
    ))),
    lb_config: Arc::new(lb_config),
    #[cfg(feature = "observability")]
    lb_stats,
    recorder: Arc::new(Mutex::new(ProbeRecorder::default())),
    #[cfg(feature = "observability")]
    commit_start: Instant::now(),
    #[cfg(feature = "observability")]
    commit_deadline: Arc::new(AtomicU64::new(0)),
  }
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  lb_config: Arc<LbConfig>,
  probe_pool: Arc<Mutex<PoolState>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  #[cfg(feature = "observability")]
  lb_stats: Option<Arc<LbStats>>,
  recorder: Arc<Mutex<ProbeRecorder>>,
  #[cfg(feature = "observability")]
  commit_start: Instant,
  #[cfg(feature = "observability")]
  commit_deadline: Arc<AtomicU64>,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    let probe_rate = self.lb_config.effective_probe_rate();
    self
      .probe_pool
      .lock()
      .pool
      .refresh_b_reuse(envoy_lb.get_hosts_count(0), probe_rate);

    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      lb_config: self.lb_config.clone(),
      probe_pool: self.probe_pool.clone(),
      rif_distribution: self.rif_distribution.clone(),
      prober: Prober::new(
        probe_rate,
        self.probe_pool.clone(),
        self.rif_distribution.clone(),
        self.recorder.clone(),
      ),
      probe_rate,
      #[cfg(feature = "observability")]
      lb_stats: self.lb_stats.clone(),
      recorder: self.recorder.clone(),
      #[cfg(feature = "observability")]
      commit_start: self.commit_start,
      #[cfg(feature = "observability")]
      commit_deadline: self.commit_deadline.clone(),
    })
  }
}

// Check cache misses on this many arcs maybe?
struct PrequalLoadBalancer {
  // Only read by the metric-commit FFI flush, which is compiled out without the
  // `observability` feature; kept here so the struct layout is otherwise stable.
  #[cfg_attr(not(feature = "observability"), allow(dead_code))]
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  lb_config: Arc<LbConfig>,
  probe_pool: Arc<Mutex<PoolState>>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  prober: Prober,
  probe_rate: f64,
  #[cfg(feature = "observability")]
  lb_stats: Option<Arc<LbStats>>,
  recorder: Arc<Mutex<ProbeRecorder>>,
  #[cfg(feature = "observability")]
  commit_start: Instant,
  #[cfg(feature = "observability")]
  commit_deadline: Arc<AtomicU64>,
}

impl LoadBalancer for PrequalLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    // Envoy has a safety net for LB panics around the rust dynamic module, however all it does is
    // log and abort. We want to prevent aborting. Envoy has a nice CatchUnwind module, but its not
    // implemented for LBs (yet?). So we resort to std::panic::catch_unwind.
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      self.choose_host_could_panic(envoy_lb)
    }))
    .unwrap_or_else(|_| {
      // Rust guaranties memory safety even during unwind, but logical invariants may be broken.
      // Safest option is to reconstruct everything. This will introduce a cold start, but
      // will allow Envoy to continue instead of aborting. Typically, the passed object is
      // forgotten instead of destructed. This however causes a memory leak, and since none of
      // our destructors are able to throw, destruction is actually the safest option.

      envoy_log_warn!("Attempting to recover from panic using unwinding. Cold start may ensue.");

      // Try to obtain every lock
      let mut pool_guard = self.probe_pool.lock();
      let mut rec_guard = self.recorder.lock();
      let mut rif_guard = self.rif_distribution.lock();

      // Recreate everything from scratch
      *rec_guard = ProbeRecorder::default();
      pool_guard.pool = ProbePool::new(
        self.lb_config.effective_pool_size(),
        Duration::from_millis(self.lb_config.effective_max_age_ms()),
        self.lb_config.effective_reuse_delta(),
        self.lb_config.effective_r_remove(),
      );
      pool_guard.metrics = Recorder::new();
      pool_guard
        .pool
        .refresh_b_reuse(envoy_lb.get_hosts_count(0), self.probe_rate);
      *rif_guard = RifDistribution::new(
        self.lb_config.effective_window_size(),
        self.lb_config.effective_q_rif(),
      );
      self.prober = Prober::new(
        self.probe_rate,
        self.probe_pool.clone(),
        self.rif_distribution.clone(),
        self.recorder.clone(),
      );

      // Record this recovery in the metrics, this should be safe because we aren't committing.
      pool_guard.metrics.record_recovery_from_panic();

      // Return none, this selection failed
      None
    })
  }

  fn on_host_membership_update(
    &mut self,
    envoy_lb: &dyn EnvoyLoadBalancer,
    _num_hosts_added: usize,
    _num_hosts_removed: usize,
  ) {
    self
      .probe_pool
      .lock()
      .pool
      .refresh_b_reuse(envoy_lb.get_hosts_count(0), self.probe_rate);
  }
}

impl PrequalLoadBalancer {
  fn backup_selection(&self, healthy_host_count: usize, recorder: &mut Recorder) -> u32 {
    let selected = rand::rng().random_range(0 .. healthy_host_count) as u32;
    recorder.record_random_fallback(selected);
    selected
  }

  /// Returns true for the single worker elected to flush this interval, advancing
  /// the shared deadline so the next flush is at least `COMMIT_INTERVAL_US` later.
  #[cfg(feature = "observability")]
  fn should_commit(&self, now: Instant) -> bool {
    let elapsed = now.saturating_duration_since(self.commit_start).as_micros() as u64;
    let deadline = self.commit_deadline.load(Ordering::Relaxed);
    elapsed >= deadline
      && self
        .commit_deadline
        .compare_exchange(
          deadline,
          elapsed + COMMIT_INTERVAL_US,
          Ordering::Relaxed,
          Ordering::Relaxed,
        )
        .is_ok()
  }

  fn choose_host_could_panic(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    // Maybe we wanna use a faster timer like quanta
    #[cfg(feature = "observability")]
    let t0 = Instant::now();

    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }

    self.prober.send_probes(envoy_lb, healthy_host_count);

    // Lock acquired only temporarily, it gets unlocked immediately after this statement
    let rif_threshold = self.rif_distribution.lock().get_rif_threshold();
    let mut pool = self.probe_pool.lock();
    let state = &mut *pool;

    // Below 2 probes the pool is too empty for meaningful selection, fall back to uniform random.
    let selected_index = if state.pool.len() >= 2 {
      state
        .pool
        .select_replica(Instant::now(), rif_threshold, &mut state.metrics)
        .unwrap_or_else(|| self.backup_selection(healthy_host_count, &mut state.metrics))
    } else {
      self.backup_selection(healthy_host_count, &mut state.metrics)
    };

    // Commit done before, so that this call is included in the measured time
    #[cfg(feature = "observability")]
    if self.should_commit(t0)
      && let Some(stats) = &self.lb_stats
    {
      let mut probe = self.recorder.lock();
      state
        .metrics
        .commit_recorded(envoy_lb, self.envoy_lb_config.as_ref(), stats, &mut probe);
    }
    #[cfg(feature = "observability")]
    state
      .metrics
      .record_choose_host_latency(t0.elapsed().as_micros().min(u64::MAX as u128) as u64);

    Some(HostSelection::at_default_priority(selected_index))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{MockEnvoyLbConfig, MockEnvoyLoadBalancer};
  use std::sync::Arc;

  #[test]
  fn test_program_init() {
    assert!(program_init());
  }

  #[test]
  fn test_lib_load_balancer_lifecycle() {
    // 1. Setup config
    let lb_config = LbConfig {
      pool_size: Some(16),
      probe_rate: Some(2.0),
      ..Default::default()
    };

    // 2. Setup MockEnvoyLbConfig
    let mut cfg = MockEnvoyLbConfig::new();
    cfg
      .expect_define_counter()
      .returning(|_| Ok(EnvoyCounterId(1)));
    cfg
      .expect_define_counter_vec()
      .returning(|_, _| Ok(EnvoyCounterVecId(2)));
    cfg.expect_define_gauge().returning(|_| Ok(EnvoyGaugeId(3)));
    cfg
      .expect_define_histogram()
      .returning(|_| Ok(EnvoyHistogramId(4)));
    cfg
      .expect_define_gauge_vec()
      .returning(|_, _| Ok(EnvoyGaugeVecId(5)));
    cfg.expect_set_gauge_vec().returning(|_, _, _| Ok(()));
    cfg.expect_increment_counter().returning(|_, _| Ok(()));
    cfg
      .expect_increment_counter_vec()
      .returning(|_, _, _| Ok(()));
    cfg.expect_set_gauge().returning(|_, _| Ok(()));
    cfg.expect_record_histogram_value().returning(|_, _| Ok(()));

    let cfg_arc = Arc::new(cfg);

    // 3. Build PrequalLbConfig via the production helper. It returns the concrete type, so we avoid
    //    both unsafe downcasting and duplicating the construction logic here.
    let lb_config_obj = new_lb_config_from_parsed(lb_config, cfg_arc.clone());

    // 4. Instantiate LoadBalancer
    let mut envoy_lb = MockEnvoyLoadBalancer::new();
    envoy_lb.expect_get_hosts_count().returning(|_| 10);
    envoy_lb.expect_get_healthy_hosts_count().returning(|_| 2);
    envoy_lb
      .expect_get_healthy_host_address()
      .returning(|_, _| None);

    let mut lb = lb_config_obj.new_load_balancer(&envoy_lb);

    // 5. Normal choose_host execution (run twice to cover both true/false branches of
    //    should_commit)
    let selection1 = lb.choose_host(&envoy_lb);
    assert!(selection1.is_some());

    let selection2 = lb.choose_host(&envoy_lb);
    assert!(selection2.is_some());

    // 6. Test on_host_membership_update
    lb.on_host_membership_update(&envoy_lb, 1, 1);

    // 7. Test panic recovery
    let mut envoy_lb_panic = MockEnvoyLoadBalancer::new();
    envoy_lb_panic.expect_get_hosts_count().returning(|_| 10);
    envoy_lb_panic
      .expect_get_healthy_hosts_count()
      .returning(|_| panic!("Test Panic"));
    assert!(lb.choose_host(&envoy_lb_panic).is_none());

    // 8. Test zero healthy hosts → None
    let mut envoy_lb_zero = MockEnvoyLoadBalancer::new();
    envoy_lb_zero
      .expect_get_healthy_hosts_count()
      .returning(|_| 0);
    assert!(lb.choose_host(&envoy_lb_zero).is_none());

    // 9. Test pool with >= 2 entries → select_replica path
    {
      let mut state_guard = lb_config_obj.probe_pool.lock();
      let state = &mut *state_guard;
      let t = Instant::now();
      state.pool.push(
        probe_pool::ProbeEntry::new(0, 10, 20, t),
        &mut state.metrics,
      );
      state.pool.push(
        probe_pool::ProbeEntry::new(1, 50, 10, t),
        &mut state.metrics,
      );
    }
    let selection = lb.choose_host(&envoy_lb);
    assert!(selection.is_some());
  }
}
