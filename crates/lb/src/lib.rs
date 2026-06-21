#![allow(unpredictable_function_pointer_comparisons)]

mod config;
pub mod metrics;
pub mod probe_pool;
mod prober;
mod rif_distribution;

use crate::config::PrequalLbConfig as LbConfig;
use crate::metrics::{GlobalMetrics, LbStats, ProbeRecorder, Recorder};
use crate::probe_pool::{PoolState, ProbePool};
use crate::prober::Prober;
use crate::rif_distribution::RifDistribution;
use envoy_proxy_dynamic_modules_rust_sdk::*;
use parking_lot::Mutex;
use rand::RngExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Upper bound on how often a worker flushes accumulated metrics to the ABI.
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

  let lb_stats = LbStats::register(&*envoy_lb_config);

  Some(Box::new(PrequalLbConfig {
    envoy_lb_config: envoy_lb_config.clone(),
    rif_distribution: Arc::new(Mutex::new(RifDistribution::new(
      lb_config.effective_window_size(),
      lb_config.effective_q_rif(),
    ))),
    lb_config: Arc::new(lb_config),
    lb_stats,
    recorder: Arc::new(Mutex::new(ProbeRecorder::default())),
    commit_start: Instant::now(),
    commit_deadline: Arc::new(AtomicU64::new(0)),
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  lb_config: Arc<LbConfig>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  lb_stats: Option<Arc<LbStats>>,
  recorder: Arc<Mutex<ProbeRecorder>>,
  commit_start: Instant,
  commit_deadline: Arc<AtomicU64>,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    let probe_rate = self.lb_config.effective_probe_rate();

    let local_probe_pool = Arc::new(PoolState::new(
      ProbePool::new(
        self.lb_config.effective_pool_size(),
        Duration::from_millis(self.lb_config.effective_max_age_ms()),
        self.lb_config.effective_reuse_delta(),
        self.lb_config.effective_r_remove(),
      ),
      Recorder::new(),
    ));
    local_probe_pool
      .lock()
      .pool
      .borrow_mut()
      .refresh_b_reuse(envoy_lb.get_hosts_count(0), probe_rate);
    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      lb_config: self.lb_config.clone(),
      probe_pool: local_probe_pool.clone(),
      rif_distribution: self.rif_distribution.clone(),
      prober: Prober::new(
        probe_rate,
        local_probe_pool.clone(),
        self.rif_distribution.clone(),
        self.recorder.clone(),
      ),
      probe_rate,
      lb_stats: self.lb_stats.clone(),
      recorder: self.recorder.clone(),
      commit_start: self.commit_start,
      commit_deadline: self.commit_deadline.clone(),
    })
  }
}

// Check cache misses on this many arcs maybe?
struct PrequalLoadBalancer {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  lb_config: Arc<LbConfig>,
  probe_pool: Arc<PoolState>,
  rif_distribution: Arc<Mutex<RifDistribution>>,
  prober: Prober,
  probe_rate: f64,
  lb_stats: Option<Arc<LbStats>>,
  recorder: Arc<Mutex<ProbeRecorder>>,
  commit_start: Instant,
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
      let mut rec_guard = self.recorder.lock();
      let mut rif_guard = self.rif_distribution.lock();

      // Recreate everything from scratch
      *rec_guard = ProbeRecorder::default();
      let new_pool = PoolState::new(
        ProbePool::new(
          self.lb_config.effective_pool_size(),
          Duration::from_millis(self.lb_config.effective_max_age_ms()),
          self.lb_config.effective_reuse_delta(),
          self.lb_config.effective_r_remove(),
        ),
        Recorder::new(),
      );
      new_pool
        .lock()
        .pool
        .borrow_mut()
        .refresh_b_reuse(envoy_lb.get_hosts_count(0), self.probe_rate);
      new_pool
        .lock()
        .metrics
        .borrow_mut()
        .record_recovery_from_panic();
      self.probe_pool = Arc::new(new_pool);

      // Drop the mutable borrow before recreating prober
      // pool_guard goes out of scope here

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
      .borrow_mut()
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
    let t0 = Instant::now();

    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }

    self.prober.send_probes(envoy_lb, healthy_host_count);

    // Access rif distribution (thread-safe)
    let rif_threshold = self.rif_distribution.lock().get_rif_threshold();

    // Lock the pool for selection
    let state = self.probe_pool.lock();
    let pool_len = state.pool.borrow().len();

    if pool_len >= 2 {
      // Try pool selection first
      let mut pool = state.pool.borrow_mut();
      let mut metrics = state.metrics.borrow_mut();
      if let Some(idx) = pool.select_replica(Instant::now(), rif_threshold, &mut *metrics) {
        // Record latency and return
        metrics.record_choose_host_latency(t0.elapsed().as_micros().min(u64::MAX as u128) as u64);
        // Commit metrics if needed
        if self.should_commit(t0)
          && let Some(lb_stats) = self.lb_stats.as_ref()
        {
          let mut probe = self.recorder.lock();
          metrics.commit_recorded(
            envoy_lb,
            self.envoy_lb_config.as_ref(),
            lb_stats,
            &mut probe,
          );
        }
        return Some(HostSelection::at_default_priority(idx));
      }
    }

    // Extract metrics for backup selection
    let mut metrics = state.metrics.replace(Recorder::new());
    drop(state); // Release the lock before backup selection

    // Perform backup selection (this can borrow self immutably)
    let selected_index = self.backup_selection(healthy_host_count, &mut metrics);

    // Put metrics back and record latency
    {
      let state = self.probe_pool.lock();
      *state.metrics.borrow_mut() = metrics;
      state
        .metrics
        .borrow_mut()
        .record_choose_host_latency(t0.elapsed().as_micros().min(u64::MAX as u128) as u64);
      // Commit metrics if needed
      if self.should_commit(t0)
        && let Some(lb_stats) = self.lb_stats.as_ref()
      {
        let mut probe = self.recorder.lock();
        state.metrics.borrow_mut().commit_recorded(
          envoy_lb,
          self.envoy_lb_config.as_ref(),
          lb_stats,
          &mut probe,
        );
      }
    }

    Some(HostSelection::at_default_priority(selected_index))
  }

  /// Synchronize this thread's probe pool with other threads' pools
  /// Returns true if any synchronization occurred
  #[allow(dead_code)]
  fn sync_probe_pools(&mut self, other_pools: &[Arc<PoolState>], sync_window: Duration) -> bool {
    let mut synced_any = false;
    for other_pool in other_pools {
      if self.probe_pool.sync_with(other_pool, sync_window) {
        synced_any = true;
      }
    }
    synced_any
  }

  /// Get this thread's probe pool for synchronization with other threads
  #[allow(dead_code)]
  fn get_probe_pool(&self) -> Arc<PoolState> {
    self.probe_pool.clone()
  }

  /// Aggregate metrics from multiple thread-local pools
  #[allow(dead_code)]
  fn aggregate_global_metrics(
    all_pools: &[Arc<PoolState>],
    max_replica_count: usize,
  ) -> GlobalMetrics {
    GlobalMetrics::aggregate_from_pools(all_pools, max_replica_count)
  }
}
