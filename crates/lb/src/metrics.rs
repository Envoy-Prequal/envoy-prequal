use envoy_proxy_dynamic_modules_rust_sdk::{
  EnvoyCounterId, EnvoyCounterVecId, EnvoyGaugeId, EnvoyHistogramId, EnvoyLbConfig,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Metric updates deferred from the prober's background tokio thread. Envoy's
/// stat backends are not safe to touch from non-worker threads:
/// - `stat_name_pool_` (used by every `*_vec` op) is a `std::vector` with no
///   internal lock, so two threads racing on it corrupts memory.
/// - `ParentHistogramImpl::recordValue` requires thread-local storage that
///   only Envoy workers have initialized.
///
/// The prober queues everything here; the next `choose_host` call drains and
/// emits the increments on the Envoy worker thread.
#[derive(Default)]
pub struct PendingMetrics {
  pub probes_ok: HashMap<String, u64>,
  pub probes_failed: HashMap<String, u64>,
  pub probes_timeout: u64,
  pub probe_latency_us: Vec<u64>,
  pub evict_oldest_from_push: u64,
}

pub type PendingMetricsHandle = Arc<Mutex<PendingMetrics>>;

/// Envoy stat handles for the Prequal LB. All metrics are namespaced
/// `prequal_lb_*` and surface on the ingress admin `/stats` endpoint, scraped
/// by the existing Prometheus `envoy` job.
pub struct LbStats {
  pub probes_sent: EnvoyCounterId,
  pub probes_timeout: EnvoyCounterId,
  pub probes_ok: EnvoyCounterVecId,
  pub probes_failed: EnvoyCounterVecId,
  pub select_hcl: EnvoyCounterId,
  pub select_random_fallback: EnvoyCounterId,
  pub select_chose_hot: EnvoyCounterId,
  pub select_chose_cold: EnvoyCounterId,
  pub evict_oldest: EnvoyCounterId,
  pub evict_worst: EnvoyCounterId,
  pub evict_expired: EnvoyCounterId,
  pub evict_reuse_budget: EnvoyCounterId,
  pub pool_size: EnvoyGaugeId,
  pub pool_hot_size: EnvoyGaugeId,
  pub pool_cold_size: EnvoyGaugeId,
  pub rif_limit_current: EnvoyGaugeId,
  pub probe_latency_us: EnvoyHistogramId,
  pub select_latency_us: EnvoyHistogramId,
}

impl LbStats {
  /// Registers every stat against the Envoy config. Bails with `None` on the
  /// first registration error so the LB cannot start in a partially-instrumented
  /// state where a downstream `increment_counter`/`set_gauge` call would panic.
  pub fn register(cfg: &dyn EnvoyLbConfig) -> Option<Arc<Self>> {
    Some(Arc::new(Self {
      probes_sent: cfg.define_counter("prequal_lb_probes_sent").ok()?,
      probes_timeout: cfg.define_counter("prequal_lb_probes_timeout").ok()?,
      probes_ok: cfg
        .define_counter_vec("prequal_lb_probes_ok", &["replica"])
        .ok()?,
      probes_failed: cfg
        .define_counter_vec("prequal_lb_probes_failed", &["replica"])
        .ok()?,
      select_hcl: cfg.define_counter("prequal_lb_select_hcl").ok()?,
      select_random_fallback: cfg
        .define_counter("prequal_lb_select_random_fallback")
        .ok()?,
      select_chose_hot: cfg.define_counter("prequal_lb_select_chose_hot").ok()?,
      select_chose_cold: cfg.define_counter("prequal_lb_select_chose_cold").ok()?,
      evict_oldest: cfg.define_counter("prequal_lb_evict_oldest").ok()?,
      evict_worst: cfg.define_counter("prequal_lb_evict_worst").ok()?,
      evict_expired: cfg.define_counter("prequal_lb_evict_expired").ok()?,
      evict_reuse_budget: cfg.define_counter("prequal_lb_evict_reuse_budget").ok()?,
      pool_size: cfg.define_gauge("prequal_lb_pool_size").ok()?,
      pool_hot_size: cfg.define_gauge("prequal_lb_pool_hot_size").ok()?,
      pool_cold_size: cfg.define_gauge("prequal_lb_pool_cold_size").ok()?,
      rif_limit_current: cfg.define_gauge("prequal_lb_rif_limit_current").ok()?,
      probe_latency_us: cfg.define_histogram("prequal_lb_probe_latency_us").ok()?,
      select_latency_us: cfg.define_histogram("prequal_lb_select_latency_us").ok()?,
    }))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{
    EnvoyCounterId, EnvoyCounterVecId, EnvoyGaugeId, EnvoyHistogramId, MockEnvoyLbConfig, abi,
  };
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[test]
  fn register_defines_all_stats() {
    let mut cfg = MockEnvoyLbConfig::new();

    let counter_id = AtomicUsize::new(0);
    cfg.expect_define_counter().times(10).returning(move |name| {
      assert!(
        name.starts_with("prequal_lb_"),
        "counter name missing prefix: {name}"
      );
      Ok(EnvoyCounterId(counter_id.fetch_add(1, Ordering::SeqCst)))
    });

    let counter_vec_id = AtomicUsize::new(0);
    cfg
      .expect_define_counter_vec()
      .times(2)
      .returning(move |name, labels| {
        assert!(name.starts_with("prequal_lb_probes_"));
        assert_eq!(labels, &["replica"]);
        Ok(EnvoyCounterVecId(
          counter_vec_id.fetch_add(1, Ordering::SeqCst),
        ))
      });

    let gauge_id = AtomicUsize::new(0);
    cfg.expect_define_gauge().times(4).returning(move |name| {
      assert!(name.starts_with("prequal_lb_"));
      Ok(EnvoyGaugeId(gauge_id.fetch_add(1, Ordering::SeqCst)))
    });

    let hist_id = AtomicUsize::new(0);
    cfg
      .expect_define_histogram()
      .times(2)
      .returning(move |name| {
        assert!(name.starts_with("prequal_lb_"));
        Ok(EnvoyHistogramId(hist_id.fetch_add(1, Ordering::SeqCst)))
      });

    assert!(LbStats::register(&cfg).is_some());
  }

  #[test]
  fn register_bails_on_first_error() {
    let mut cfg = MockEnvoyLbConfig::new();
    cfg
      .expect_define_counter()
      .times(1)
      .returning(|_| Err(abi::envoy_dynamic_module_type_metrics_result::Frozen));
    assert!(LbStats::register(&cfg).is_none());
  }
}
