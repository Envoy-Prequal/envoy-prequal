use envoy_proxy_dynamic_modules_rust_sdk::{
  EnvoyCounterId,
  EnvoyCounterVecId,
  EnvoyGaugeId,
  EnvoyHistogramId,
  EnvoyLbConfig,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Metric updates deferred from the prober's background tokio thread. Envoy's
/// stat backends are not safe to touch from non-worker threads:
/// - `stat_name_pool_` (used by every `*_vec` op) is a `std::vector` with no internal lock, so two
///   threads racing on it corrupts memory.
/// - `ParentHistogramImpl::recordValue` requires thread-local storage that only Envoy workers have
///   initialized.
///
/// The prober queues everything here; the next `choose_host` call drains and
/// emits the increments on the Envoy worker thread.
///
/// Note: only the `push`-time (FIFO) eviction crosses the thread boundary via
/// `evict_oldest_from_push` — every other eviction kind (worst / expired /
/// reuse-budget) happens on the Envoy worker thread inside `on_query`, so it
/// flows out through `EvictReport` and is emitted directly.
#[derive(Default)]
pub struct PendingMetrics {
  pub probes_ok: HashMap<String, u64>,
  pub probes_failed: HashMap<String, u64>,
  pub probes_timeout: u64,
  pub probe_latency_us: Vec<u64>,
  pub evict_oldest_from_push: u64,
}

pub type PendingMetricsHandle = Arc<Mutex<PendingMetrics>>;

/// Counters tracking the probe round-trip lifecycle.
pub struct ProbeStats {
  pub sent: EnvoyCounterId,
  pub timeout: EnvoyCounterId,
  pub ok: EnvoyCounterVecId,
  pub failed: EnvoyCounterVecId,
  pub latency_us: EnvoyHistogramId,
}

/// Counters tracking each `choose_host` decision.
pub struct SelectStats {
  pub hcl: EnvoyCounterId,
  pub random_fallback: EnvoyCounterId,
  pub chose_hot: EnvoyCounterId,
  pub chose_cold: EnvoyCounterId,
  pub choose_host_latency_us: EnvoyHistogramId,
}

/// Counters tracking each kind of probe-pool eviction.
pub struct EvictStats {
  pub oldest: EnvoyCounterId,
  pub worst: EnvoyCounterId,
  pub expired: EnvoyCounterId,
  pub reuse_budget: EnvoyCounterId,
}

/// Gauges describing current pool state.
pub struct PoolStats {
  pub size: EnvoyGaugeId,
  pub hot_size: EnvoyGaugeId,
  pub cold_size: EnvoyGaugeId,
  pub rif_limit_current: EnvoyGaugeId,
}

/// Envoy stat handles for the Prequal LB. All metrics are namespaced
/// `prequal_lb_*` and surface on the ingress admin `/stats` endpoint, scraped
/// by the existing Prometheus `envoy` job.
pub struct LbStats {
  pub probe: ProbeStats,
  pub select: SelectStats,
  pub evict: EvictStats,
  pub pool: PoolStats,
}

impl LbStats {
  /// Registers every stat against the Envoy config. Bails with `None` on the
  /// first registration error so the LB cannot start in a partially-instrumented
  /// state where a downstream `increment_counter`/`set_gauge` call would panic.
  pub fn register(cfg: &dyn EnvoyLbConfig) -> Option<Arc<Self>> {
    Some(Arc::new(Self {
      probe: ProbeStats {
        sent: cfg.define_counter("prequal_lb_probes_sent").ok()?,
        timeout: cfg.define_counter("prequal_lb_probes_timeout").ok()?,
        ok: cfg
          .define_counter_vec("prequal_lb_probes_ok", &["replica"])
          .ok()?,
        failed: cfg
          .define_counter_vec("prequal_lb_probes_failed", &["replica"])
          .ok()?,
        latency_us: cfg.define_histogram("prequal_lb_probe_latency_us").ok()?,
      },
      select: SelectStats {
        hcl: cfg.define_counter("prequal_lb_select_hcl").ok()?,
        random_fallback: cfg
          .define_counter("prequal_lb_select_random_fallback")
          .ok()?,
        chose_hot: cfg.define_counter("prequal_lb_select_chose_hot").ok()?,
        chose_cold: cfg.define_counter("prequal_lb_select_chose_cold").ok()?,
        choose_host_latency_us: cfg
          .define_histogram("prequal_lb_choose_host_latency_us")
          .ok()?,
      },
      evict: EvictStats {
        oldest: cfg.define_counter("prequal_lb_evict_oldest").ok()?,
        worst: cfg.define_counter("prequal_lb_evict_worst").ok()?,
        expired: cfg.define_counter("prequal_lb_evict_expired").ok()?,
        reuse_budget: cfg.define_counter("prequal_lb_evict_reuse_budget").ok()?,
      },
      pool: PoolStats {
        size: cfg.define_gauge("prequal_lb_pool_size").ok()?,
        hot_size: cfg.define_gauge("prequal_lb_pool_hot_size").ok()?,
        cold_size: cfg.define_gauge("prequal_lb_pool_cold_size").ok()?,
        rif_limit_current: cfg.define_gauge("prequal_lb_rif_limit_current").ok()?,
      },
    }))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{
    EnvoyCounterId,
    EnvoyCounterVecId,
    EnvoyGaugeId,
    EnvoyHistogramId,
    MockEnvoyLbConfig,
    abi,
  };
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[test]
  fn register_defines_all_stats() {
    let mut cfg = MockEnvoyLbConfig::new();

    let counter_id = AtomicUsize::new(0);
    cfg
      .expect_define_counter()
      .times(10)
      .returning(move |name| {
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
