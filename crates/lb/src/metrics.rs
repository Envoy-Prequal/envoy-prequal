use crate::probe_pool::{HclClassification};
use envoy_proxy_dynamic_modules_rust_sdk::{
  EnvoyCounterId,
  EnvoyCounterVecId,
  EnvoyGaugeId,
  EnvoyHistogramId,
  EnvoyLbConfig,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

/// Metric updates staged by the prober's tokio threads, drained and emitted by
/// the next `choose_host` on the Envoy worker. Envoy's stat backends are
/// worker-only: `*_vec` ops use an unlocked `std::vector` and histograms need
/// worker thread-local storage. Only push-time FIFO eviction crosses threads
/// here (`evict_oldest_from_push`); other evictions flow via `EvictReport`.
#[derive(Default)]
pub struct PendingMetrics {
  pub probes_ok: HashMap<String, u64>,
  pub probes_failed: HashMap<String, u64>,
  pub probes_timeout: u64,
  pub probe_latency_us: Vec<u64>,
  pub evict_oldest_from_push: u64,
}

/// Stats tracking the probe round-trip lifecycle.
pub struct ProbeStats {
  pub sent: EnvoyCounterId,
  pub timeout: EnvoyCounterId,
  pub ok: EnvoyCounterVecId,
  pub failed: EnvoyCounterVecId,
  pub latency_us: EnvoyHistogramId,
}

/// Stats tracking each `choose_host` decision.
pub struct SelectStats {
  pub selected: EnvoyCounterVecId,
  pub hcl: EnvoyCounterId,
  pub hcl_hot: EnvoyCounterId,
  pub hcl_cold: EnvoyCounterId,
  pub random_fallback: EnvoyCounterId,
  pub choose_host_latency_us: EnvoyHistogramId,
}

/// Counters tracking each kind of probe-pool eviction.
pub struct EvictStats {
  pub oldest: EnvoyCounterId,
  pub oldest_age: EnvoyGaugeId,
  pub worst: EnvoyCounterId,
  pub worst_hot: EnvoyCounterId,
  pub worst_cold: EnvoyCounterId,
  pub expired: EnvoyCounterId,
  pub used: EnvoyCounterId,
  pub replica_removal: EnvoyCounterId,
}

/// Gauges describing current pool state.
pub struct PoolStats {
  pub size: EnvoyGaugeId,
  pub hot_size: EnvoyGaugeId,
  pub cold_size: EnvoyGaugeId,
  pub rif_threshold: EnvoyGaugeId,
}

/// Envoy stat handles for the Prequal LB, all namespaced `prequal_lb_*`.
pub struct LbStats {
  pub probe: ProbeStats,
  pub select: SelectStats,
  pub evict: EvictStats,
  pub pool: PoolStats,
}

impl LbStats {
  pub fn register(envoy_config: &dyn EnvoyLbConfig) -> Option<Arc<Self>> {
    // Nice shorthand functions, resolves Result to Option so we can use ? later
    let counter = |suffix| {
      envoy_config
        .define_counter(&format!("prequal_lb_{suffix}"))
        .ok()
    };
    let counter_vec = |suffix| {
      envoy_config
        .define_counter_vec(&format!("prequal_lb_{suffix}"), &["replica"])
        .ok()
    };
    let gauge = |suffix| {
      envoy_config
        .define_gauge(&format!("prequal_lb_{suffix}"))
        .ok()
    };
    let histogram = |suffix| {
      envoy_config
        .define_histogram(&format!("prequal_lb_{suffix}"))
        .ok()
    };

    Some(Arc::new(Self {
      probe: ProbeStats {
        sent: counter("probes_sent")?,
        timeout: counter("probes_timeout")?,
        ok: counter_vec("probes_ok")?,
        failed: counter_vec("probes_failed")?,
        latency_us: histogram("probe_latency_us")?,
      },
      select: SelectStats {
        selected: counter_vec("select_selected")?,
        hcl: counter("select_hcl")?,
        hcl_hot: counter("select_hcl_hot")?,
        hcl_cold: counter("select_hcl_cold")?,
        random_fallback: counter("select_random_fallback")?,
        choose_host_latency_us: histogram("choose_host_latency_us")?,
      },
      evict: EvictStats {
        oldest: counter("evict_oldest")?,
        oldest_age: gauge("evict_oldest_age")?,
        worst: counter("evict_worst")?,
        worst_hot: counter("evict_worst_hot")?,
        worst_cold: counter("evict_worst_cold")?,
        expired: counter("evict_expired")?,
        used: counter("evict_used")?,
        replica_removal: counter("evict_replica_removal")?,
      },
      pool: PoolStats {
        size: gauge("pool_size")?,
        hot_size: gauge("pool_hot_size")?,
        cold_size: gauge("pool_cold_size")?,
        rif_threshold: gauge("rif_threshold")?,
      },
    }))
  }
}

pub trait PoolRecorder {
  fn record_hcl_selection(&self, selected: u32, hcl_classification: HclClassification);
  fn record_oldest_eviction(&self, oldest_age: u64);
  fn record_worst_eviction(&self, hcl_classification: HclClassification);
  fn record_expired_eviction(&self, count: u64);
  fn record_used_eviction(&self);
  fn record_replica_removal_eviction(&self);
  fn record_partition(&self, pool_size: usize, boundary_index: usize, rif_threshold: u32);
}

/// Per-`PrequalLoadBalancer` stat emitter. Owns the shared stat handles and the
/// pending-metrics queue, plus the worker-local `seen_replicas` set driving
/// label zero-seeding. Keeps all Envoy stat plumbing out of the LB itself.
pub struct Recorder {
  envoy_config: Arc<dyn EnvoyLbConfig>,
  stats: Arc<LbStats>,
  seen_replicas: HashSet<String>,
}

impl PoolRecorder for Recorder {
  fn record_hcl_selection(&self, selected: u32, hcl_classification: HclClassification) {
    self.inc(self.stats.select.hcl, 1);
    match hcl_classification {
      HclClassification::Hot => self.inc(self.stats.select.hcl_hot, 1),
      HclClassification::Cold => self.inc(self.stats.select.hcl_cold, 1),
    }
    self.inc_vec(self.stats.select.selected, &selected.to_string(), 1);
  }

  fn record_oldest_eviction(&self, oldest_age: u64) {
    self.inc(self.stats.evict.oldest, 1);
    self.gauge(self.stats.evict.oldest_age, oldest_age);
  }

  fn record_worst_eviction(&self, hcl_classification: HclClassification) {
    self.inc(self.stats.evict.worst, 1);
    match hcl_classification {
      HclClassification::Hot => self.inc(self.stats.evict.worst_hot, 1),
      HclClassification::Cold => self.inc(self.stats.evict.worst_cold, 1),
    }
  }

  fn record_expired_eviction(&self, count: u64) {
    self.inc(self.stats.evict.expired, count);
  }

  fn record_used_eviction(&self) {
    self.inc(self.stats.evict.used, 1);
  }

  fn record_replica_removal_eviction(&self) {
    self.inc(self.stats.evict.replica_removal, 1);
  }

  fn record_partition(&self, pool_size: usize, boundary_index: usize, rif_threshold: u32) {
    self.gauge(self.stats.pool.size, pool_size as u64);
    self.gauge(
      self.stats.pool.hot_size,
      (pool_size - boundary_index) as u64,
    );
    self.gauge(self.stats.pool.cold_size, boundary_index as u64);
    self.gauge(self.stats.pool.rif_threshold, rif_threshold as u64);
  }
}

impl Recorder {
  pub fn new(
    envoy_config: Arc<dyn EnvoyLbConfig>,
    stats: Arc<LbStats>,
  ) -> Self {
    Self {
      envoy_config,
      stats,
      seen_replicas: HashSet::new(),
    }
  }

  // Best-effort stat wrappers: errors dropped so metrics never fail selection.
  fn inc(&self, counter: EnvoyCounterId, n: u64) {
    // Todo we need to handle errors
    let result = self.envoy_config.increment_counter(counter, n);
  }

  fn inc_vec(&self, counter: EnvoyCounterVecId, label: &str, n: u64) {
    let _ = self
      .envoy_config
      .increment_counter_vec(counter, &[label], n);
  }

  fn gauge(&self, gauge: EnvoyGaugeId, v: u64) {
    let _ = self.envoy_config.set_gauge(gauge, v);
  }

  fn hist(&self, hist: EnvoyHistogramId, v: u64) {
    let _ = self.envoy_config.record_histogram_value(hist, v);
  }

  /// Emits one per-replica counter-vec map, pushing first-seen labels to
  /// `newly_seen` for later zero-seeding. Free fn so it can borrow `seen`
  /// while the caller holds the `pending` lock.
  fn drain_labeled(
    cfg: &dyn EnvoyLbConfig,
    counter: EnvoyCounterVecId,
    map: &mut HashMap<String, u64>,
    seen: &mut HashSet<String>,
    newly_seen: &mut Vec<String>,
  ) {
    for (replica, count) in map.drain() {
      let _ = cfg.increment_counter_vec(counter, &[&replica], count);
      if seen.insert(replica.clone()) {
        newly_seen.push(replica);
      }
    }
  }

  /// Emits metrics staged by the prober threads on the Envoy worker thread
  /// (see `PendingMetrics` for why they can't be emitted directly).
  pub fn drain_pending(&mut self) {
    // // A prober panic poisons the lock permanently; skipping would kill metrics
    // // The staged data is just counters with no invariant, so recover the guard
    // // and keep draining.
    // let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
    // let mut newly_seen: Vec<String> = Vec::new();
    // Self::drain_labeled(
    //   &*self.envoy_config,
    //   self.stats.probe.ok,
    //   &mut p.probes_ok,
    //   &mut self.seen_replicas,
    //   &mut newly_seen,
    // );
    // Self::drain_labeled(
    //   &*self.envoy_config,
    //   self.stats.probe.failed,
    //   &mut p.probes_failed,
    //   &mut self.seen_replicas,
    //   &mut newly_seen,
    // );
    // if p.probes_timeout > 0 {
    //   self.inc(self.stats.probe.timeout, p.probes_timeout);
    //   p.probes_timeout = 0;
    // }
    // if p.evict_oldest_from_push > 0 {
    //   self.inc(self.stats.evict.oldest, p.evict_oldest_from_push);
    //   p.evict_oldest_from_push = 0;
    // }
    // for v in p.probe_latency_us.drain(..) {
    //   self.hist(self.stats.probe.latency_us, v);
    // }
    // drop(p);

    // // Zero-seed new labels: Prometheus only exposes a label after its first
    // // increment, so a failure-free replica would render as `no data`.
    // for replica in newly_seen {
    //   self.inc_vec(self.stats.probe.ok, &replica, 0);
    //   self.inc_vec(self.stats.probe.failed, &replica, 0);
    // }
  }

  /// Records a uniform-random fallback selection.
  pub fn record_random_fallback(&self) {
    self.inc(self.stats.select.random_fallback, 1);
  }

  /// Records the end-to-end `choose_host` latency.
  pub fn record_choose_host_latency(&self, choose_host_latency_us: u64) {
    self.hist(
      self.stats.select.choose_host_latency_us,
      choose_host_latency_us,
    );
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{MockEnvoyLbConfig, abi};

  /// Records every stat name a mock method is asked to define, so the test can
  /// assert the exact set per type — guarding against typos and miscategorised
  /// stats that a prefix-only check would miss.
  type NameLog = Arc<Mutex<Vec<String>>>;

  fn sorted(log: &NameLog) -> Vec<String> {
    let mut v = log.lock().unwrap().clone();
    v.sort();
    v
  }

  #[test]
  fn register_defines_all_stats() {
    let mut cfg = MockEnvoyLbConfig::new();
    let (counters, counter_vecs, gauges, hists): (NameLog, NameLog, NameLog, NameLog) =
      Default::default();

    let log = Arc::clone(&counters);
    cfg
      .expect_define_counter()
      .times(1 ..)
      .returning(move |name| {
        log.lock().unwrap().push(name.to_string());
        Ok(EnvoyCounterId(0))
      });

    let log = Arc::clone(&counter_vecs);
    cfg
      .expect_define_counter_vec()
      .times(1 ..)
      .returning(move |name, labels| {
        assert_eq!(labels, &["replica"]);
        log.lock().unwrap().push(name.to_string());
        Ok(EnvoyCounterVecId(0))
      });

    let log = Arc::clone(&gauges);
    cfg
      .expect_define_gauge()
      .times(1 ..)
      .returning(move |name| {
        log.lock().unwrap().push(name.to_string());
        Ok(EnvoyGaugeId(0))
      });

    let log = Arc::clone(&hists);
    cfg
      .expect_define_histogram()
      .times(1 ..)
      .returning(move |name| {
        log.lock().unwrap().push(name.to_string());
        Ok(EnvoyHistogramId(0))
      });

    assert!(LbStats::register(&cfg).is_some());

    assert_eq!(
      sorted(&counters),
      [
        "prequal_lb_evict_expired",
        "prequal_lb_evict_oldest",
        "prequal_lb_evict_reuse_budget",
        "prequal_lb_evict_worst",
        "prequal_lb_probes_sent",
        "prequal_lb_probes_timeout",
        "prequal_lb_select_chose_cold",
        "prequal_lb_select_chose_hot",
        "prequal_lb_select_hcl",
        "prequal_lb_select_random_fallback",
      ]
    );
    assert_eq!(
      sorted(&counter_vecs),
      ["prequal_lb_probes_failed", "prequal_lb_probes_ok"]
    );
    assert_eq!(
      sorted(&gauges),
      [
        "prequal_lb_pool_cold_size",
        "prequal_lb_pool_hot_size",
        "prequal_lb_pool_size",
        "prequal_lb_rif_limit_current",
      ]
    );
    assert_eq!(
      sorted(&hists),
      [
        "prequal_lb_choose_host_latency_us",
        "prequal_lb_probe_latency_us"
      ]
    );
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
