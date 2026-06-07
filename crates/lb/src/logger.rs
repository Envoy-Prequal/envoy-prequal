use crate::probe_pool::Partition;
use envoy_proxy_dynamic_modules_rust_sdk::{
  EnvoyCounterId,
  EnvoyCounterVecId,
  EnvoyGaugeId,
  EnvoyHistogramId,
  EnvoyLbConfig,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

/// Semantic observability events emitted by the LB. The core logic (probe pool,
/// prober, `choose_host`) talks to this trait and stays free of Envoy stat
/// plumbing. Worker-thread methods emit directly; the `staged_*` methods are
/// called from the prober's tokio threads and only enqueue, because Envoy's
/// stat backends are worker-thread only (see [`EnvoyLogger`]/[`PendingMetrics`]).
pub trait Logger: Send + Sync {
  /// Probes actually dispatched this `choose_host` (post host-filter).
  fn probes_dispatched(&self, n: u64);
  /// Drain and emit metrics staged by the prober threads. Worker thread only.
  fn flush_pending(&self);
  /// An HCL selection from a pool of `hot + cold` probes; `rif_limit` is the
  /// current hot/cold RIF boundary.
  fn selected_hcl(&self, partition: Partition, hot: u64, cold: u64, rif_limit: u64);
  /// A uniform-random fallback selection (pool below the HCL threshold).
  fn selected_random_fallback(&self);
  fn evicted_oldest(&self, n: u32);
  fn evicted_worst(&self, n: u32);
  fn evicted_expired(&self, n: u32);
  fn evicted_reuse_budget(&self, n: u32);
  /// End of a `choose_host`: final pool size and end-to-end latency.
  fn query_complete(&self, pool_len: usize, latency_us: u64);
  /// Stage a successful probe (prober thread).
  fn staged_probe_ok(&self, replica_addr: &str, rtt_us: u64);
  /// Stage a failed/timed-out probe (prober thread).
  fn staged_probe_failed(&self, replica_addr: &str, timeout: bool);
  /// Stage a push-time FIFO eviction (prober thread).
  fn staged_push_eviction(&self);
}

/// No-op `Logger` for benches and unit tests that don't assert on metrics.
pub struct NopLogger;

impl Logger for NopLogger {
  fn probes_dispatched(&self, _n: u64) {}
  fn flush_pending(&self) {}
  fn selected_hcl(&self, _partition: Partition, _hot: u64, _cold: u64, _rif_limit: u64) {}
  fn selected_random_fallback(&self) {}
  fn evicted_oldest(&self, _n: u32) {}
  fn evicted_worst(&self, _n: u32) {}
  fn evicted_expired(&self, _n: u32) {}
  fn evicted_reuse_budget(&self, _n: u32) {}
  fn query_complete(&self, _pool_len: usize, _latency_us: u64) {}
  fn staged_probe_ok(&self, _replica_addr: &str, _rtt_us: u64) {}
  fn staged_probe_failed(&self, _replica_addr: &str, _timeout: bool) {}
  fn staged_push_eviction(&self) {}
}

/// Metric updates staged by the prober's tokio threads, drained and emitted by
/// the next `choose_host` on the Envoy worker. Envoy's stat backends are
/// worker-only: `*_vec` ops use an unlocked `std::vector` and histograms need
/// worker thread-local storage. Only push-time FIFO eviction crosses threads
/// here (`evict_oldest_from_push`); other evictions are emitted directly.
#[derive(Default)]
pub struct PendingMetrics {
  pub probes_ok: HashMap<String, u64>,
  pub probes_failed: HashMap<String, u64>,
  pub probes_timeout: u64,
  pub probe_latency_us: Vec<u64>,
  pub evict_oldest_from_push: u64,
}

pub type PendingMetricsHandle = Arc<Mutex<PendingMetrics>>;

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

/// Envoy stat handles for the Prequal LB, all namespaced `prequal_lb_*`.
pub struct LbStats {
  pub probe: ProbeStats,
  pub select: SelectStats,
  pub evict: EvictStats,
  pub pool: PoolStats,
}

impl LbStats {
  /// Defines every stat, bailing `None` on first error (emitting an undefined
  /// stat later panics, so never start partially instrumented).
  pub fn register(cfg: &dyn EnvoyLbConfig) -> Option<Arc<Self>> {
    // All stats share the `prequal_lb_` prefix; these closures fold it in along
    // with the `.ok()` so each field below reads as just its suffix.
    let counter = |suffix| cfg.define_counter(&format!("prequal_lb_{suffix}")).ok();
    let counter_vec = |suffix| {
      cfg
        .define_counter_vec(&format!("prequal_lb_{suffix}"), &["replica"])
        .ok()
    };
    let gauge = |suffix| cfg.define_gauge(&format!("prequal_lb_{suffix}")).ok();
    let histogram = |suffix| cfg.define_histogram(&format!("prequal_lb_{suffix}")).ok();

    Some(Arc::new(Self {
      probe: ProbeStats {
        sent: counter("probes_sent")?,
        timeout: counter("probes_timeout")?,
        ok: counter_vec("probes_ok")?,
        failed: counter_vec("probes_failed")?,
        latency_us: histogram("probe_latency_us")?,
      },
      select: SelectStats {
        hcl: counter("select_hcl")?,
        random_fallback: counter("select_random_fallback")?,
        chose_hot: counter("select_chose_hot")?,
        chose_cold: counter("select_chose_cold")?,
        choose_host_latency_us: histogram("choose_host_latency_us")?,
      },
      evict: EvictStats {
        oldest: counter("evict_oldest")?,
        worst: counter("evict_worst")?,
        expired: counter("evict_expired")?,
        reuse_budget: counter("evict_reuse_budget")?,
      },
      pool: PoolStats {
        size: gauge("pool_size")?,
        hot_size: gauge("pool_hot_size")?,
        cold_size: gauge("pool_cold_size")?,
        rif_limit_current: gauge("rif_limit_current")?,
      },
    }))
  }
}

/// Concrete [`Logger`] backed by native Envoy stats, all namespaced
/// `prequal_lb_*`. Per-`PrequalLoadBalancer` (per Envoy worker): owns the shared
/// stat handles + pending-metrics queue and a worker-local `seen_replicas` set
/// driving counter-vec label zero-seeding. `Arc`-shared with its prober so the
/// tokio threads can stage via the `staged_*` methods.
pub struct EnvoyLogger {
  cfg: Arc<dyn EnvoyLbConfig>,
  stats: Arc<LbStats>,
  pending: PendingMetricsHandle,
  seen_replicas: Mutex<HashSet<String>>,
}

impl EnvoyLogger {
  pub fn new(
    cfg: Arc<dyn EnvoyLbConfig>,
    stats: Arc<LbStats>,
    pending: PendingMetricsHandle,
  ) -> Self {
    Self {
      cfg,
      stats,
      pending,
      seen_replicas: Mutex::new(HashSet::new()),
    }
  }

  // Best-effort stat wrappers: errors dropped so metrics never fail selection.
  fn inc(&self, counter: EnvoyCounterId, n: u64) {
    let _ = self.cfg.increment_counter(counter, n);
  }

  fn inc_vec(&self, counter: EnvoyCounterVecId, label: &str, n: u64) {
    let _ = self.cfg.increment_counter_vec(counter, &[label], n);
  }

  fn gauge(&self, gauge: EnvoyGaugeId, v: u64) {
    let _ = self.cfg.set_gauge(gauge, v);
  }

  fn hist(&self, hist: EnvoyHistogramId, v: u64) {
    let _ = self.cfg.record_histogram_value(hist, v);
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
}

impl Logger for EnvoyLogger {
  fn probes_dispatched(&self, n: u64) {
    self.inc(self.stats.probe.sent, n);
  }

  fn flush_pending(&self) {
    // A prober panic poisons these locks permanently; skipping would kill
    // metrics. The staged data is just counters with no invariant, so recover
    // the guard and keep draining.
    let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
    let mut seen = self
      .seen_replicas
      .lock()
      .unwrap_or_else(PoisonError::into_inner);
    let mut newly_seen: Vec<String> = Vec::new();
    Self::drain_labeled(
      &*self.cfg,
      self.stats.probe.ok,
      &mut p.probes_ok,
      &mut seen,
      &mut newly_seen,
    );
    Self::drain_labeled(
      &*self.cfg,
      self.stats.probe.failed,
      &mut p.probes_failed,
      &mut seen,
      &mut newly_seen,
    );
    if p.probes_timeout > 0 {
      self.inc(self.stats.probe.timeout, p.probes_timeout);
      p.probes_timeout = 0;
    }
    if p.evict_oldest_from_push > 0 {
      self.inc(self.stats.evict.oldest, p.evict_oldest_from_push);
      p.evict_oldest_from_push = 0;
    }
    for v in p.probe_latency_us.drain(..) {
      self.hist(self.stats.probe.latency_us, v);
    }
    drop(seen);
    drop(p);

    // Zero-seed new labels: Prometheus only exposes a label after its first
    // increment, so a failure-free replica would render as `no data`.
    for replica in newly_seen {
      self.inc_vec(self.stats.probe.ok, &replica, 0);
      self.inc_vec(self.stats.probe.failed, &replica, 0);
    }
  }

  fn selected_hcl(&self, partition: Partition, hot: u64, cold: u64, rif_limit: u64) {
    self.gauge(self.stats.pool.hot_size, hot);
    self.gauge(self.stats.pool.cold_size, cold);
    self.gauge(self.stats.pool.rif_limit_current, rif_limit);
    self.inc(self.stats.select.hcl, 1);
    self.inc(
      match partition {
        Partition::Hot => self.stats.select.chose_hot,
        Partition::Cold => self.stats.select.chose_cold,
      },
      1,
    );
  }

  fn selected_random_fallback(&self) {
    self.gauge(self.stats.pool.hot_size, 0);
    self.gauge(self.stats.pool.cold_size, 0);
    self.gauge(self.stats.pool.rif_limit_current, 0);
    self.inc(self.stats.select.random_fallback, 1);
  }

  fn evicted_oldest(&self, n: u32) {
    if n > 0 {
      self.inc(self.stats.evict.oldest, n as u64);
    }
  }

  fn evicted_worst(&self, n: u32) {
    if n > 0 {
      self.inc(self.stats.evict.worst, n as u64);
    }
  }

  fn evicted_expired(&self, n: u32) {
    if n > 0 {
      self.inc(self.stats.evict.expired, n as u64);
    }
  }

  fn evicted_reuse_budget(&self, n: u32) {
    if n > 0 {
      self.inc(self.stats.evict.reuse_budget, n as u64);
    }
  }

  fn query_complete(&self, pool_len: usize, latency_us: u64) {
    self.gauge(self.stats.pool.size, pool_len as u64);
    self.hist(self.stats.select.choose_host_latency_us, latency_us);
  }

  fn staged_probe_ok(&self, replica_addr: &str, rtt_us: u64) {
    let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
    *p.probes_ok.entry(replica_addr.to_string()).or_insert(0) += 1;
    p.probe_latency_us.push(rtt_us);
  }

  fn staged_probe_failed(&self, replica_addr: &str, timeout: bool) {
    let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
    if timeout {
      p.probes_timeout += 1;
    }
    *p.probes_failed.entry(replica_addr.to_string()).or_insert(0) += 1;
  }

  fn staged_push_eviction(&self) {
    let mut p = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
    p.evict_oldest_from_push += 1;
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
