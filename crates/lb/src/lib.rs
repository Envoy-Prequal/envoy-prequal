#![allow(unpredictable_function_pointer_comparisons)]

mod config;
mod hcl;
mod metrics;
mod probe_pool;
mod prober;
mod tracing;

use crate::config::PrequalLbConfig as LbConfig;
use crate::hcl::Partition;
use crate::metrics::{LbStats, PendingMetrics, PendingMetricsHandle};
use crate::prober::ProberState;
use crate::tracing::{DecisionAttrs, DecisionTracer};
use envoy_proxy_dynamic_modules_rust_sdk::*;
use rand::RngExt;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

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

  // Built once here (not in new_load_balancer, which runs per Envoy worker
  // thread → would spawn N exporters). Shared as an Arc into each worker LB.
  // `None` keeps tracing fully off; a failed exporter init degrades to off.
  let tracer = if lb_config.effective_tracing_enabled() {
    DecisionTracer::init().map(Arc::new)
  } else {
    None
  };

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
    tracer,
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
  /// `Some` only when tracing is enabled and the exporter initialized; cloned
  /// into each worker `PrequalLoadBalancer`. The cheap `is_some()` check is the
  /// kill-switch the hot path tests before any FFI work.
  tracer: Option<Arc<DecisionTracer>>,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      probe_pool: self.probe_pool.clone(),
      prober_state: ProberState::new(),
      stats: self.stats.clone(),
      pending: self.pending.clone(),
      probe_rate: self.lb_config.effective_probe_rate(),
      seen_replicas: HashSet::new(),
      tracer: self.tracer.clone(),
    })
  }
}

struct PrequalLoadBalancer {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
  prober_state: ProberState,
  stats: Arc<LbStats>,
  pending: PendingMetricsHandle,
  probe_rate: f64,
  seen_replicas: HashSet<String>,
  tracer: Option<Arc<DecisionTracer>>,
}

/// One `choose_host` outcome: the chosen Envoy host index plus the rule/class
/// that produced it, so the decision span and the Prometheus counters draw from
/// a single source of truth instead of duplicating the branch.
struct Decision {
  index: u32,
  rule: &'static str,
  class: Option<Partition>,
}

impl PrequalLoadBalancer {
  // Thin wrappers over the Envoy stat ops. Every emit is best-effort: the
  // `Result` is discarded so a metrics hiccup never fails host selection.
  fn inc(&self, counter: EnvoyCounterId, n: u64) {
    let _ = self.envoy_lb_config.increment_counter(counter, n);
  }

  fn inc_vec(&self, counter: EnvoyCounterVecId, label: &str, n: u64) {
    let _ = self
      .envoy_lb_config
      .increment_counter_vec(counter, &[label], n);
  }

  fn gauge(&self, gauge: EnvoyGaugeId, v: u64) {
    let _ = self.envoy_lb_config.set_gauge(gauge, v);
  }

  fn hist(&self, hist: EnvoyHistogramId, v: u64) {
    let _ = self.envoy_lb_config.record_histogram_value(hist, v);
  }

  /// Replays one per-replica counter-vec map onto Envoy, recording labels seen
  /// for the first time in `newly_seen` so they can be zero-seeded later. A
  /// free function rather than a method so it can borrow `seen` mutably while
  /// the caller still holds the `pending` lock.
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

  /// Replays metric updates staged by the prober threads onto the Envoy worker
  /// thread (see `PendingMetrics` for why they cannot be emitted directly).
  fn drain_pending_metrics(&mut self) {
    // Skip this cycle on a poisoned lock rather than crash the Envoy worker;
    // the next choose_host retries.
    let Ok(mut p) = self.pending.lock() else {
      return;
    };
    let cfg = &*self.envoy_lb_config;
    let mut newly_seen: Vec<String> = Vec::new();
    Self::drain_labeled(
      cfg,
      self.stats.probe.ok,
      &mut p.probes_ok,
      &mut self.seen_replicas,
      &mut newly_seen,
    );
    Self::drain_labeled(
      cfg,
      self.stats.probe.failed,
      &mut p.probes_failed,
      &mut self.seen_replicas,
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
    drop(p);

    // Zero-seed labels for newly-seen replicas: Prometheus only exposes a label
    // after its first increment, so without this a healthy replica (no
    // failures yet) renders as `no data` in Grafana.
    for replica in newly_seen {
      self.inc_vec(self.stats.probe.ok, &replica, 0);
      self.inc_vec(self.stats.probe.failed, &replica, 0);
    }
  }

  fn select_and_record(
    &self,
    pool: &mut probe_pool::ProbePool,
    healthy_host_count: usize,
  ) -> Decision {
    // Below 2 probes, HCL has nothing to compare; fall back to uniform random.
    let selection = if pool.len() >= 2 {
      pool.select_replica()
    } else {
      None
    };

    match selection {
      Some((idx, partition)) => {
        self.record_pool_gauges(pool);
        self.inc(self.stats.select.hcl, 1);
        self.inc(
          match partition {
            Partition::Hot => self.stats.select.chose_hot,
            Partition::Cold => self.stats.select.chose_cold,
          },
          1,
        );
        Decision {
          index: idx,
          rule: "hcl",
          class: Some(partition),
        }
      },
      None => {
        self.gauge(self.stats.pool.hot_size, 0);
        self.gauge(self.stats.pool.cold_size, 0);
        self.gauge(self.stats.pool.rif_limit_current, 0);
        self.inc(self.stats.select.random_fallback, 1);
        Decision {
          index: rand::rng().random_range(0 .. healthy_host_count) as u32,
          rule: "random_fallback",
          class: None,
        }
      },
    }
  }

  fn record_pool_gauges(&self, pool: &probe_pool::ProbePool) {
    let (hot, cold, rif_limit) = pool.partition_counts();
    self.gauge(self.stats.pool.hot_size, hot);
    self.gauge(self.stats.pool.cold_size, cold);
    self.gauge(self.stats.pool.rif_limit_current, rif_limit);
  }

  fn record_eviction_report(
    &self,
    report: &probe_pool::EvictReport,
    pool_len: usize,
    choose_host_latency_us: u64,
  ) {
    for (count, counter) in [
      (report.oldest, self.stats.evict.oldest),
      (report.worst, self.stats.evict.worst),
      (report.expired, self.stats.evict.expired),
      (report.reuse_budget, self.stats.evict.reuse_budget),
    ] {
      if count > 0 {
        self.inc(counter, count as u64);
      }
    }
    self.gauge(self.stats.pool.size, pool_len as u64);
    self.hist(
      self.stats.select.choose_host_latency_us,
      choose_host_latency_us,
    );
  }
}

impl LoadBalancer for PrequalLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    let t0 = Instant::now();

    let healthy_host_count = envoy_lb.get_healthy_hosts_count(0);
    if healthy_host_count == 0 {
      return None;
    }
    // Wall-clock span start, captured only when tracing is on — the `is_some()`
    // check is the kill-switch, so the off path takes no `SystemTime` syscall.
    let span_start = self.tracer.as_ref().map(|_| SystemTime::now());

    self.drain_pending_metrics();

    prober::send_probes(
      envoy_lb,
      &mut self.prober_state,
      self.probe_rate,
      healthy_host_count,
      &prober::ProberContext {
        probe_pool: self.probe_pool.clone(),
        envoy_lb_config: self.envoy_lb_config.clone(),
        stats: self.stats.clone(),
        pending: self.pending.clone(),
      },
    );

    let mut pool = self.probe_pool.lock().unwrap();
    let decision = self.select_and_record(&mut pool, healthy_host_count);
    // Snapshot decision-time pool state for the span BEFORE on_query mutates it
    // (mark_used bumps the chosen RIF and may evict). Only when tracing is on.
    let span_pool = span_start.map(|start| {
      let (hot, cold, rif_limit) = pool.partition_counts();
      let chosen = pool.entry_for(decision.index).map(|e| {
        (
          e.rif as u64,
          e.latency.as_micros().min(u64::MAX as u128) as u64,
        )
      });
      (start, hot, cold, rif_limit, pool.len() as u64, chosen)
    });
    let report = pool.on_query(Instant::now(), Some(decision.index));
    let pool_len = pool.len();
    drop(pool);

    let choose_host_latency_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
    self.record_eviction_report(&report, pool_len, choose_host_latency_us);

    if let (Some(tracer), Some((start, hot, cold, rif_limit, pool_size, chosen))) =
      (self.tracer.as_ref(), span_pool)
      && envoy_lb.has_context()
    {
      let attrs = DecisionAttrs {
        cluster: envoy_lb.get_cluster_name(),
        replica: envoy_lb.get_healthy_host_address(0, decision.index as usize),
        rule: decision.rule,
        class: decision.class.map(|p| match p {
          Partition::Hot => "hot",
          Partition::Cold => "cold",
        }),
        healthy_host_count: healthy_host_count as u64,
        pool_size,
        hot_size: hot,
        cold_size: cold,
        rif_limit_current: rif_limit,
        chosen_rif: chosen.map(|(rif, _)| rif),
        chosen_est_latency_us: chosen.map(|(_, lat)| lat),
        choose_host_latency_us,
      };
      let x_request_id = envoy_lb
        .context_get_downstream_header("x-request-id", 0)
        .map(|(v, _)| v);
      tracer.emit_decision_span(x_request_id.as_deref(), start, SystemTime::now(), &attrs);
    }

    Some(HostSelection::at_default_priority(decision.index))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::metrics::{EvictStats, PoolStats, ProbeStats, SelectStats};
  use crate::probe_pool::ProbeEntry;
  use envoy_proxy_dynamic_modules_rust_sdk::{MockEnvoyLbConfig, MockEnvoyLoadBalancer};

  fn dummy_stats() -> Arc<LbStats> {
    Arc::new(LbStats {
      probe: ProbeStats {
        sent: EnvoyCounterId(1),
        timeout: EnvoyCounterId(2),
        ok: EnvoyCounterVecId(1),
        failed: EnvoyCounterVecId(2),
        latency_us: EnvoyHistogramId(1),
      },
      select: SelectStats {
        hcl: EnvoyCounterId(3),
        random_fallback: EnvoyCounterId(4),
        chose_hot: EnvoyCounterId(5),
        chose_cold: EnvoyCounterId(6),
        choose_host_latency_us: EnvoyHistogramId(2),
      },
      evict: EvictStats {
        oldest: EnvoyCounterId(7),
        worst: EnvoyCounterId(8),
        expired: EnvoyCounterId(9),
        reuse_budget: EnvoyCounterId(10),
      },
      pool: PoolStats {
        size: EnvoyGaugeId(1),
        hot_size: EnvoyGaugeId(2),
        cold_size: EnvoyGaugeId(3),
        rif_limit_current: EnvoyGaugeId(4),
      },
    })
  }

  type BuildLbResult = (
    PrequalLoadBalancer,
    Arc<Mutex<HashMap<usize, u64>>>,
    Arc<LbStats>,
  );

  fn build_lb(seed: Vec<ProbeEntry>) -> BuildLbResult {
    let counters = Arc::new(Mutex::new(HashMap::<usize, u64>::new()));

    let mut cfg = MockEnvoyLbConfig::new();
    let counters_c = counters.clone();
    cfg.expect_increment_counter().returning(move |id, v| {
      *counters_c.lock().unwrap().entry(id.0).or_insert(0) += v;
      Ok(())
    });
    cfg
      .expect_increment_counter_vec()
      .returning(|_, _, _| Ok(()));
    cfg.expect_set_gauge().returning(|_, _| Ok(()));
    cfg.expect_record_histogram_value().returning(|_, _| Ok(()));

    let stats = dummy_stats();
    let mut pool = probe_pool::ProbePool::new(16, Duration::from_millis(100), 2.0, 0.0, 0.75);
    for e in seed {
      pool.push(e);
    }

    let lb = PrequalLoadBalancer {
      envoy_lb_config: Arc::new(cfg) as Arc<dyn EnvoyLbConfig>,
      probe_pool: Arc::new(Mutex::new(pool)),
      prober_state: ProberState::new(),
      stats: stats.clone(),
      pending: Arc::new(Mutex::new(PendingMetrics::default())),
      probe_rate: 2.0,
      seen_replicas: HashSet::new(),
      tracer: None,
    };
    (lb, counters, stats)
  }

  fn envoy_lb(healthy: usize) -> MockEnvoyLoadBalancer {
    let mut m = MockEnvoyLoadBalancer::new();
    m.expect_get_healthy_hosts_count()
      .returning(move |_| healthy);
    // Force probe dispatch to be a no-op: address lookup returns None so the
    // spawned async task has nothing to do and never touches the mock config
    // from another thread.
    m.expect_get_healthy_host_address().returning(|_, _| None);
    m
  }

  #[test]
  fn choose_host_no_healthy_returns_none() {
    let (mut lb, _counters, _stats) = build_lb(vec![]);
    let envoy = envoy_lb(0);
    assert!(lb.choose_host(&envoy).is_none());
  }

  #[test]
  fn choose_host_empty_pool_falls_back_random() {
    let (mut lb, counters, stats) = build_lb(vec![]);
    let envoy = envoy_lb(5);
    let pick = lb.choose_host(&envoy).expect("Some host");
    assert!(pick.index < 5);
    let c = counters.lock().unwrap();
    assert_eq!(
      c.get(&stats.select.random_fallback.0).copied().unwrap_or(0),
      1
    );
    assert_eq!(c.get(&stats.select.hcl.0).copied().unwrap_or(0), 0);
  }

  #[test]
  fn choose_host_cold_pick_increments_chose_cold() {
    let t = Instant::now();
    // q_rif = 0.75 → boundary index = floor(1 * 0.75) = 0 → threshold = sorted[0].rif = 10.
    // cold_low_lat has rif==threshold so it's cold; hot_high_rif has rif>threshold so it's hot.
    // HCL picks the cold probe with lowest latency → cold_low_lat (replica 7).
    let cold_low_lat = ProbeEntry::new(7, 10, Duration::from_millis(20), t);
    let hot_high_rif = ProbeEntry::new(8, 20, Duration::from_millis(5), t);
    let (mut lb, counters, stats) = build_lb(vec![cold_low_lat, hot_high_rif]);
    let envoy = envoy_lb(9);
    let pick = lb.choose_host(&envoy).expect("Some host");
    assert_eq!(pick.index, 7);
    let c = counters.lock().unwrap();
    assert_eq!(c.get(&stats.select.hcl.0).copied().unwrap_or(0), 1);
    assert_eq!(c.get(&stats.select.chose_cold.0).copied().unwrap_or(0), 1);
    assert_eq!(c.get(&stats.select.chose_hot.0).copied().unwrap_or(0), 0);
    assert_eq!(
      c.get(&stats.select.random_fallback.0).copied().unwrap_or(0),
      0
    );
  }

  #[test]
  fn select_and_record_reports_hcl_rule_and_class() {
    let t = Instant::now();
    let cold_low_lat = ProbeEntry::new(7, 10, Duration::from_millis(20), t);
    let hot_high_rif = ProbeEntry::new(8, 20, Duration::from_millis(5), t);
    let (lb, _c, _s) = build_lb(vec![cold_low_lat, hot_high_rif]);
    let mut pool = lb.probe_pool.lock().unwrap();
    let d = lb.select_and_record(&mut pool, 9);
    assert_eq!(d.index, 7);
    assert_eq!(d.rule, "hcl");
    assert_eq!(d.class, Some(Partition::Cold));
  }

  #[test]
  fn select_and_record_fallback_has_no_class() {
    let (lb, _c, _s) = build_lb(vec![]);
    let mut pool = lb.probe_pool.lock().unwrap();
    let d = lb.select_and_record(&mut pool, 5);
    assert!(d.index < 5);
    assert_eq!(d.rule, "random_fallback");
    assert_eq!(d.class, None);
  }
}
