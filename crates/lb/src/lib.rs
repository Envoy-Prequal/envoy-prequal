#![allow(unpredictable_function_pointer_comparisons)]

mod config;
mod hcl;
mod metrics;
mod probe_pool;
mod prober;

use crate::config::PrequalLbConfig as LbConfig;
use crate::hcl::Partition;
use crate::metrics::{LbStats, PendingMetrics, PendingMetricsHandle};
use crate::prober::ProberState;
use envoy_proxy_dynamic_modules_rust_sdk::*;
use rand::RngExt;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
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
    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      probe_pool: self.probe_pool.clone(),
      prober_state: ProberState::new(),
      stats: self.stats.clone(),
      pending: self.pending.clone(),
      probe_rate: self.lb_config.effective_probe_rate(),
      seen_replicas: HashSet::new(),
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
}

impl PrequalLoadBalancer {
  // Drain prober-side metric updates: Envoy's stat_name_pool (touched by
  // every *_vec op) and ParentHistogramImpl::recordValue (needs worker TLS)
  // both segfault when called from the prober's tokio threads. Everything
  // emitted from the async path is staged in `pending` and replayed here on
  // the Envoy worker thread.
  fn drain_pending_metrics(&mut self) {
    // `pending` can only be poisoned if a prober task panicked while holding
    // the lock. The code inside that lock (integer increments, HashMap/Vec
    // ops) has no realistic panic source, so poison here implies a bug.
    // Either way, the Envoy worker must not crash — skip this drain cycle and
    // let the next choose_host call try again.
    let Ok(mut p) = self.pending.lock() else {
      return;
    };
    let mut newly_seen: Vec<String> = Vec::new();
    for (replica, count) in p.probes_ok.drain() {
      let _ = self
        .envoy_lb_config
        .increment_counter_vec(self.stats.probe.ok, &[&replica], count);
      if self.seen_replicas.insert(replica.clone()) {
        newly_seen.push(replica);
      }
    }
    for (replica, count) in p.probes_failed.drain() {
      let _ =
        self
          .envoy_lb_config
          .increment_counter_vec(self.stats.probe.failed, &[&replica], count);
      if self.seen_replicas.insert(replica.clone()) {
        newly_seen.push(replica);
      }
    }
    if p.probes_timeout > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.probe.timeout, p.probes_timeout);
      p.probes_timeout = 0;
    }
    if p.evict_oldest_from_push > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict.oldest, p.evict_oldest_from_push);
      p.evict_oldest_from_push = 0;
    }
    for v in p.probe_latency_us.drain(..) {
      let _ = self
        .envoy_lb_config
        .record_histogram_value(self.stats.probe.latency_us, v);
    }
    drop(p);

    // Seed newly-seen counter-vec labels with a zero-value increment. Without
    // this, Prometheus only learns about a label after the first non-zero
    // increment, so the Grafana panel renders `no data` for a replica that
    // has been healthy (i.e. no `probes_failed`) since startup.
    for replica in newly_seen {
      let _ = self
        .envoy_lb_config
        .increment_counter_vec(self.stats.probe.ok, &[&replica], 0);
      let _ = self
        .envoy_lb_config
        .increment_counter_vec(self.stats.probe.failed, &[&replica], 0);
    }
  }

  fn select_and_record(&self, pool: &mut probe_pool::ProbePool, healthy_host_count: usize) -> u32 {
    // Below 2 probes, HCL has nothing to compare; fall back to uniform random.
    let selection = if pool.len() >= 2 {
      pool.select_replica()
    } else {
      None
    };

    match selection {
      Some((_, partition)) => {
        self.record_pool_gauges(pool);
        let chose_counter = match partition {
          Partition::Hot => self.stats.select.chose_hot,
          Partition::Cold => self.stats.select.chose_cold,
        };
        let _ = self.envoy_lb_config.increment_counter(chose_counter, 1);
        let _ = self
          .envoy_lb_config
          .increment_counter(self.stats.select.hcl, 1);
      },
      None => {
        let _ = self.envoy_lb_config.set_gauge(self.stats.pool.hot_size, 0);
        let _ = self.envoy_lb_config.set_gauge(self.stats.pool.cold_size, 0);
        let _ = self
          .envoy_lb_config
          .set_gauge(self.stats.pool.rif_limit_current, 0);
        let _ = self
          .envoy_lb_config
          .increment_counter(self.stats.select.random_fallback, 1);
      },
    }

    match selection {
      Some((idx, _)) => idx,
      None => rand::rng().random_range(0 .. healthy_host_count) as u32,
    }
  }

  fn record_pool_gauges(&self, pool: &probe_pool::ProbePool) {
    let threshold = pool.rif_threshold();
    let (hot, cold) = match threshold {
      Some(t) => pool.iter().fold((0u64, 0u64), |(h, c), e| {
        if e.rif > t { (h + 1, c) } else { (h, c + 1) }
      }),
      None => (0, 0),
    };
    let _ = self
      .envoy_lb_config
      .set_gauge(self.stats.pool.hot_size, hot);
    let _ = self
      .envoy_lb_config
      .set_gauge(self.stats.pool.cold_size, cold);
    let _ = self.envoy_lb_config.set_gauge(
      self.stats.pool.rif_limit_current,
      threshold.unwrap_or(0) as u64,
    );
  }

  fn record_eviction_report(
    &self,
    report: &probe_pool::EvictReport,
    pool_len: usize,
    choose_host_latency_us: u64,
  ) {
    if report.oldest > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict.oldest, report.oldest as u64);
    }
    if report.worst > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict.worst, report.worst as u64);
    }
    if report.expired > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict.expired, report.expired as u64);
    }
    if report.reuse_budget > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict.reuse_budget, report.reuse_budget as u64);
    }
    let _ = self
      .envoy_lb_config
      .set_gauge(self.stats.pool.size, pool_len as u64);
    let _ = self.envoy_lb_config.record_histogram_value(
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
    let selected_index = self.select_and_record(&mut pool, healthy_host_count);
    let report = pool.on_query(Instant::now(), Some(selected_index));
    let pool_len = pool.len();
    drop(pool);

    self.record_eviction_report(
      &report,
      pool_len,
      t0.elapsed().as_micros().min(u64::MAX as u128) as u64,
    );

    Some(HostSelection::at_default_priority(selected_index))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::metrics::{EvictStats, PoolStats, ProbeStats, SelectStats};
  use crate::probe_pool::ProbeEntry;
  use envoy_proxy_dynamic_modules_rust_sdk::{MockEnvoyLbConfig, MockEnvoyLoadBalancer};
  use std::collections::HashMap;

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
    let mut pool = probe_pool::ProbePool::new(16, Duration::from_millis(100), 2.0, 0.0, 0.6);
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
    // q_rif = 0.6 → boundary index = floor(1 * 0.6) = 0 → threshold = sorted[0].rif = 10.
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
}
