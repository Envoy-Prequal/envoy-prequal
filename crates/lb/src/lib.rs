// allow dead code for now because of prober state, but it's not actually fully wired up yet
#![allow(unpredictable_function_pointer_comparisons, dead_code)]

mod hcl;
mod metrics;
mod probe_pool;
mod prober;

use crate::metrics::{LbStats, PendingMetrics, PendingMetricsHandle};
use crate::probe_pool::ProbeEntry;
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
  // TODO: load settings from config file

  let max_size: usize = 16; // The maximum number of entries to keep in the pool
  let max_age = Duration::from_millis(100); // How long a probe is considered fresh/valid
  let b_reuse: f32 = 2.0; // The reuse budget (how many times a probe can be used before eviction)
  let r_remove: f32 = 0.5; // The per-query algorithmic eviction pressure (remove worst/oldest probes)
  let probe_rate: f64 = 2.0; // The rate at which to send probes (probes per query)
  let q_rif: f32 = 0.6; // The RIF quantile threshold for Hot-Cold Latency

  let stats = LbStats::register(&*envoy_lb_config)?;

  Some(Box::new(PrequalLbConfig {
    envoy_lb_config,
    probe_pool: Arc::new(Mutex::new(probe_pool::ProbePool::new(
      max_size, max_age, b_reuse, r_remove, q_rif,
    ))),
    stats,
    pending: Arc::new(Mutex::new(PendingMetrics::default())),
    probe_rate,
    q_rif,
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct PrequalLbConfig {
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  probe_pool: Arc<Mutex<probe_pool::ProbePool>>,
  stats: Arc<LbStats>,
  pending: PendingMetricsHandle,
  probe_rate: f64,
  q_rif: f32,
}

impl LoadBalancerConfig for PrequalLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    Box::new(PrequalLoadBalancer {
      envoy_lb_config: self.envoy_lb_config.clone(),
      probe_pool: self.probe_pool.clone(),
      prober_state: ProberState::new(),
      stats: self.stats.clone(),
      pending: self.pending.clone(),
      probe_rate: self.probe_rate,
      q_rif: self.q_rif,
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
  q_rif: f32,
  seen_replicas: HashSet<String>,
}

impl PrequalLoadBalancer {
  // Drain prober-side metric updates: Envoy's stat_name_pool (touched by
  // every *_vec op) and ParentHistogramImpl::recordValue (needs worker TLS)
  // both segfault when called from the prober's tokio threads. Everything
  // emitted from the async path is staged in `pending` and replayed here on
  // the Envoy worker thread.
  fn drain_pending_metrics(&mut self) {
    let Ok(mut p) = self.pending.lock() else {
      return;
    };
    let mut newly_seen: Vec<String> = Vec::new();
    for (replica, count) in p.probes_ok.drain() {
      let _ = self
        .envoy_lb_config
        .increment_counter_vec(self.stats.probes_ok, &[&replica], count);
      if self.seen_replicas.insert(replica.clone()) {
        newly_seen.push(replica);
      }
    }
    for (replica, count) in p.probes_failed.drain() {
      let _ = self
        .envoy_lb_config
        .increment_counter_vec(self.stats.probes_failed, &[&replica], count);
      if self.seen_replicas.insert(replica.clone()) {
        newly_seen.push(replica);
      }
    }
    if p.probes_timeout > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.probes_timeout, p.probes_timeout);
      p.probes_timeout = 0;
    }
    if p.evict_oldest_from_push > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict_oldest, p.evict_oldest_from_push);
      p.evict_oldest_from_push = 0;
    }
    for v in p.probe_latency_us.drain(..) {
      let _ = self
        .envoy_lb_config
        .record_histogram_value(self.stats.probe_latency_us, v);
    }
    drop(p);
    for replica in newly_seen {
      let _ = self
        .envoy_lb_config
        .increment_counter_vec(self.stats.probes_ok, &[&replica], 0);
      let _ = self
        .envoy_lb_config
        .increment_counter_vec(self.stats.probes_failed, &[&replica], 0);
    }
  }

  fn select_and_record(
    &self,
    pool: &mut probe_pool::ProbePool,
    healthy_host_count: usize,
  ) -> u32 {
    let selection = if pool.len() >= 2 {
      pool.select_replica(self.q_rif)
    } else {
      None
    };

    match selection {
      Some(idx) => {
        // Recompute HCL partition + RIF threshold inline so we can surface them
        // as gauges and attribute the pick to hot/cold. Pool is ≤16 entries, so
        // the double pass is noise.
        let entries: Vec<ProbeEntry> = pool.iter().cloned().collect();
        let (hot, cold) = hcl::get_hot_cold(&entries, self.q_rif);
        let _ = self
          .envoy_lb_config
          .set_gauge(self.stats.pool_hot_size, hot.len() as u64);
        let _ = self
          .envoy_lb_config
          .set_gauge(self.stats.pool_cold_size, cold.len() as u64);

        let mut rifs: Vec<u32> = entries.iter().map(|e| e.rif).collect();
        rifs.sort_unstable();
        let boundary = ((rifs.len() - 1) as f32 * self.q_rif).floor() as usize;
        let _ = self
          .envoy_lb_config
          .set_gauge(self.stats.rif_limit_current, rifs[boundary] as u64);

        if hot.iter().any(|e| e.replica_idx == idx) {
          let _ = self
            .envoy_lb_config
            .increment_counter(self.stats.select_chose_hot, 1);
        } else if cold.iter().any(|e| e.replica_idx == idx) {
          let _ = self
            .envoy_lb_config
            .increment_counter(self.stats.select_chose_cold, 1);
        }
        let _ = self
          .envoy_lb_config
          .increment_counter(self.stats.select_hcl, 1);
        idx
      },
      None => {
        let _ = self
          .envoy_lb_config
          .set_gauge(self.stats.pool_hot_size, 0);
        let _ = self
          .envoy_lb_config
          .set_gauge(self.stats.pool_cold_size, 0);
        let _ = self
          .envoy_lb_config
          .set_gauge(self.stats.rif_limit_current, 0);
        let _ = self
          .envoy_lb_config
          .increment_counter(self.stats.select_random_fallback, 1);
        rand::rng().random_range(0 .. healthy_host_count) as u32
      },
    }
  }

  fn record_eviction_report(
    &self,
    report: &probe_pool::EvictReport,
    pool_len: usize,
    select_latency_us: u64,
  ) {
    if report.oldest > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict_oldest, report.oldest as u64);
    }
    if report.worst > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict_worst, report.worst as u64);
    }
    if report.expired > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict_expired, report.expired as u64);
    }
    if report.reuse_budget > 0 {
      let _ = self
        .envoy_lb_config
        .increment_counter(self.stats.evict_reuse_budget, report.reuse_budget as u64);
    }
    let _ = self
      .envoy_lb_config
      .set_gauge(self.stats.pool_size, pool_len as u64);
    let _ = self
      .envoy_lb_config
      .record_histogram_value(self.stats.select_latency_us, select_latency_us);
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
  use envoy_proxy_dynamic_modules_rust_sdk::{MockEnvoyLbConfig, MockEnvoyLoadBalancer};
  use std::collections::HashMap;

  fn dummy_stats() -> Arc<LbStats> {
    Arc::new(LbStats {
      probes_sent: EnvoyCounterId(1),
      probes_timeout: EnvoyCounterId(2),
      probes_ok: EnvoyCounterVecId(1),
      probes_failed: EnvoyCounterVecId(2),
      select_hcl: EnvoyCounterId(3),
      select_random_fallback: EnvoyCounterId(4),
      select_chose_hot: EnvoyCounterId(5),
      select_chose_cold: EnvoyCounterId(6),
      evict_oldest: EnvoyCounterId(7),
      evict_worst: EnvoyCounterId(8),
      evict_expired: EnvoyCounterId(9),
      evict_reuse_budget: EnvoyCounterId(10),
      pool_size: EnvoyGaugeId(1),
      pool_hot_size: EnvoyGaugeId(2),
      pool_cold_size: EnvoyGaugeId(3),
      rif_limit_current: EnvoyGaugeId(4),
      probe_latency_us: EnvoyHistogramId(1),
      select_latency_us: EnvoyHistogramId(2),
    })
  }

  fn build_lb(
    seed: Vec<ProbeEntry>,
  ) -> (
    PrequalLoadBalancer,
    Arc<Mutex<HashMap<usize, u64>>>,
    Arc<LbStats>,
  ) {
    let counters = Arc::new(Mutex::new(HashMap::<usize, u64>::new()));

    let mut cfg = MockEnvoyLbConfig::new();
    let counters_c = counters.clone();
    cfg
      .expect_increment_counter()
      .returning(move |id, v| {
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
      q_rif: 0.6,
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
      c.get(&stats.select_random_fallback.0).copied().unwrap_or(0),
      1
    );
    assert_eq!(c.get(&stats.select_hcl.0).copied().unwrap_or(0), 0);
  }

  #[test]
  fn choose_host_cold_pick_increments_chose_cold() {
    let t = Instant::now();
    let seed = vec![
      ProbeEntry::new(7, 10, Duration::from_millis(20), t),
      ProbeEntry::new(8, 20, Duration::from_millis(5), t),
    ];
    let (mut lb, counters, stats) = build_lb(seed);
    let envoy = envoy_lb(9);
    let pick = lb.choose_host(&envoy).expect("Some host");
    // threshold = sorted[0].rif = 10; replica 8 (rif=20) is hot, 7 is cold;
    // HCL picks cold-with-lowest-latency → replica 7.
    assert_eq!(pick.index, 7);
    let c = counters.lock().unwrap();
    assert_eq!(c.get(&stats.select_hcl.0).copied().unwrap_or(0), 1);
    assert_eq!(c.get(&stats.select_chose_cold.0).copied().unwrap_or(0), 1);
    assert_eq!(c.get(&stats.select_chose_hot.0).copied().unwrap_or(0), 0);
    assert_eq!(
      c.get(&stats.select_random_fallback.0).copied().unwrap_or(0),
      0
    );
  }
}
