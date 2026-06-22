use crate::probe_pool::HclClassification;
#[cfg(feature = "observability")]
use envoy_proxy_dynamic_modules_rust_sdk::abi::envoy_dynamic_module_type_metrics_result;
#[cfg(feature = "observability")]
use envoy_proxy_dynamic_modules_rust_sdk::{
  EnvoyCounterId,
  EnvoyCounterVecId,
  EnvoyGaugeId,
  EnvoyGaugeVecId,
  EnvoyHistogramId,
  EnvoyLbConfig,
  EnvoyLoadBalancer,
  envoy_log_warn,
};
#[cfg(feature = "observability")]
use std::sync::Arc;

/// Stats tracking the probe round-trip lifecycle.
#[cfg(feature = "observability")]
pub struct ProbeStats {
  pub sent: EnvoyCounterVecId,
  pub ok: EnvoyCounterVecId,
  pub failed: EnvoyCounterVecId,
  pub timeout: EnvoyCounterVecId,
  pub rtt_us: EnvoyHistogramId,
}

/// Stats tracking each `choose_host` decision.
#[cfg(feature = "observability")]
pub struct SelectStats {
  pub selected: EnvoyCounterVecId,
  pub hcl: EnvoyCounterId,
  pub hcl_hot: EnvoyCounterId,
  pub hcl_cold: EnvoyCounterId,
  pub random_fallback: EnvoyCounterId,
  pub choose_host_latency_us: EnvoyHistogramId,
}

/// Counters tracking each kind of probe-pool eviction.
#[cfg(feature = "observability")]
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
#[cfg(feature = "observability")]
pub struct PoolStats {
  pub size: EnvoyGaugeId,
  pub size_hot: EnvoyGaugeId,
  pub size_cold: EnvoyGaugeId,
  pub rif_threshold: EnvoyGaugeId,
}

/// Static label-only info gauges describing the active configuration. Lets
/// dashboards read tunables (e.g. derive the `q_rif` quantile a panel must
/// compare against) instead of hardcoding them and silently drifting.
#[cfg(feature = "observability")]
pub struct ConfigStats {
  pub q_rif: EnvoyGaugeVecId,
}

/// Envoy stat handles for the Prequal LB, all namespaced `prequal_lb_*`.
#[cfg(feature = "observability")]
pub struct LbStats {
  pub recovered_panics: EnvoyCounterId, // Can be refactored later to be part of something
  pub probe: ProbeStats,
  pub select: SelectStats,
  pub evict: EvictStats,
  pub pool: PoolStats,
  pub config: ConfigStats,
}

#[cfg(feature = "observability")]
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
    let gauge_vec = |suffix, labels: &[&str]| {
      envoy_config
        .define_gauge_vec(&format!("prequal_lb_{suffix}"), labels)
        .ok()
    };

    Some(Arc::new(Self {
      recovered_panics: counter("recovered_panics")?,
      probe: ProbeStats {
        sent: counter_vec("probes_sent")?,
        ok: counter_vec("probes_ok")?,
        failed: counter_vec("probes_failed")?,
        timeout: counter_vec("probes_timeout")?,
        rtt_us: histogram("probe_rtt_us")?,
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
        size_hot: gauge("pool_size_hot")?,
        size_cold: gauge("pool_size_cold")?,
        rif_threshold: gauge("rif_threshold")?,
      },
      config: ConfigStats {
        q_rif: gauge_vec("q_rif", &["q_rif"])?,
      },
    }))
  }

  /// Publishes the active configuration as label-only info gauges. Call once
  /// after `register`. Emits `prequal_lb_q_rif{q_rif="0.60"} 1` so a dashboard
  /// variable can read the configured quantile via `label_values` and feed it
  /// to PromQL's `quantile()` — keeping panels aligned with the running config.
  pub fn publish_config(&self, envoy_config: &dyn EnvoyLbConfig, q_rif: f32) {
    let label = format!("{q_rif:.2}");
    let result = envoy_config.set_gauge_vec(self.config.q_rif, &[&label], 1);
    handle_metric_result(result, self.config.q_rif.0, "gauge_vec");
  }
}

pub trait PoolRecorder {
  fn record_hcl_selection(&mut self, selected: u32, hcl_classification: HclClassification);
  fn record_oldest_eviction(&mut self, oldest_age: u64);
  fn record_worst_eviction(&mut self, hcl_classification: HclClassification);
  fn record_expired_eviction(&mut self, count: u64);
  fn record_used_eviction(&mut self);
  fn record_replica_removal_eviction(&mut self);
  fn record_partition(&mut self, pool_size: usize, boundary_index: usize, rif_threshold: u32);
  fn record_size(&mut self, pool_size: usize);
}

#[cfg(feature = "observability")]
fn handle_metric_result(
  result: Result<(), envoy_dynamic_module_type_metrics_result>,
  metric_id: usize,
  kind: &str,
) -> bool {
  match result
    .err()
    .unwrap_or(envoy_dynamic_module_type_metrics_result::Success)
  {
    envoy_dynamic_module_type_metrics_result::Success => true,
    envoy_dynamic_module_type_metrics_result::Frozen => {
      envoy_log_warn!("Cannot update {kind} {metric_id} because it is frozen");
      false
    },
    envoy_dynamic_module_type_metrics_result::MetricNotFound => {
      envoy_log_warn!("Cannot update {kind} {metric_id} because it was not found");
      false
    },
    envoy_dynamic_module_type_metrics_result::InvalidLabels => {
      envoy_log_warn!("Cannot update {kind} {metric_id} because of invalid labels");
      false
    },
  }
}

#[cfg(feature = "observability")]
fn inc(envoy_lb_config: &dyn EnvoyLbConfig, counter: EnvoyCounterId, n: &mut u64) {
  let result = envoy_lb_config.increment_counter(counter, *n);
  if handle_metric_result(result, counter.0, "counter") {
    *n = 0;
  }
}

#[cfg(feature = "observability")]
fn inc_vec(
  envoy_lb_config: &dyn EnvoyLbConfig,
  counter: EnvoyCounterVecId,
  label: &str,
  n: &mut u64,
) {
  let result = envoy_lb_config.increment_counter_vec(counter, &[label], *n);
  if handle_metric_result(result, counter.0, "counter_vec") {
    *n = 0;
  }
}

#[cfg(feature = "observability")]
fn gauge(envoy_lb_config: &dyn EnvoyLbConfig, gauge: EnvoyGaugeId, v: u64) {
  let result = envoy_lb_config.set_gauge(gauge, v);
  handle_metric_result(result, gauge.0, "gauge");
}

#[cfg(feature = "observability")]
fn hist(envoy_lb_config: &dyn EnvoyLbConfig, hist: EnvoyHistogramId, samples: &mut Vec<u64>) {
  samples.retain(|sample| {
    let result = envoy_lb_config.record_histogram_value(hist, *sample);
    !handle_metric_result(result, hist.0, "histogram")
  });
}

#[cfg(feature = "observability")]
#[derive(Default)]
pub struct Recorder {
  recovered_panics: u64,

  // Select stats
  pub selected: Vec<u64>, // Indexed by replica idx
  pub hcl: u64,
  pub hcl_hot: u64,
  pub hcl_cold: u64,
  pub random_fallback: u64,
  pub choose_host_latency_us: Vec<u64>, // Queue of recent latencies

  // Evict stats
  pub oldest: u64,
  pub oldest_age: u64,
  pub worst: u64,
  pub worst_hot: u64,
  pub worst_cold: u64,
  pub expired: u64,
  pub used: u64,
  pub replica_removal: u64,

  // Pool stats
  pub size: u64,
  pub size_hot: u64,
  pub size_cold: u64,
  pub rif_threshold: u64,
}

/// Probe-lifecycle metrics — the prober's recorder. Written on the prober's
/// tokio threads under its own mutex; flushed to the ABI at commit.
#[cfg(feature = "observability")]
#[derive(Default)]
pub struct ProbeRecorder {
  pub sent: Vec<u64>,    // Indexed by replica idx
  pub ok: Vec<u64>,      // Indexed by replica idx
  pub failed: Vec<u64>,  // Indexed by replica idx
  pub timeout: Vec<u64>, // Indexed by replica idx
  pub rtt_us: Vec<u64>,  // Queue of recent rtt's
}

#[cfg(feature = "observability")]
impl PoolRecorder for Recorder {
  fn record_hcl_selection(&mut self, selected: u32, hcl_classification: HclClassification) {
    self.hcl += 1;
    match hcl_classification {
      HclClassification::Hot => self.hcl_hot += 1,
      HclClassification::Cold => self.hcl_cold += 1,
    }

    if selected as usize >= self.selected.len() {
      self.resize_for_replica_count(selected as usize + 1);
    }
    self.selected[selected as usize] += 1;
  }

  fn record_oldest_eviction(&mut self, oldest_age: u64) {
    self.oldest += 1;
    self.oldest_age = oldest_age;
  }

  fn record_worst_eviction(&mut self, hcl_classification: HclClassification) {
    self.worst += 1;
    match hcl_classification {
      HclClassification::Hot => self.worst_hot += 1,
      HclClassification::Cold => self.worst_cold += 1,
    }
  }

  fn record_expired_eviction(&mut self, count: u64) {
    self.expired += count;
  }

  fn record_used_eviction(&mut self) {
    self.used += 1;
  }

  fn record_replica_removal_eviction(&mut self) {
    self.replica_removal += 1;
  }

  fn record_partition(&mut self, pool_size: usize, boundary_index: usize, rif_threshold: u32) {
    self.size = pool_size as u64;
    self.size_hot = (pool_size - boundary_index) as u64;
    self.size_cold = boundary_index as u64;
    self.rif_threshold = rif_threshold as u64;
  }

  fn record_size(&mut self, pool_size: usize) {
    self.size = pool_size as u64;
  }
}

#[cfg(feature = "observability")]
impl ProbeRecorder {
  fn resize_for_replica_count(&mut self, size: usize) {
    self.sent.resize(size, 0);
    self.ok.resize(size, 0);
    self.failed.resize(size, 0);
    self.timeout.resize(size, 0);
  }

  pub fn record_probe_sent(&mut self, replica: u32) {
    if replica as usize >= self.sent.len() {
      self.resize_for_replica_count(replica as usize + 1);
    }
    self.sent[replica as usize] += 1;
  }

  pub fn record_probe_ok(&mut self, replica: u32, rtt_us: u64) {
    if replica as usize >= self.ok.len() {
      self.resize_for_replica_count(replica as usize + 1);
    }
    self.ok[replica as usize] += 1;
    self.rtt_us.push(rtt_us);
  }

  pub fn record_probe_failed(&mut self, replica: u32) {
    if replica as usize >= self.failed.len() {
      self.resize_for_replica_count(replica as usize + 1);
    }
    self.failed[replica as usize] += 1;
  }

  pub fn record_probe_timeout(&mut self, replica: u32) {
    if replica as usize >= self.timeout.len() {
      self.resize_for_replica_count(replica as usize + 1);
    }
    self.timeout[replica as usize] += 1;
  }
}

#[cfg(feature = "observability")]
impl Recorder {
  pub fn new() -> Self {
    Self {
      recovered_panics: 0,

      // Select stats
      selected: Vec::new(),
      hcl: 0,
      hcl_hot: 0,
      hcl_cold: 0,
      random_fallback: 0,
      choose_host_latency_us: Vec::new(),

      // Evict stats
      oldest: 0,
      oldest_age: 0,
      worst: 0,
      worst_hot: 0,
      worst_cold: 0,
      expired: 0,
      used: 0,
      replica_removal: 0,

      // Pool stats
      size: 0,
      size_hot: 0,
      size_cold: 0,
      rif_threshold: 0,
    }
  }

  pub fn resize_for_replica_count(&mut self, size: usize) {
    self.selected.resize(size, 0);
  }

  pub fn record_recovery_from_panic(&mut self) {
    self.recovered_panics += 1;
  }

  /// Records a uniform-random fallback selection.
  pub fn record_random_fallback(&mut self, selected: u32) {
    self.random_fallback += 1;
    if selected as usize >= self.selected.len() {
      self.resize_for_replica_count(selected as usize + 1);
    }
    self.selected[selected as usize] += 1;
  }

  /// Records the end-to-end `choose_host` latency.
  pub fn record_choose_host_latency(&mut self, choose_host_latency_us: u64) {
    self.choose_host_latency_us.push(choose_host_latency_us);
  }

  pub fn commit_recorded(
    &mut self,
    envoy_lb: &dyn EnvoyLoadBalancer,
    cfg: &dyn EnvoyLbConfig,
    lb_stats: &Arc<LbStats>,
    probe: &mut ProbeRecorder,
  ) {
    let stat = lb_stats.as_ref();

    // Note these addresses might be wrong since the replica indices are not stable, and might've
    // rotated by now. However this is also how the pool operates, and fixing it costs too much
    // performance, so this is best-effort basis moment
    let addresses = (0 .. self.selected.len().max(probe.sent.len()))
      .map(|idx| {
        envoy_lb
          .get_healthy_host_address(0, idx)
          .unwrap_or_else(|| String::from("Unknown"))
      })
      .collect::<Vec<String>>();

    inc(cfg, stat.recovered_panics, &mut self.recovered_panics);

    // Probe stats
    for (idx, addr) in addresses.iter().enumerate().take(probe.sent.len()) {
      inc_vec(cfg, stat.probe.sent, addr, &mut probe.sent[idx]);
      inc_vec(cfg, stat.probe.ok, addr, &mut probe.ok[idx]);
      inc_vec(cfg, stat.probe.failed, addr, &mut probe.failed[idx]);
      inc_vec(cfg, stat.probe.timeout, addr, &mut probe.timeout[idx]);
    }
    hist(cfg, stat.probe.rtt_us, &mut probe.rtt_us);

    // Select stats
    for (idx, selected) in self.selected.iter_mut().enumerate() {
      inc_vec(cfg, stat.select.selected, &addresses[idx], selected);
    }
    inc(cfg, stat.select.hcl, &mut self.hcl);
    inc(cfg, stat.select.hcl_hot, &mut self.hcl_hot);
    inc(cfg, stat.select.hcl_cold, &mut self.hcl_cold);
    inc(cfg, stat.select.random_fallback, &mut self.random_fallback);
    hist(
      cfg,
      stat.select.choose_host_latency_us,
      &mut self.choose_host_latency_us,
    );

    // Evict stats
    inc(cfg, stat.evict.oldest, &mut self.oldest);
    gauge(cfg, stat.evict.oldest_age, self.oldest_age);
    inc(cfg, stat.evict.worst, &mut self.worst);
    inc(cfg, stat.evict.worst_hot, &mut self.worst_hot);
    inc(cfg, stat.evict.worst_cold, &mut self.worst_cold);
    inc(cfg, stat.evict.expired, &mut self.expired);
    inc(cfg, stat.evict.used, &mut self.used);
    inc(cfg, stat.evict.replica_removal, &mut self.replica_removal);

    // Pool stats
    gauge(cfg, stat.pool.size, self.size);
    gauge(cfg, stat.pool.size_hot, self.size_hot);
    gauge(cfg, stat.pool.size_cold, self.size_cold);
    gauge(cfg, stat.pool.rif_threshold, self.rif_threshold);
  }
}

#[cfg(all(test, feature = "observability"))]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{MockEnvoyLbConfig, MockEnvoyLoadBalancer, abi};
  use std::collections::HashMap;
  use std::sync::Mutex;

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
    let (counters, counter_vecs, gauges, gauge_vecs, hists): (
      NameLog,
      NameLog,
      NameLog,
      NameLog,
      NameLog,
    ) = Default::default();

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

    let log = Arc::clone(&gauge_vecs);
    cfg
      .expect_define_gauge_vec()
      .times(1 ..)
      .returning(move |name, labels| {
        assert_eq!(labels, &["q_rif"]);
        log.lock().unwrap().push(name.to_string());
        Ok(EnvoyGaugeVecId(0))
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
        "prequal_lb_evict_replica_removal",
        "prequal_lb_evict_used",
        "prequal_lb_evict_worst",
        "prequal_lb_evict_worst_cold",
        "prequal_lb_evict_worst_hot",
        "prequal_lb_recovered_panics",
        "prequal_lb_select_hcl",
        "prequal_lb_select_hcl_cold",
        "prequal_lb_select_hcl_hot",
        "prequal_lb_select_random_fallback",
      ]
    );
    assert_eq!(
      sorted(&counter_vecs),
      [
        "prequal_lb_probes_failed",
        "prequal_lb_probes_ok",
        "prequal_lb_probes_sent",
        "prequal_lb_probes_timeout",
        "prequal_lb_select_selected",
      ]
    );
    assert_eq!(
      sorted(&gauges),
      [
        "prequal_lb_evict_oldest_age",
        "prequal_lb_pool_size",
        "prequal_lb_pool_size_cold",
        "prequal_lb_pool_size_hot",
        "prequal_lb_rif_threshold"
      ]
    );
    assert_eq!(sorted(&gauge_vecs), ["prequal_lb_q_rif"]);
    assert_eq!(
      sorted(&hists),
      [
        "prequal_lb_choose_host_latency_us",
        "prequal_lb_probe_rtt_us"
      ]
    );
  }

  #[test]
  fn register_returns_none_on_error() {
    let mut cfg = MockEnvoyLbConfig::new();
    cfg
      .expect_define_counter()
      .times(1)
      .returning(|_| Err(abi::envoy_dynamic_module_type_metrics_result::Frozen));
    assert!(LbStats::register(&cfg).is_none());
  }

  #[derive(Debug, PartialEq, Eq, Clone)]
  enum RecordedCall {
    Inc(String, u64),
    IncVec(String, String, u64),
    SetGauge(String, u64),
    RecordHist(String, u64),
  }

  #[test]
  fn commit_recorded_success_resets_and_sends_metrics() {
    let mut cfg = MockEnvoyLbConfig::new();
    let mut envoy_lb = MockEnvoyLoadBalancer::new();

    let counter_names = Arc::new(Mutex::new(HashMap::<usize, String>::new()));
    let counter_vec_names = Arc::new(Mutex::new(HashMap::<usize, String>::new()));
    let gauge_names = Arc::new(Mutex::new(HashMap::<usize, String>::new()));
    let hist_names = Arc::new(Mutex::new(HashMap::<usize, String>::new()));

    let next_counter_id = Arc::new(Mutex::new(100));
    let next_counter_vec_id = Arc::new(Mutex::new(200));
    let next_gauge_id = Arc::new(Mutex::new(300));
    let next_hist_id = Arc::new(Mutex::new(400));

    {
      let names = Arc::clone(&counter_names);
      let id_gen = Arc::clone(&next_counter_id);
      cfg.expect_define_counter().returning(move |name| {
        let mut id = id_gen.lock().unwrap();
        let val = *id;
        names.lock().unwrap().insert(val, name.to_string());
        *id += 1;
        Ok(EnvoyCounterId(val))
      });

      let names = Arc::clone(&counter_vec_names);
      let id_gen = Arc::clone(&next_counter_vec_id);
      cfg
        .expect_define_counter_vec()
        .returning(move |name, _labels| {
          let mut id = id_gen.lock().unwrap();
          let val = *id;
          names.lock().unwrap().insert(val, name.to_string());
          *id += 1;
          Ok(EnvoyCounterVecId(val))
        });

      let names = Arc::clone(&gauge_names);
      let id_gen = Arc::clone(&next_gauge_id);
      cfg.expect_define_gauge().returning(move |name| {
        let mut id = id_gen.lock().unwrap();
        let val = *id;
        names.lock().unwrap().insert(val, name.to_string());
        *id += 1;
        Ok(EnvoyGaugeId(val))
      });

      let names = Arc::clone(&hist_names);
      let id_gen = Arc::clone(&next_hist_id);
      cfg.expect_define_histogram().returning(move |name| {
        let mut id = id_gen.lock().unwrap();
        let val = *id;
        names.lock().unwrap().insert(val, name.to_string());
        *id += 1;
        Ok(EnvoyHistogramId(val))
      });

      cfg
        .expect_define_gauge_vec()
        .returning(|_, _| Ok(EnvoyGaugeVecId(500)));
    }

    let lb_stats = LbStats::register(&cfg).unwrap();

    let calls = Arc::new(Mutex::new(Vec::<RecordedCall>::new()));

    {
      let names = Arc::clone(&counter_names);
      let log = Arc::clone(&calls);
      cfg.expect_increment_counter().returning(move |id, n| {
        let name = names.lock().unwrap().get(&id.0).cloned().unwrap();
        log.lock().unwrap().push(RecordedCall::Inc(name, n));
        Ok(())
      });

      let names = Arc::clone(&counter_vec_names);
      let log = Arc::clone(&calls);
      cfg
        .expect_increment_counter_vec()
        .returning(move |id, labels, n| {
          let name = names.lock().unwrap().get(&id.0).cloned().unwrap();
          let label = labels.first().cloned().unwrap_or("").to_string();
          log
            .lock()
            .unwrap()
            .push(RecordedCall::IncVec(name, label, n));
          Ok(())
        });

      let names = Arc::clone(&gauge_names);
      let log = Arc::clone(&calls);
      cfg.expect_set_gauge().returning(move |id, v| {
        let name = names.lock().unwrap().get(&id.0).cloned().unwrap();
        log.lock().unwrap().push(RecordedCall::SetGauge(name, v));
        Ok(())
      });

      let names = Arc::clone(&hist_names);
      let log = Arc::clone(&calls);
      cfg
        .expect_record_histogram_value()
        .returning(move |id, sample| {
          let name = names.lock().unwrap().get(&id.0).cloned().unwrap();
          log
            .lock()
            .unwrap()
            .push(RecordedCall::RecordHist(name, sample));
          Ok(())
        });
    }

    envoy_lb
      .expect_get_healthy_host_address()
      .returning(|_priority, index| match index {
        0 => Some("10.0.0.1:80".to_string()),
        1 => Some("10.0.0.2:80".to_string()),
        2 => Some("10.0.0.3:80".to_string()),
        3 => Some("10.0.0.4:80".to_string()),
        _ => None,
      });

    let mut recorder = Recorder::new();
    let mut probe_recorder = ProbeRecorder::default();

    // Populate data
    recorder.record_recovery_from_panic();

    recorder.record_hcl_selection(0, HclClassification::Hot);
    recorder.record_hcl_selection(1, HclClassification::Cold);

    // Call record_random_fallback and probe recording methods multiple times
    // to test both branches of the sizing check.
    recorder.record_random_fallback(1);
    recorder.record_random_fallback(1);
    // Also record replica index 4, which will fall back to "Unknown" because index 4 address
    // returns None.
    recorder.record_random_fallback(4);

    recorder.record_choose_host_latency(45);
    recorder.record_choose_host_latency(55);

    recorder.record_oldest_eviction(500);
    // Cover worst evictions for both Hot and Cold classifications
    recorder.record_worst_eviction(HclClassification::Hot);
    recorder.record_worst_eviction(HclClassification::Cold);

    recorder.record_expired_eviction(3);
    recorder.record_used_eviction();
    recorder.record_replica_removal_eviction();

    // Test record_size separate from partition
    recorder.record_size(8);
    assert_eq!(recorder.size, 8);

    recorder.record_partition(10, 4, 150);

    // Record probes multiple times to test both branches of "replica as usize >=
    // self.sent/ok/failed/timeout.len()"
    // 1. Sent
    probe_recorder.record_probe_sent(0); // triggers resize (size becomes 1)
    probe_recorder.record_probe_sent(0); // false branch

    // 2. Ok
    probe_recorder.record_probe_ok(1, 120); // triggers resize (size becomes 2)
    probe_recorder.record_probe_ok(1, 100); // false branch

    // 3. Failed
    probe_recorder.record_probe_failed(2); // triggers resize (size becomes 3)
    probe_recorder.record_probe_failed(2); // false branch

    // 4. Timeout
    probe_recorder.record_probe_timeout(3); // triggers resize (size becomes 4)
    probe_recorder.record_probe_timeout(3); // false branch

    // Commit
    recorder.commit_recorded(&envoy_lb, &cfg, &lb_stats, &mut probe_recorder);

    // Verify calls
    let actual_calls = calls.lock().unwrap().clone();
    let expected_calls = vec![
      RecordedCall::Inc("prequal_lb_recovered_panics".to_string(), 1),
      // Probe stats
      RecordedCall::IncVec(
        "prequal_lb_probes_sent".to_string(),
        "10.0.0.1:80".to_string(),
        2,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_ok".to_string(),
        "10.0.0.1:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_failed".to_string(),
        "10.0.0.1:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_timeout".to_string(),
        "10.0.0.1:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_sent".to_string(),
        "10.0.0.2:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_ok".to_string(),
        "10.0.0.2:80".to_string(),
        2,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_failed".to_string(),
        "10.0.0.2:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_timeout".to_string(),
        "10.0.0.2:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_sent".to_string(),
        "10.0.0.3:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_ok".to_string(),
        "10.0.0.3:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_failed".to_string(),
        "10.0.0.3:80".to_string(),
        2,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_timeout".to_string(),
        "10.0.0.3:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_sent".to_string(),
        "10.0.0.4:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_ok".to_string(),
        "10.0.0.4:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_failed".to_string(),
        "10.0.0.4:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_probes_timeout".to_string(),
        "10.0.0.4:80".to_string(),
        2,
      ),
      RecordedCall::RecordHist("prequal_lb_probe_rtt_us".to_string(), 120),
      RecordedCall::RecordHist("prequal_lb_probe_rtt_us".to_string(), 100),
      // Select stats (selected)
      RecordedCall::IncVec(
        "prequal_lb_select_selected".to_string(),
        "10.0.0.1:80".to_string(),
        1,
      ),
      RecordedCall::IncVec(
        "prequal_lb_select_selected".to_string(),
        "10.0.0.2:80".to_string(),
        3,
      ),
      RecordedCall::IncVec(
        "prequal_lb_select_selected".to_string(),
        "10.0.0.3:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_select_selected".to_string(),
        "10.0.0.4:80".to_string(),
        0,
      ),
      RecordedCall::IncVec(
        "prequal_lb_select_selected".to_string(),
        "Unknown".to_string(),
        1,
      ),
      RecordedCall::Inc("prequal_lb_select_hcl".to_string(), 2),
      RecordedCall::Inc("prequal_lb_select_hcl_hot".to_string(), 1),
      RecordedCall::Inc("prequal_lb_select_hcl_cold".to_string(), 1),
      RecordedCall::Inc("prequal_lb_select_random_fallback".to_string(), 3),
      RecordedCall::RecordHist("prequal_lb_choose_host_latency_us".to_string(), 45),
      RecordedCall::RecordHist("prequal_lb_choose_host_latency_us".to_string(), 55),
      // Evict stats
      RecordedCall::Inc("prequal_lb_evict_oldest".to_string(), 1),
      RecordedCall::SetGauge("prequal_lb_evict_oldest_age".to_string(), 500),
      RecordedCall::Inc("prequal_lb_evict_worst".to_string(), 2),
      RecordedCall::Inc("prequal_lb_evict_worst_hot".to_string(), 1),
      RecordedCall::Inc("prequal_lb_evict_worst_cold".to_string(), 1),
      RecordedCall::Inc("prequal_lb_evict_expired".to_string(), 3),
      RecordedCall::Inc("prequal_lb_evict_used".to_string(), 1),
      RecordedCall::Inc("prequal_lb_evict_replica_removal".to_string(), 1),
      // Pool stats
      RecordedCall::SetGauge("prequal_lb_pool_size".to_string(), 10),
      RecordedCall::SetGauge("prequal_lb_pool_size_hot".to_string(), 6),
      RecordedCall::SetGauge("prequal_lb_pool_size_cold".to_string(), 4),
      RecordedCall::SetGauge("prequal_lb_rif_threshold".to_string(), 150),
    ];

    assert_eq!(actual_calls, expected_calls);

    // Verify resets
    assert_eq!(recorder.recovered_panics, 0);
    assert_eq!(recorder.hcl, 0);
    assert_eq!(recorder.hcl_hot, 0);
    assert_eq!(recorder.hcl_cold, 0);
    assert_eq!(recorder.random_fallback, 0);
    assert!(recorder.choose_host_latency_us.is_empty());
    assert_eq!(recorder.oldest, 0);
    assert_eq!(recorder.worst, 0);
    assert_eq!(recorder.worst_hot, 0);
    assert_eq!(recorder.worst_cold, 0);
    assert_eq!(recorder.expired, 0);
    assert_eq!(recorder.used, 0);
    assert_eq!(recorder.replica_removal, 0);
    assert_eq!(recorder.selected, vec![0, 0, 0, 0, 0]);

    assert_eq!(probe_recorder.sent, vec![0, 0, 0, 0]);
    assert_eq!(probe_recorder.ok, vec![0, 0, 0, 0]);
    assert_eq!(probe_recorder.failed, vec![0, 0, 0, 0]);
    assert_eq!(probe_recorder.timeout, vec![0, 0, 0, 0]);
    assert!(probe_recorder.rtt_us.is_empty());
  }

  #[test]
  fn commit_recorded_keeps_metrics_on_failure() {
    let mut cfg = MockEnvoyLbConfig::new();
    let mut envoy_lb = MockEnvoyLoadBalancer::new();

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

    let lb_stats = LbStats::register(&cfg).unwrap();

    // Verify handling other error types like MetricNotFound and InvalidLabels
    cfg
      .expect_increment_counter()
      .returning(|_, _| Err(abi::envoy_dynamic_module_type_metrics_result::MetricNotFound));
    cfg
      .expect_increment_counter_vec()
      .returning(|_, _, _| Err(abi::envoy_dynamic_module_type_metrics_result::InvalidLabels));
    cfg
      .expect_set_gauge()
      .returning(|_, _| Err(abi::envoy_dynamic_module_type_metrics_result::Frozen));
    cfg
      .expect_record_histogram_value()
      .returning(|_, _| Err(abi::envoy_dynamic_module_type_metrics_result::Frozen));

    envoy_lb
      .expect_get_healthy_host_address()
      .returning(|_, _| Some("10.0.0.1:80".to_string()));

    let mut recorder = Recorder::new();
    let mut probe_recorder = ProbeRecorder::default();

    // Populate data
    recorder.record_recovery_from_panic();
    recorder.record_hcl_selection(0, HclClassification::Hot);
    recorder.record_choose_host_latency(45);
    probe_recorder.record_probe_sent(0);
    probe_recorder.record_probe_ok(0, 120);

    // Commit
    recorder.commit_recorded(&envoy_lb, &cfg, &lb_stats, &mut probe_recorder);

    // Verify nothing got reset because updates failed
    assert_eq!(recorder.recovered_panics, 1);
    assert_eq!(recorder.hcl, 1);
    assert_eq!(recorder.hcl_hot, 1);
    assert_eq!(recorder.choose_host_latency_us, vec![45]);
    assert_eq!(probe_recorder.sent, vec![1]);
    assert_eq!(probe_recorder.ok, vec![1]);
    assert_eq!(probe_recorder.rtt_us, vec![120]);
  }
}

/// Zero-cost stand-ins used when the `observability` feature is disabled. They
/// keep the recorder-threading signatures in `probe_pool`/`prober`/`lib`
/// identical to the instrumented build, so load-balancing decisions are byte
/// for byte the same while every metric call inlines away to nothing.
#[cfg(not(feature = "observability"))]
#[allow(dead_code)]
mod noop {
  use super::PoolRecorder;
  use crate::probe_pool::HclClassification;

  #[derive(Default)]
  pub struct Recorder;

  impl Recorder {
    pub fn new() -> Self {
      Recorder
    }
    pub fn record_recovery_from_panic(&mut self) {}
    pub fn record_random_fallback(&mut self, _selected: u32) {}
    pub fn record_choose_host_latency(&mut self, _choose_host_latency_us: u64) {}
    pub fn resize_for_replica_count(&mut self, _size: usize) {}
  }

  impl PoolRecorder for Recorder {
    fn record_hcl_selection(&mut self, _selected: u32, _hcl_classification: HclClassification) {}
    fn record_oldest_eviction(&mut self, _oldest_age: u64) {}
    fn record_worst_eviction(&mut self, _hcl_classification: HclClassification) {}
    fn record_expired_eviction(&mut self, _count: u64) {}
    fn record_used_eviction(&mut self) {}
    fn record_replica_removal_eviction(&mut self) {}
    fn record_partition(&mut self, _pool_size: usize, _boundary_index: usize, _rif_threshold: u32) {
    }
    fn record_size(&mut self, _pool_size: usize) {}
  }

  #[derive(Default)]
  pub struct ProbeRecorder;

  impl ProbeRecorder {
    pub fn record_probe_sent(&mut self, _replica: u32) {}
    pub fn record_probe_ok(&mut self, _replica: u32, _rtt_us: u64) {}
    pub fn record_probe_failed(&mut self, _replica: u32) {}
    pub fn record_probe_timeout(&mut self, _replica: u32) {}
  }
}

#[cfg(not(feature = "observability"))]
pub use noop::*;
