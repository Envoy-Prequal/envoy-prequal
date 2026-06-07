use crate::probe_pool::Partition;

/// Semantic observability events emitted by the LB. The core logic (probe pool,
/// prober, `choose_host`) talks to this trait and stays free of Envoy stat
/// plumbing. Worker-thread methods emit directly; the `staged_*` methods are
/// called from the prober's tokio threads and only enqueue, because Envoy's
/// stat backends are worker-thread only (the concrete Envoy-backed logger lands
/// in a later commit).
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
