#![allow(unpredictable_function_pointer_comparisons)]

mod state;

use envoy_proxy_dynamic_modules_rust_sdk::*;
use std::time::Instant;

/// Called once at module load. No initialization needed beyond Envoy's own setup.
fn program_init() -> bool {
  true
}

/// Registers Envoy stats and returns the shared filter config.
///
/// Called once per filter-chain entry. Defines four stats:
/// - `prequal_responder_rif`: gauge tracking current requests in flight
/// - `prequal_responder_probes`: counter of probe requests handled
/// - `prequal_responder_samples`: counter of data requests that completed
/// - `prequal_responder_probe_handle_us`: histogram of probe handler latency
#[cfg_attr(not(feature = "observability"), allow(unused_variables))]
fn new_http_filter_config_fn<EC: EnvoyHttpFilterConfig, EHF: EnvoyHttpFilter>(
  envoy_filter_config: &mut EC,
  _name: &str,
  _config: &[u8],
) -> Option<Box<dyn HttpFilterConfig<EHF>>> {
  #[cfg(feature = "observability")]
  let config = {
    let rif = envoy_filter_config
      .define_gauge("prequal_responder_rif")
      .ok()?;
    let probes = envoy_filter_config
      .define_counter("prequal_responder_probes")
      .ok()?;
    let samples = envoy_filter_config
      .define_counter("prequal_responder_samples")
      .ok()?;
    let probe_handle_us = envoy_filter_config
      .define_histogram("prequal_responder_probe_handle_us")
      .ok()?;
    ResponderFilterConfig {
      rif,
      probes,
      samples,
      probe_handle_us,
    }
  };
  #[cfg(not(feature = "observability"))]
  let config = ResponderFilterConfig {};
  Some(Box::new(config))
}

declare_init_functions!(program_init, new_http_filter_config_fn);

/// Shared, per-filter-chain config holding Envoy stat handles.
struct ResponderFilterConfig {
  #[cfg(feature = "observability")]
  rif: EnvoyGaugeId,
  #[cfg(feature = "observability")]
  probes: EnvoyCounterId,
  #[cfg(feature = "observability")]
  samples: EnvoyCounterId,
  #[cfg(feature = "observability")]
  probe_handle_us: EnvoyHistogramId,
}

impl<EHF: EnvoyHttpFilter> HttpFilterConfig<EHF> for ResponderFilterConfig {
  fn new_http_filter(&self, _envoy: &mut EHF) -> Box<dyn HttpFilter<EHF>> {
    Box::new(ResponderFilter {
      #[cfg(feature = "observability")]
      rif: self.rif,
      #[cfg(feature = "observability")]
      probes: self.probes,
      #[cfg(feature = "observability")]
      samples: self.samples,
      #[cfg(feature = "observability")]
      probe_handle_us: self.probe_handle_us,
      started: None,
      arrival_rif: 0,
      is_probe: false,
    })
  }
}

/// Per-request filter state.
///
/// `started` is `Some` while a data request is in flight; `None` for probes or
/// before headers are received. `arrival_rif` records the in-flight count at
/// the moment the request arrived (passed to [`state::on_job_complete`]).
/// `is_probe` gates `on_stream_complete` so probe traffic is never counted as
/// a data sample.
struct ResponderFilter {
  #[cfg(feature = "observability")]
  rif: EnvoyGaugeId,
  #[cfg(feature = "observability")]
  probes: EnvoyCounterId,
  #[cfg(feature = "observability")]
  samples: EnvoyCounterId,
  #[cfg(feature = "observability")]
  probe_handle_us: EnvoyHistogramId,
  started: Option<Instant>,
  arrival_rif: u32,
  is_probe: bool,
}

impl Drop for ResponderFilter {
  fn drop(&mut self) {
    if self.started.take().is_some() {
      // Envoy destroyed the filter before on_stream_complete fired (reset,
      // timeout, etc.). Decrement RIF without recording a latency sample; the
      // RIF gauge will be corrected on the next completed request.
      state::on_job_abandon();
    }
  }
}

impl<EHF: EnvoyHttpFilter> HttpFilter<EHF> for ResponderFilter {
  /// Routes on the `:path` header.
  ///
  /// - `/probe` (GET): builds and sends a [`ProbePayload`] immediately, records probe metrics, and
  ///   returns `StopIteration` so Envoy short-circuits the upstream connection. Non-GET probes get
  ///   a 405.
  /// - All other paths: records arrival (incrementing RIF), snapshots the start time, and returns
  ///   `Continue` to proxy the request upstream.
  fn on_request_headers(
    &mut self,
    envoy_filter: &mut EHF,
    _end_of_stream: bool,
  ) -> abi::envoy_dynamic_module_type_on_http_filter_request_headers_status {
    let path_buf = envoy_filter.get_request_header_value(":path");
    let is_probe = path_buf
      .as_ref()
      .map(|b| b.as_slice() == b"/probe")
      .unwrap_or(false);

    if !is_probe {
      self.started = Some(Instant::now());
      self.arrival_rif = state::on_job_arrival();
      #[cfg(feature = "observability")]
      let _ = envoy_filter.set_gauge(self.rif, state::current_rif() as u64);
      return abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue;
    }

    self.is_probe = true;

    let method_ok = envoy_filter
      .get_request_header_value(":method")
      .map(|b| b.as_slice() == b"GET")
      .unwrap_or(false);
    if !method_ok {
      envoy_filter.send_response(
        405,
        &[("content-type", b"application/json")],
        Some(br#"{"error":"method"}"#),
        None,
      );
      return abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration;
    }

    #[cfg(feature = "observability")]
    let t0 = Instant::now();
    let payload = state::probe_response();
    let [(rif_name, rif_val), (lat_name, lat_val)] = payload.to_header_pairs();

    envoy_filter.send_response(
      200,
      &[
        ("cache-control", b"no-store"),
        (rif_name, rif_val.as_bytes()),
        (lat_name, lat_val.as_bytes()),
      ],
      None,
      None,
    );

    #[cfg(feature = "observability")]
    {
      let handle_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
      let _ = envoy_filter.record_histogram_value(self.probe_handle_us, handle_us);
      let _ = envoy_filter.increment_counter(self.probes, 1);
      let _ = envoy_filter.set_gauge(self.rif, state::current_rif() as u64);
    }

    abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
  }

  /// Called when the full request/response cycle finishes normally.
  ///
  /// For data requests, records a latency sample and updates the RIF gauge.
  /// No-ops for probes (`is_probe == true`) because probes bypass the upstream
  /// and are never registered with [`state::on_job_arrival`].
  #[cfg_attr(not(feature = "observability"), allow(unused_variables))]
  fn on_stream_complete(&mut self, envoy_filter: &mut EHF) {
    if self.is_probe {
      return;
    }
    if let Some(t0) = self.started.take() {
      state::on_job_complete(self.arrival_rif, t0);
      #[cfg(feature = "observability")]
      let _ = envoy_filter.increment_counter(self.samples, 1);
      #[cfg(feature = "observability")]
      let _ = envoy_filter.set_gauge(self.rif, state::current_rif() as u64);
    }
  }
}



#[cfg(all(test, feature = "observability"))]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyBuffer, MockEnvoyHttpFilter};
  use parking_lot::Mutex;
  use prequal_common::ProbePayload;
  use std::sync::OnceLock;
  // Tests that touch global `state` are serialized via `lock_tests()`.

  fn make_filter() -> ResponderFilter {
    ResponderFilter {
      rif: EnvoyGaugeId(1),
      probes: EnvoyCounterId(2),
      samples: EnvoyCounterId(3),
      probe_handle_us: EnvoyHistogramId(4),
      started: None,
      arrival_rif: 0,
      is_probe: false,
    }
  }

  #[cfg(test)]
  pub(crate) static TEST_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();

  #[cfg(test)]
  pub(crate) fn lock_tests() -> parking_lot::MutexGuard<'static, ()> {
    TEST_MUTEX.get_or_init(|| Mutex::new(())).lock()
  }

  #[test]
  fn probe_get_sends_payload() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    envoy
      .expect_get_request_header_value()
      .times(2)
      .returning(|key| match key {
        ":path" => Some(EnvoyBuffer::new(b"/probe")),
        ":method" => Some(EnvoyBuffer::new(b"GET")),
        _ => None,
      });
    envoy
      .expect_send_response()
      .times(1)
      .returning(|status, headers, body, _| {
        assert_eq!(status, 200);
        assert!(body.is_none());
        let get_from_header = |header_key| {
          headers
            .iter()
            .find(|(k, _)| *k == header_key)
            .map(|(_, v)| std::str::from_utf8(v).unwrap())
        };
        let payload = ProbePayload::from_header_values(
          get_from_header(prequal_common::HEADER_RIF),
          get_from_header(prequal_common::HEADER_LATENCY_US),
        );
        assert!(payload.is_some(), "valid probe payload headers");
      });
    envoy
      .expect_record_histogram_value()
      .times(1)
      .returning(|_, _| Ok(()));
    envoy
      .expect_increment_counter()
      .times(1)
      .returning(|_, _| Ok(()));
    envoy.expect_set_gauge().times(1).returning(|_, _| Ok(()));

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    );
    assert!(filter.is_probe);
  }

  #[test]
  fn probe_wrong_method_returns_405() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    envoy
      .expect_get_request_header_value()
      .times(2)
      .returning(|key| match key {
        ":path" => Some(EnvoyBuffer::new(b"/probe")),
        ":method" => Some(EnvoyBuffer::new(b"POST")),
        _ => None,
      });
    envoy
      .expect_send_response()
      .times(1)
      .returning(|status, _headers, body, _| {
        assert_eq!(status, 405);
        assert!(body.is_some());
      });
    envoy.expect_record_histogram_value().times(0);
    envoy.expect_increment_counter().times(0);

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    );
    assert!(filter.is_probe);
  }

  #[test]
  fn on_stream_complete_records_sample_and_metrics() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    envoy
      .expect_get_request_header_value()
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"/data")));
    envoy.expect_set_gauge().times(2).returning(|_, _| Ok(()));
    envoy
      .expect_increment_counter()
      .times(1)
      .returning(|_, _| Ok(()));

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    filter.on_stream_complete(&mut envoy);
    assert!(filter.started.is_none());
  }

  #[test]
  fn drop_abandons_active_request() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();
    state::on_job_arrival();

    let mut filter = make_filter();
    filter.started = Some(Instant::now());
    drop(filter);

    assert_eq!(state::current_rif(), 0);
  }

  #[test]
  fn drop_noop_when_not_started() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();
    state::on_job_arrival();

    let filter = make_filter();
    drop(filter);

    assert_eq!(state::current_rif(), 1);
    state::on_job_abandon();
    assert_eq!(state::current_rif(), 0);
  }

  #[test]
  fn on_stream_complete_noops_for_probe() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    // Make this a probe (path == /probe, method == GET).
    envoy
      .expect_get_request_header_value()
      .times(2)
      .returning(|key| match key {
        ":path" => Some(EnvoyBuffer::new(b"/probe")),
        ":method" => Some(EnvoyBuffer::new(b"GET")),
        _ => None,
      });
    envoy
      .expect_send_response()
      .times(1)
      .returning(|_, _, _, _| ());
    envoy
      .expect_record_histogram_value()
      .times(1)
      .returning(|_, _| Ok(()));
    envoy
      .expect_increment_counter()
      .times(1)
      .returning(|_, _| Ok(()));
    envoy.expect_set_gauge().times(1).returning(|_, _| Ok(()));

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    );
    assert!(filter.is_probe);

    // on_stream_complete should be a no-op for probes and must not panic
    // or call any metric helpers. We set expectations of zero calls for the
    // metrics to ensure no additional interactions occur.
    let mut envoy2 = MockEnvoyHttpFilter::default();
    envoy2.expect_increment_counter().times(0);
    envoy2.expect_set_gauge().times(0);
    filter.on_stream_complete(&mut envoy2);
  }

  #[test]
  fn missing_path_is_treated_as_data_request() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    // No :path header -> treated as non-probe data request.
    envoy
      .expect_get_request_header_value()
      .times(1)
      .returning(|_| None);
    envoy.expect_set_gauge().times(2).returning(|_, _| Ok(()));
    envoy
      .expect_increment_counter()
      .times(1)
      .returning(|_, _| Ok(()));

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    filter.on_stream_complete(&mut envoy);
    assert!(filter.started.is_none());
  }

  #[test]
  fn program_init_returns_true() {
    // program_init is called at module load and should always return true.
    assert!(program_init());
  }

  #[test]
  fn probe_with_missing_method_returns_405() {
    let _guard = lock_tests();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    // /probe request but no :method header -> defaults to false -> 405
    envoy
      .expect_get_request_header_value()
      .times(2)
      .returning(|key| match key {
        ":path" => Some(EnvoyBuffer::new(b"/probe")),
        _ => None,
      });
    envoy
      .expect_send_response()
      .times(1)
      .returning(|status, _headers, body, _| {
        assert_eq!(status, 405);
        assert!(body.is_some());
      });
    envoy.expect_record_histogram_value().times(0);
    envoy.expect_increment_counter().times(0);

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    );
  }



  #[test]
  fn responder_filter_config_new_http_filter_inherent_path() {
    // Construct ResponderFilterConfig directly and exercise the trait impl's
    // new_http_filter path without going through Envoy config plumbing.
    let cfg = ResponderFilterConfig {
      rif: EnvoyGaugeId(1),
      probes: EnvoyCounterId(2),
      samples: EnvoyCounterId(3),
      probe_handle_us: EnvoyHistogramId(4),
    };

    let mut envoy = envoy_proxy_dynamic_modules_rust_sdk::MockEnvoyHttpFilter::default();
    // Call the trait method explicitly for the mock Envoy filter type.
    let mut filter =
      <ResponderFilterConfig as envoy_proxy_dynamic_modules_rust_sdk::HttpFilterConfig<
        envoy_proxy_dynamic_modules_rust_sdk::MockEnvoyHttpFilter,
      >>::new_http_filter(&cfg, &mut envoy);

    // Missing :path -> treated as data request -> Continue
    envoy
      .expect_get_request_header_value()
      .times(1)
      .returning(|_| None);
    // The filter increments the RIF and updates the gauge on arrival.
    envoy.expect_set_gauge().times(1).returning(|_, _| Ok(()));

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
  }
}
