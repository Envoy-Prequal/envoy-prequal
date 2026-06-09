#![allow(unpredictable_function_pointer_comparisons)]

mod state;

use envoy_proxy_dynamic_modules_rust_sdk::*;
use std::time::Instant;

/// A length-prefixed gRPC frame carrying a `HealthCheckResponse { status: SERVING }`.
///
/// Layout: `[compression flag = 0][4-byte big-endian length = 2][protobuf]`, where the
/// protobuf is `0x08 0x01` (field 1, varint `ServingStatus::SERVING = 1`). The prober
/// ignores this body and reads load from the `load` header, but a well-formed frame keeps
/// the response a valid gRPC reply.
const GRPC_SERVING_FRAME: [u8; 7] = [0x00, 0x00, 0x00, 0x00, 0x02, 0x08, 0x01];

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
fn new_http_filter_config_fn<EC: EnvoyHttpFilterConfig, EHF: EnvoyHttpFilter>(
  envoy_filter_config: &mut EC,
  _name: &str,
  _config: &[u8],
) -> Option<Box<dyn HttpFilterConfig<EHF>>> {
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
  Some(Box::new(ResponderFilterConfig {
    rif,
    probes,
    samples,
    probe_handle_us,
  }))
}

declare_init_functions!(program_init, new_http_filter_config_fn);

/// Shared, per-filter-chain config holding Envoy stat handles.
struct ResponderFilterConfig {
  rif: EnvoyGaugeId,
  probes: EnvoyCounterId,
  samples: EnvoyCounterId,
  probe_handle_us: EnvoyHistogramId,
}

impl<EHF: EnvoyHttpFilter> HttpFilterConfig<EHF> for ResponderFilterConfig {
  fn new_http_filter(&self, _envoy: &mut EHF) -> Box<dyn HttpFilter<EHF>> {
    Box::new(ResponderFilter {
      rif: self.rif,
      probes: self.probes,
      samples: self.samples,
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
  rif: EnvoyGaugeId,
  probes: EnvoyCounterId,
  samples: EnvoyCounterId,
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
  /// - `/grpc.health.v1.Health/Check` (POST): answers the gRPC health-check probe, repurposed to
  ///   carry load. Emits a canonical gRPC response — initial headers with the `load` metadata
  ///   (`q=<rif>,l=<latency_us>`), a `HealthCheckResponse{SERVING}` frame, and a `grpc-status: 0`
  ///   trailer — then records probe metrics and returns `StopIteration` so Envoy short-circuits the
  ///   upstream connection. Non-POST probes get a gRPC `UNIMPLEMENTED` (status 12).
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
      .map(|b| b.as_slice() == b"/grpc.health.v1.Health/Check")
      .unwrap_or(false);

    if !is_probe {
      self.started = Some(Instant::now());
      self.arrival_rif = state::on_job_arrival();
      let _ = envoy_filter.set_gauge(self.rif, state::current_rif() as u64);
      return abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue;
    }

    self.is_probe = true;

    // gRPC unary calls are always POST. Reject anything else with the gRPC
    // UNIMPLEMENTED status (12) in a trailers-only response.
    let method_ok = envoy_filter
      .get_request_header_value(":method")
      .map(|b| b.as_slice() == b"POST")
      .unwrap_or(false);
    if !method_ok {
      envoy_filter.send_response_headers(
        &[
          (":status", b"200"),
          ("content-type", b"application/grpc"),
          ("grpc-status", b"12"),
        ],
        true,
      );
      return abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration;
    }

    let t0 = Instant::now();
    let payload = state::probe_response();
    let load = payload.to_load_header();

    // Load travels in the initial headers (the prober reads it there); the body
    // is a well-formed but otherwise ignored HealthCheckResponse, and the gRPC
    // status rides the closing trailer.
    envoy_filter.send_response_headers(
      &[
        (":status", b"200"),
        ("content-type", b"application/grpc"),
        ("load", load.as_bytes()),
      ],
      false,
    );
    envoy_filter.send_response_data(&GRPC_SERVING_FRAME, false);
    envoy_filter.send_response_trailers(&[("grpc-status", b"0")]);

    let handle_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
    let _ = envoy_filter.record_histogram_value(self.probe_handle_us, handle_us);
    let _ = envoy_filter.increment_counter(self.probes, 1);

    abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
  }

  /// Called when the full request/response cycle finishes normally.
  ///
  /// For data requests, records a latency sample and updates the RIF gauge.
  /// No-ops for probes (`is_probe == true`) because probes bypass the upstream
  /// and are never registered with [`state::on_job_arrival`].
  fn on_stream_complete(&mut self, envoy_filter: &mut EHF) {
    if self.is_probe {
      return;
    }
    if let Some(t0) = self.started.take() {
      state::on_job_complete(self.arrival_rif, t0);
      let _ = envoy_filter.increment_counter(self.samples, 1);
      let _ = envoy_filter.set_gauge(self.rif, state::current_rif() as u64);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyBuffer, MockEnvoyHttpFilter};
  use prequal_common::parse_load_header;
  use std::sync::Mutex;

  static TEST_LOCK: Mutex<()> = Mutex::new(());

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

  #[test]
  fn probe_post_sends_grpc_load_response() {
    let _guard = TEST_LOCK.lock().unwrap();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    envoy
      .expect_get_request_header_value()
      .times(2)
      .returning(|key| match key {
        ":path" => Some(EnvoyBuffer::new(b"/grpc.health.v1.Health/Check")),
        ":method" => Some(EnvoyBuffer::new(b"POST")),
        _ => None,
      });
    envoy
      .expect_send_response_headers()
      .times(1)
      .returning(|headers, end_stream| {
        assert!(!end_stream, "headers should not end the stream");
        assert!(
          headers
            .iter()
            .any(|(k, v)| *k == "content-type" && v == b"application/grpc")
        );
        let load = headers
          .iter()
          .find_map(|(k, v)| (*k == "load").then_some(*v))
          .expect("load header");
        let load = std::str::from_utf8(load).expect("utf8 load");
        parse_load_header(load).expect("parseable load header");
      });
    envoy
      .expect_send_response_data()
      .times(1)
      .returning(|_, end_stream| assert!(!end_stream));
    envoy
      .expect_send_response_trailers()
      .times(1)
      .returning(|trailers| {
        assert!(
          trailers
            .iter()
            .any(|(k, v)| *k == "grpc-status" && v == b"0")
        );
      });
    envoy
      .expect_record_histogram_value()
      .times(1)
      .returning(|_, _| Ok(()));
    envoy
      .expect_increment_counter()
      .times(1)
      .returning(|_, _| Ok(()));

    let status = filter.on_request_headers(&mut envoy, false);
    assert_eq!(
      status,
      abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    );
    assert!(filter.is_probe);
  }

  #[test]
  fn probe_wrong_method_returns_unimplemented() {
    let _guard = TEST_LOCK.lock().unwrap();
    state::reset_rif_for_tests();

    let mut filter = make_filter();
    let mut envoy = MockEnvoyHttpFilter::default();

    envoy
      .expect_get_request_header_value()
      .times(2)
      .returning(|key| match key {
        ":path" => Some(EnvoyBuffer::new(b"/grpc.health.v1.Health/Check")),
        ":method" => Some(EnvoyBuffer::new(b"GET")),
        _ => None,
      });
    envoy
      .expect_send_response_headers()
      .times(1)
      .returning(|headers, end_stream| {
        assert!(end_stream, "error reply is trailers-only");
        assert!(
          headers
            .iter()
            .any(|(k, v)| *k == "grpc-status" && v == b"12")
        );
      });
    envoy.expect_send_response_data().times(0);
    envoy.expect_send_response_trailers().times(0);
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
    let _guard = TEST_LOCK.lock().unwrap();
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
    let _guard = TEST_LOCK.lock().unwrap();
    state::reset_rif_for_tests();
    state::on_job_arrival();

    let mut filter = make_filter();
    filter.started = Some(Instant::now());
    drop(filter);

    assert_eq!(state::current_rif(), 0);
  }

  #[test]
  fn drop_noop_when_not_started() {
    let _guard = TEST_LOCK.lock().unwrap();
    state::reset_rif_for_tests();
    state::on_job_arrival();

    let filter = make_filter();
    drop(filter);

    assert_eq!(state::current_rif(), 1);
    state::on_job_abandon();
    assert_eq!(state::current_rif(), 0);
  }
}
