#![allow(unpredictable_function_pointer_comparisons)]

mod state;

use envoy_proxy_dynamic_modules_rust_sdk::*;
use std::time::Instant;

fn program_init() -> bool {
    true
}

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

struct ResponderFilter {
    rif: EnvoyGaugeId,
    probes: EnvoyCounterId,
    samples: EnvoyCounterId,
    probe_handle_us: EnvoyHistogramId,
    started: Option<Instant>,
    arrival_rif: u32,
    is_probe: bool,
}

impl<EHF: EnvoyHttpFilter> HttpFilter<EHF> for ResponderFilter {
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

        let t0 = Instant::now();
        let payload = state::probe_response();
        let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{\"rif\":0,\"latency_us\":0}".to_vec());

        envoy_filter.send_response(
            200,
            &[
                ("content-type", b"application/json"),
                ("cache-control", b"no-store"),
            ],
            Some(&body),
            None,
        );

        let handle_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
        let _ = envoy_filter.record_histogram_value(self.probe_handle_us, handle_us);
        let _ = envoy_filter.increment_counter(self.probes, 1);

        abi::envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    }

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
