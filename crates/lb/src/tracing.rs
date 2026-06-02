//! Off-hot-path OTLP export of the `prequal.choose_host` decision span.
//!
//! The LB cannot natively join Envoy's trace: the load-balancer SDK exposes no
//! span access, and Envoy injects `traceparent` only on the upstream leg, so it
//! is not in the downstream headers `choose_host` can read. We therefore export
//! an independent span and correlate it to Envoy's trace by `x-request-id` (which
//! both carry). Export is backgrounded by a thread-based `BatchSpanProcessor`
//! over OTLP/HTTP with a blocking reqwest client, so no tokio runtime is needed
//! on the export path and span creation in `choose_host` stays cheap.

use opentelemetry::KeyValue;
use opentelemetry::trace::{Span, SpanKind, Tracer, TracerProvider as _};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use std::time::SystemTime;

/// Owns the OTLP exporter + tracer provider. Built once (in `new_lb_config`) and
/// shared as an `Arc` across worker load balancers, mirroring `stats`/`pending`.
pub struct DecisionTracer {
  provider: SdkTracerProvider,
}

/// Attributes of one `choose_host` decision. RIF / est-latency are `Option`
/// because the random-fallback path picks without a pool entry (no probe data).
pub struct DecisionAttrs {
  pub cluster: String,
  pub replica: Option<String>,
  pub rule: &'static str,
  pub class: Option<&'static str>,
  pub healthy_host_count: u64,
  pub pool_size: u64,
  pub hot_size: u64,
  pub cold_size: u64,
  pub rif_limit_current: u64,
  pub chosen_rif: Option<u64>,
  pub chosen_est_latency_us: Option<u64>,
  pub choose_host_latency_us: u64,
}

impl DecisionTracer {
  /// Build the OTLP/HTTP exporter + provider. Returns `None` (tracing simply
  /// stays off) if the exporter cannot be constructed, never panics.
  pub fn init() -> Option<Self> {
    let base = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
      .unwrap_or_else(|_| "http://otel-collector:4318".to_string());
    let endpoint = format!("{}/v1/traces", base.trim_end_matches('/'));

    let exporter = opentelemetry_otlp::SpanExporter::builder()
      .with_http()
      .with_endpoint(endpoint)
      .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
      .build()
      .map_err(|e| eprintln!("prequal-lb: OTLP exporter init failed ({e}); tracing disabled"))
      .ok()?;

    let provider = SdkTracerProvider::builder()
      .with_batch_exporter(exporter)
      .with_resource(Resource::builder().with_service_name("prequal-lb").build())
      .build();

    Some(Self { provider })
  }

  /// Emit one `prequal.choose_host` span. Independent (root) span; correlate to
  /// Envoy's trace via the `x_request_id` attribute. Export is backgrounded.
  pub fn emit_decision_span(
    &self,
    x_request_id: Option<&str>,
    start: SystemTime,
    end: SystemTime,
    attrs: &DecisionAttrs,
  ) {
    let mut kvs = vec![
      KeyValue::new("x_request_id", x_request_id.unwrap_or("").to_string()),
      KeyValue::new("cluster", attrs.cluster.clone()),
      KeyValue::new("rule", attrs.rule.to_string()),
      KeyValue::new("healthy_host_count", attrs.healthy_host_count as i64),
      KeyValue::new("pool_size", attrs.pool_size as i64),
      KeyValue::new("hot_size", attrs.hot_size as i64),
      KeyValue::new("cold_size", attrs.cold_size as i64),
      KeyValue::new("rif_limit_current", attrs.rif_limit_current as i64),
      KeyValue::new(
        "choose_host_latency_us",
        attrs.choose_host_latency_us as i64,
      ),
    ];
    if let Some(replica) = &attrs.replica {
      kvs.push(KeyValue::new("replica", replica.clone()));
    }
    if let Some(class) = attrs.class {
      kvs.push(KeyValue::new("class", class.to_string()));
    }
    if let Some(rif) = attrs.chosen_rif {
      kvs.push(KeyValue::new("chosen_rif", rif as i64));
    }
    if let Some(lat) = attrs.chosen_est_latency_us {
      kvs.push(KeyValue::new("chosen_est_latency_us", lat as i64));
    }

    let tracer = self.provider.tracer("prequal-lb");
    let mut span = tracer
      .span_builder("prequal.choose_host")
      .with_kind(SpanKind::Internal)
      .with_start_time(start)
      .with_attributes(kvs)
      .start(&tracer);
    span.end_with_timestamp(end);
  }
}
