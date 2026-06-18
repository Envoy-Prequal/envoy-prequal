use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use prequal_responder::state::{
  bench_compute_probe_mean, bench_compute_probe_median, bench_new_ring, bench_record_sample,
};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::RngExt;
use std::hint::black_box;
use std::time::{Duration, Instant};

/// Scenario: steady-state with samples spread across a few RIF buckets.
/// Reflects what happens during normal load where cur RIF ~ 10-20.
fn setup_ring_steady(now: Instant) -> prequal_responder::state::Ring {
  let mut rng = StdRng::seed_from_u64(42);
  let ring = bench_new_ring();
  // Fill buckets 0..=20 with 30 samples each (well above the 3-sample threshold).
  for rif in 0u32 ..= 20 {
    for _ in 0 .. 30 {
      let lat = rng.random_range(500u32 .. 50_000u32);
      bench_record_sample(&ring, rif, lat, now);
    }
  }
  ring
}

/// Scenario: sparse — only 1-2 samples near current RIF, forcing the fallback path.
fn setup_ring_sparse(now: Instant) -> prequal_responder::state::Ring {
  let mut rng = StdRng::seed_from_u64(99);
  let ring = bench_new_ring();
  // Only 2 samples near the probe RIF (RIF 10), many samples far away.
  bench_record_sample(&ring, 10, 1000, now);
  bench_record_sample(&ring, 11, 2000, now);
  // 200 samples in a far-away bucket to exercise the fallback scan.
  for _ in 0 .. 200 {
    let lat = rng.random_range(100u32 .. 5_000u32);
    bench_record_sample(&ring, 100, lat, now);
  }
  ring
}

fn responder_state_bench(c: &mut Criterion) {
  let now = Instant::now();
  let ring_steady = setup_ring_steady(now);
  let ring_sparse = setup_ring_sparse(now);

  let mut group = c.benchmark_group("responder_state");

  // Steady-state: primary path (>=3 samples near cur RIF).
  group.bench_with_input(
    BenchmarkId::new("median", "steady"),
    &(&ring_steady, 10u32),
    |b, &(ring, rif)| {
      b.iter(|| black_box(bench_compute_probe_median(ring, rif, now)));
    },
  );
  group.bench_with_input(
    BenchmarkId::new("mean", "steady"),
    &(&ring_steady, 10u32),
    |b, &(ring, rif)| {
      b.iter(|| black_box(bench_compute_probe_mean(ring, rif, now)));
    },
  );

  // Sparse: fallback path (fewer than 3 samples near cur RIF — walks all buckets).
  group.bench_with_input(
    BenchmarkId::new("median", "sparse_fallback"),
    &(&ring_sparse, 10u32),
    |b, &(ring, rif)| {
      b.iter(|| black_box(bench_compute_probe_median(ring, rif, now)));
    },
  );
  group.bench_with_input(
    BenchmarkId::new("mean", "sparse_fallback"),
    &(&ring_sparse, 10u32),
    |b, &(ring, rif)| {
      b.iter(|| black_box(bench_compute_probe_mean(ring, rif, now)));
    },
  );

  group.finish();

  // Also print the actual latency estimates so we can see the numeric difference.
  let median_steady = bench_compute_probe_median(&ring_steady, 10, now);
  let mean_steady = bench_compute_probe_mean(&ring_steady, 10, now);
  let median_sparse = bench_compute_probe_median(&ring_sparse, 10, now);
  let mean_sparse = bench_compute_probe_mean(&ring_sparse, 10, now);

  println!("\n=== Latency estimates (not timing) ===");
  println!(
    "steady  | median={} µs  mean={} µs",
    median_steady.latency_us, mean_steady.latency_us
  );
  println!(
    "sparse  | median={} µs  mean={} µs",
    median_sparse.latency_us, mean_sparse.latency_us
  );
}

criterion_group!(benches, responder_state_bench);
criterion_main!(benches);
