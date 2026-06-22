use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use prequal::metrics::PoolRecorder;
use prequal::probe_pool::{ProbeEntry, ProbePool};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::hint::black_box;
use std::time::{Duration, Instant};

struct ProbeInputs {
  replica_a: Vec<u32>,
  replica_b: Vec<u32>,
  rif_a: Vec<u32>,
  rif_b: Vec<u32>,
  latency_a: Vec<u32>,
  latency_b: Vec<u32>,
}

struct PlaceholderPoolRecorder;
impl PoolRecorder for PlaceholderPoolRecorder {
  fn record_hcl_selection(&mut self, _: u32, _: prequal::probe_pool::HclClassification) {}
  fn record_oldest_eviction(&mut self, _: u64) {}
  fn record_worst_eviction(&mut self, _: prequal::probe_pool::HclClassification) {}
  fn record_expired_eviction(&mut self, _: u64) {}
  fn record_used_eviction(&mut self) {}
  fn record_replica_removal_eviction(&mut self) {}
  fn record_partition(&mut self, _: usize, _: usize, _: u32) {}
  fn record_size(&mut self, _: usize) {}
}

fn generate_inputs(iterations: u64) -> ProbeInputs {
  let mut rng = StdRng::seed_from_u64(1);
  let mut replica_a = Vec::with_capacity(iterations as usize);
  let mut replica_b = Vec::with_capacity(iterations as usize);
  let mut rif_a = Vec::with_capacity(iterations as usize);
  let mut rif_b = Vec::with_capacity(iterations as usize);
  let mut latency_a = Vec::with_capacity(iterations as usize);
  let mut latency_b = Vec::with_capacity(iterations as usize);

  for _ in 0 .. iterations {
    replica_a.push(rng.random_range(0 .. 1024) as u32);
    replica_b.push(rng.random_range(0 .. 1024) as u32);
    rif_a.push(rng.random_range(0 .. 1000) as u32);
    rif_b.push(rng.random_range(0 .. 1000) as u32);
    latency_a.push(rng.random_range(1 .. 200_000) as u32);
    latency_b.push(rng.random_range(1 .. 200_000) as u32);
  }

  ProbeInputs {
    replica_a,
    replica_b,
    rif_a,
    rif_b,
    latency_a,
    latency_b,
  }
}

fn exercise_probe_pool(iterations: u64, inputs: &ProbeInputs) {
  let mut rec = PlaceholderPoolRecorder;
  let mut pool = ProbePool::new(16, Duration::from_secs(60), 0.0, 0.5);
  pool.set_b_reuse(4.0);
  let start = Instant::now();

  for i in 0 .. iterations {
    let now = start + Duration::from_micros(i);

    let idx = i as usize;
    let replica_a = inputs.replica_a[idx];
    let replica_b = inputs.replica_b[idx];
    let rif_a = inputs.rif_a[idx];
    let rif_b = inputs.rif_b[idx];
    let latency_a = inputs.latency_a[idx];
    let latency_b = inputs.latency_b[idx];

    pool.push(ProbeEntry::new(replica_a, rif_a, latency_a, now), &mut rec);
    pool.push(
      ProbeEntry::new(replica_b, rif_b, latency_b, now + Duration::from_nanos(1)),
      &mut rec,
    );

    let picked = pool.select_replica(now, 750, &mut rec);
    black_box(picked);
  }
}

fn probe_pool_bench(c: &mut Criterion) {
  let mut group = c.benchmark_group("probe_pool");
  let iterations = 100_000_u64;
  let inputs = generate_inputs(iterations);
  group.bench_with_input(
    BenchmarkId::from_parameter(iterations),
    &iterations,
    |b, &iters| {
      b.iter(|| exercise_probe_pool(iters, &inputs));
    },
  );
  group.finish();
}

criterion_group!(benches, probe_pool_bench);
criterion_main!(benches);
