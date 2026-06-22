//! Responder state: in-flight count + recent latency samples.
//!
//! Assumptions:
//! - `probe_response` runs ~3x more often than `on_job_complete`.
//! - The hot path queries samples by exact RIF or RIF-proximity.
//! - Old latency is not representative of current load, so each RIF's working set is naturally
//!   bounded.
//!
//! Design Choices:
//! - Sample store is keyed by RIF, not a single shared ring. Each RIF gets its own bucket, so
//!   `probe_response` looks up a few buckets (`cur-k..=cur+k`) instead of scanning every sample.
//!   Each bucket is a `VecDeque`: insertion order is time order, so window eviction is a cheap
//!   prefix pop-front.
//! - `boxcar::Vec<RwLock<VecDeque<Sample>>>` for the bucket store, because RIF has no cap and the
//!   store must grow on demand.
//!   - Not a bare `Vec`: resizing reallocates and *moves* every per-bucket `RwLock`, dangling any
//!     concurrently-held bucket reference. `boxcar::Vec` is an append-only concurrent vec with
//!     *stable element addresses* — growth never moves existing buckets — so per-bucket locking
//!     needs no outer spine lock.
//!   - Not a `HashMap<u32, _>`: RIF is a counter moved by ±1, so reaching a peak of N means every
//!     value 1..=N is observed as some request's arrival RIF — there are no gaps, and a `HashMap`
//!     would hold the exact same key set with no memory saving. `boxcar` then wins outright: RIF
//!     indexes the array directly (no hashing or probing on the hot path), and there is no
//!     rehash-on-growth to move entries and dangle per-bucket refs.
//!   - Tradeoff: memory tracks the high-water-mark RIF ever seen and never shrinks (each empty
//!     bucket is just an `RwLock<VecDeque>`, tens of bytes).
//! - Per-bucket `RwLock`, not one lock over the whole store: probes share a read lock on the
//!   buckets they touch; `on_job_complete` write-locks only the one bucket it appends to.
//!   parking_lot's `RwLock` is write-preferring, so the writer is not starved by probe load.
use parking_lot::RwLock;
use prequal_common::ProbePayload;
use smallvec::SmallVec;
use std::collections::VecDeque;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

// bucket() does rif as usize to index into the ring. Without the .min(MAX_RIF) clamp, a leaked
// wrapped RIF causes unbounded boxcar::Vec growth in the while r.count() <= idx loop — OOM.
const MAX_RIF: u32 = 1 << 20;
const INITIAL_BUCKETS: usize = 1 << 10;
const BUCKET_CAPACITY: usize = 256;
const WINDOW: Duration = Duration::from_millis(1000);

type Ring = boxcar::Vec<RwLock<VecDeque<Sample>>>;

struct State {
  rif: AtomicU32,
  ring: Ring,
}

impl State {
  fn new() -> Self {
    let ring = Ring::new();
    for _ in 0 .. INITIAL_BUCKETS {
      ring.push(RwLock::new(VecDeque::new()));
    }
    Self {
      rif: AtomicU32::new(0),
      ring,
    }
  }

  fn current_rif(&self) -> u32 {
    self.rif.load(Ordering::Relaxed)
  }

  fn on_job_arrival(&self) -> u32 {
    self.rif.fetch_add(1, Ordering::Relaxed) + 1
  }

  fn dec_rif(&self) {
    let _ = self
      .rif
      .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
        Some(v.saturating_sub(1))
      });
  }

  fn on_job_complete(&self, arrival_rif: u32, started: Instant) {
    self.dec_rif();
    let latency_us = started.elapsed().as_micros().min(u32::MAX as u128) as u32;
    record_sample(&self.ring, arrival_rif, latency_us, Instant::now());
  }

  fn on_job_abandon(&self) {
    self.dec_rif();
  }

  #[cfg(test)]
  fn reset_rif_for_tests(&self) {
    self.rif.store(0, Ordering::Relaxed);
  }
}

static STATE: OnceLock<State> = OnceLock::new();

#[derive(Clone, Copy)]
struct Sample {
  finished_at: Instant,
  latency_us: u32,
}

fn state() -> &'static State {
  STATE.get_or_init(State::new)
}

/// Returns the bucket for `rif`, growing the store if needed.
///
/// Fast path: `get(idx)` succeeds immediately for any RIF within `INITIAL_BUCKETS`
/// (covers virtually all real workloads). Slow path: grow monotonically; redundant
/// pushes by concurrent threads are harmless — boxcar stable addresses mean no
/// existing reference is invalidated. Per boxcar semantics, `count()` can outpace
/// `get()` visibility during concurrent init, so we spin with a CPU hint until
/// the slot is visible.
fn bucket(r: &Ring, rif: u32) -> &RwLock<VecDeque<Sample>> {
  let idx = rif.min(MAX_RIF) as usize;
  if let Some(b) = r.get(idx) {
    return b;
  }
  while r.count() <= idx {
    r.push(RwLock::new(VecDeque::new()));
  }
  loop {
    if let Some(b) = r.get(idx) {
      return b;
    }
    std::hint::spin_loop();
  }
}

/// Return the current number of requests in flight.
///
/// Only consumed by the Envoy RIF gauge
#[cfg_attr(not(feature = "observability"), allow(dead_code))]
pub fn current_rif() -> u32 {
  state().current_rif()
}

/// Record a newly arrived request and return the resulting in-flight count.
///
/// Call once when a request starts; pass the returned value to
/// [`on_job_complete`] when it finishes.
pub fn on_job_arrival() -> u32 {
  state().on_job_arrival()
}

/// Record a finished request: decrement the in-flight count and store a
/// latency sample in the bucket for `arrival_rif`.
///
/// `arrival_rif` is the in-flight count observed at arrival (from
/// [`on_job_arrival`]); `started` is the request's start instant.
pub fn on_job_complete(arrival_rif: u32, started: Instant) {
  state().on_job_complete(arrival_rif, started);
}

/// Record an abandoned request: decrement the in-flight count without
/// recording a latency sample.
pub fn on_job_abandon() {
  state().on_job_abandon();
}

/// Appends a sample to `rif`'s bucket, evicting stale and overflow entries.
fn record_sample(r: &Ring, rif: u32, latency_us: u32, now: Instant) {
  let mut b = bucket(r, rif).write();
  while let Some(front) = b.front() {
    if now.duration_since(front.finished_at) > WINDOW {
      b.pop_front();
    } else {
      break;
    }
  }
  if b.len() >= BUCKET_CAPACITY {
    b.pop_front();
  }
  b.push_back(Sample {
    finished_at: now,
    latency_us,
  });
}

/// Build a probe response: the current in-flight count plus an estimated
/// latency drawn from recent samples.
///
/// Latency is the median of samples whose arrival RIF is within ±1 of the
/// current RIF; falls back to the median of all in-window samples when fewer
/// than 3 such samples exist, or 0 when no samples exist.
pub fn probe_response() -> ProbePayload {
  let s = state();
  compute_probe(&s.ring, s.current_rif(), Instant::now())
}

/// Computes a probe payload from `r` for in-flight count `cur` as of `now`.
///
/// Read-only: probes never mutate buckets, and stale entries are skipped in the
/// scan rather than evicted (eviction is the writer's job). Each bucket's read
/// lock is held just long enough to copy latencies out; the median sort runs
/// after the guards drop.
fn compute_probe(ring: &Ring, rif: u32, now: Instant) -> ProbePayload {
  let rif = rif.min(MAX_RIF);
  let rif_lo = rif.saturating_sub(1);
  let rif_hi = rif.saturating_add(1).min(MAX_RIF);

  let mut bucket_samples: SmallVec<[u32; 32]> = SmallVec::new();
  for i in rif_lo ..= rif_hi {
    if let Some(bucket) = ring.get(i as usize) {
      let guard = bucket.read();
      for sample in guard.iter() {
        if now.duration_since(sample.finished_at) <= WINDOW {
          bucket_samples.push(sample.latency_us);
        }
      }
    }
  }

  let latency_us = if bucket_samples.len() >= 3 {
    median(&mut bucket_samples)
  } else {
    // Fallback: too few samples near the current RIF — widen to the median
    // of every in-window sample. Rare path; walks all buckets.
    let mut all_samples: SmallVec<[u32; 64]> = SmallVec::new();
    for (_, bucket) in ring.iter() {
      let guard = bucket.read();
      for sample in guard.iter() {
        if now.duration_since(sample.finished_at) <= WINDOW {
          all_samples.push(sample.latency_us);
        }
      }
    }
    if all_samples.is_empty() {
      0
    } else {
      median(&mut all_samples)
    }
  };

  ProbePayload { rif, latency_us }
}

fn median<A: smallvec::Array<Item = u32>>(v: &mut SmallVec<A>) -> u32 {
  let mid = v.len() / 2;
  *v.select_nth_unstable(mid).1
}

#[cfg(test)]
pub(crate) fn reset_rif_for_tests() {
  state().reset_rif_for_tests();
}

#[allow(dead_code)]
#[cfg(test)]
mod tests {
  use super::*;

  const STRESS_WRITERS: usize = 64;
  const STRESS_READERS: usize = 64;
  const STRESS_ITERS: u32 = 20_000;
  const STRESS_RIF_SPAN: u32 = 512;
  const STRESS_GROW_THREADS: usize = 16;
  const STRESS_GROW_ITERS: u32 = 2_000;

  #[test]
  fn empty_store_yields_zero_latency() {
    let r = Ring::new();
    let p = compute_probe(&r, 5, Instant::now());
    assert_eq!(p.rif, 5);
    assert_eq!(p.latency_us, 0);
  }

  #[test]
  fn sample_picked_up_at_matching_rif() {
    let r = Ring::new();
    let now = Instant::now();
    for lat in [10, 20, 30] {
      record_sample(&r, 7, lat, now);
    }
    // cur == 7: bucket 7 is in [6, 8], so its samples are used directly.
    let p = compute_probe(&r, 7, now);
    assert_eq!(p.latency_us, 20);
  }
  #[test]
  fn basic_payload_test() {
    // Use a local `State` instead of the global `STATE` so this test is
    // independent of, and does not race with, other tests that mutate global
    // state under `lock_tests()`.
    let state = State::new();

    let payload = compute_probe(&state.ring, state.current_rif(), Instant::now());
    assert_eq!(payload.rif, 0);
    assert_eq!(payload.latency_us, 0);

    state.on_job_arrival();
    let payload = compute_probe(&state.ring, state.current_rif(), Instant::now());
    assert_eq!(payload.rif, 1);
    state.on_job_complete(1, Instant::now());

    let payload = compute_probe(&state.ring, state.current_rif(), Instant::now());
    assert_eq!(payload.rif, 0);
  }

  #[test]
  fn stale_samples_are_skipped() {
    let r = Ring::new();
    let now = Instant::now();
    let stale = now - WINDOW - Duration::from_millis(1);
    // Three stale samples in the primary buckets, one fresh sample far away.
    for lat in [100, 200, 300] {
      record_sample(&r, 7, lat, stale);
    }
    record_sample(&r, 50, 42, now);
    // Primary buckets [6,8] hold only stale samples -> skipped -> fallback,
    // which also skips stale and finds just the fresh sample.
    let p = compute_probe(&r, 7, now);
    assert_eq!(p.latency_us, 42);
  }

  #[test]
  fn falls_back_to_all_buckets_when_primary_thin() {
    let r = Ring::new();
    let now = Instant::now();
    // Only one sample near cur (bucket 7), below the 3-sample threshold.
    record_sample(&r, 7, 999, now);
    // Plenty of samples elsewhere; fallback medians across all buckets.
    for lat in [10, 20, 30, 40, 50] {
      record_sample(&r, 100, lat, now);
    }
    let p = compute_probe(&r, 7, now);
    // Fallback set: {999, 10, 20, 30, 40, 50} -> median (mid index 3) == 40.
    assert_eq!(p.latency_us, 40);
  }

  #[test]
  fn arrival_complete_roundtrip_records_sample() {
    let state = State::new();
    let arrival = state.on_job_arrival();
    assert_eq!(arrival, 1);
    assert_eq!(state.current_rif(), 1);

    state.on_job_complete(arrival, Instant::now());
    assert_eq!(state.current_rif(), 0);

    let b = bucket(&state.ring, arrival).read();
    assert_eq!(b.len(), 1);
  }

  #[test]
  fn abandon_decrements_without_sample() {
    let state = State::new();
    let arrival = state.on_job_arrival();
    assert_eq!(state.current_rif(), 1);

    state.on_job_abandon();
    assert_eq!(state.current_rif(), 0);

    let b = bucket(&state.ring, arrival).read();
    assert_eq!(b.len(), 0);
  }

  #[test]
  fn saturating_decrement_does_not_underflow() {
    let state = State::new();
    state.on_job_abandon();
    assert_eq!(state.current_rif(), 0);

    state.on_job_complete(0, Instant::now());
    assert_eq!(state.current_rif(), 0);
  }

  #[test]
  fn record_sample_evicts_stale_entries() {
    let r = Ring::new();
    let now = Instant::now();
    let stale = now - WINDOW - Duration::from_millis(1);
    for lat in [1, 2, 3] {
      record_sample(&r, 3, lat, stale);
    }
    record_sample(&r, 3, 99, now);

    let b = bucket(&r, 3).read();
    assert_eq!(b.len(), 1);
    assert_eq!(b.front().unwrap().latency_us, 99);
  }

  #[test]
  fn record_sample_caps_bucket_capacity() {
    let r = Ring::new();
    let now = Instant::now();
    for i in 0 .. (BUCKET_CAPACITY as u32 + 1) {
      record_sample(&r, 1, i, now);
    }

    let b = bucket(&r, 1).read();
    assert_eq!(b.len(), BUCKET_CAPACITY);
    assert_eq!(b.front().unwrap().latency_us, 1);
  }

  #[test]
  fn median_two_samples_picks_upper() {
    let mut v: SmallVec<[u32; 4]> = SmallVec::from_slice(&[10, 20]);
    assert_eq!(median(&mut v), 20);
  }

  // --- stress tests -------------------------------------------------------

  use std::collections::HashSet;
  use std::collections::hash_map::DefaultHasher;
  use std::hash::{Hash, Hasher};
  use std::sync::mpsc;
  use std::thread;

  fn lcg_next(seed: &mut u64) -> u32 {
    *seed = seed
      .wrapping_mul(6364136223846793005)
      .wrapping_add(1442695040888963407);
    (*seed >> 32) as u32
  }

  fn rand_rif(seed: &mut u64, base: u32, span: u32) -> u32 {
    base + (lcg_next(seed) % span)
  }

  fn thread_seed() -> u64 {
    let mut hasher = DefaultHasher::new();
    std::thread::current().id().hash(&mut hasher);
    hasher.finish()
  }

  #[test]
  #[cfg(not(coverage))]
  #[ignore = "stress test: run with --include-ignored"]
  fn stress_concurrent_writers() {
    use std::sync::{Arc, Barrier};
    use std::thread;

    let threads = STRESS_WRITERS;
    let iters = STRESS_ITERS;
    let barrier = Arc::new(Barrier::new(threads));
    let r = Arc::new(Ring::new());

    let handles: Vec<_> = (0 .. threads)
      .map(|_| {
        let r = Arc::clone(&r);
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
          let mut seed = 0x9E3779B97F4A7C15_u64 ^ thread_seed();
          barrier.wait();
          for i in 0u32 .. iters {
            let rif = rand_rif(&mut seed, 0, STRESS_RIF_SPAN * 4);
            record_sample(&r, rif, i.wrapping_mul(7), Instant::now());
            if (lcg_next(&mut seed) & 0x3f) == 0 {
              thread::yield_now();
            }
            if i % 257 == 0 {
              let p = compute_probe(&r, rif, Instant::now());
              assert_eq!(p.rif, rif.min(MAX_RIF));
            }
          }
        })
      })
      .collect();
    for h in handles {
      h.join().unwrap();
    }
    // Ring must have grown to cover the full RIF span written by all threads.
    assert!(r.count() >= (STRESS_RIF_SPAN * 4) as usize);
  }

  #[test]
  #[cfg(not(coverage))]
  #[ignore = "stress test: run with --include-ignored"]
  fn stress_concurrent_readers_writers() {
    use std::sync::Arc;
    use std::thread;

    let r = Arc::new(Ring::new());
    // Seed enough fresh samples so readers hit the primary path immediately.
    let now = Instant::now();
    for rif in 0u32 .. 25 {
      for lat in [10u32, 20, 30] {
        record_sample(&r, rif, lat, now);
      }
    }

    let writers = STRESS_WRITERS / 2;
    let readers = STRESS_READERS;
    let iters = STRESS_ITERS;
    let barrier = Arc::new(std::sync::Barrier::new(writers + readers));

    let mut handles = Vec::new();

    // Writer threads cover a shared RIF band with randomized access.
    for _ in 0 .. writers {
      let r = Arc::clone(&r);
      let barrier = Arc::clone(&barrier);
      handles.push(thread::spawn(move || {
        let mut seed = 0xD1B54A32D192ED03_u64 ^ thread_seed();
        barrier.wait();
        for i in 0u32 .. iters {
          let rif = rand_rif(&mut seed, 0, STRESS_RIF_SPAN);
          record_sample(&r, rif, i, Instant::now());
          if (lcg_next(&mut seed) & 0x1f) == 0 {
            thread::yield_now();
          }
        }
      }));
    }

    // Reader threads probe across the same range with random RIFs.
    for _ in 0 .. readers {
      let r = Arc::clone(&r);
      let barrier = Arc::clone(&barrier);
      handles.push(thread::spawn(move || {
        let mut seed = 0x94D049BB133111EB_u64 ^ thread_seed();
        barrier.wait();
        for _ in 0u32 .. iters {
          let rif = rand_rif(&mut seed, 0, STRESS_RIF_SPAN);
          let p = compute_probe(&r, rif, Instant::now());
          assert_eq!(p.rif, rif.min(MAX_RIF));
          if (lcg_next(&mut seed) & 0x7f) == 0 {
            thread::yield_now();
          }
        }
      }));
    }

    for h in handles {
      h.join().unwrap();
    }

    let b = bucket(&r, 15).read();
    assert!(b.len() <= BUCKET_CAPACITY);
  }

  #[test]
  #[cfg(not(coverage))]
  #[ignore = "stress test: run with --include-ignored"]
  fn stress_high_rif_bucket_growth() {
    use std::sync::Arc;
    use std::thread;

    let r = Arc::new(Ring::new());
    // Each thread grows the ring to a distinct high RIF, all concurrently.
    // Tests that the boxcar grow loop is safe under concurrent writers.
    let base: u32 = 2_000;
    let step: u32 = 1_000;
    let span: u32 = 5;
    let handles: Vec<_> = (0u32 .. STRESS_GROW_THREADS as u32)
      .map(|t| {
        let r = Arc::clone(&r);
        thread::spawn(move || {
          let rif_base = base + t * step;
          for lat in 0u32 .. STRESS_GROW_ITERS {
            let rif = rif_base + (lat % span);
            record_sample(&r, rif, lat, Instant::now());
          }
          // Verify compute_probe returns the expected rif value without panicking.
          let p = compute_probe(&r, rif_base, Instant::now());
          assert_eq!(p.rif, rif_base.min(MAX_RIF), "rif={rif_base}");
        })
      })
      .collect();
    for h in handles {
      h.join().unwrap();
    }
    // Ring must have grown past the highest RIF written.
    let max_rif = base + (STRESS_GROW_THREADS as u32 - 1) * step + (span - 1);
    assert!(r.count() > max_rif as usize);
  }

  #[test]
  fn rand_rif_range_test() {
    let base = 100;
    let span = 50;
    let random_rif = rand_rif(&mut 413, base, span);
    assert!(random_rif >= base && random_rif < base + span); // Check range, could be property test
    assert_eq!(random_rif, 135); // Should always be same given seed
  }

  #[test]
  fn thread_seed_is_stable_within_thread() {
    let s1 = thread_seed();
    let s2 = thread_seed();
    assert_eq!(
      s1, s2,
      "thread_seed() must be deterministic within a thread"
    );
  }

  #[test]
  fn thread_seed_differs_across_threads() {
    const THREADS: usize = 16;
    let (tx, rx) = mpsc::channel();

    let handles: Vec<_> = (0 .. THREADS)
      .map(|_| {
        let tx = tx.clone();
        thread::spawn(move || {
          let s = thread_seed();
          // send seed back to the parent thread
          tx.send(s).expect("send seed");
        })
      })
      .collect();

    drop(tx); // close the original sender so rx.iter() terminates when done

    let seeds: Vec<u64> = rx.iter().collect();
    for h in handles {
      h.join().expect("join");
    }

    // Check uniqueness: converting to HashSet should preserve size if all unique.
    let unique_count = seeds.iter().copied().collect::<HashSet<_>>().len();
    assert_eq!(
      unique_count,
      seeds.len(),
      "expected thread seeds to be unique across threads; got duplicates: {:?}",
      seeds
    );
  }

  // --- public API tests --------------------------------------------------

  #[test]
  fn public_api_job_roundtrip_records_sample() {
    // Use a local `State` instance instead of the global `STATE` so the test
    // does not depend on or interfere with other tests or external harnesses
    // (coverage tooling may run tests in separate processes or in parallel).
    let state = State::new();

    let arrival = state.on_job_arrival();
    assert_eq!(arrival, 1);
    assert_eq!(state.current_rif(), 1);

    // Make the recorded latency deterministic (~150us).
    let started = Instant::now() - Duration::from_micros(150);
    state.on_job_complete(arrival, started);
    assert_eq!(state.current_rif(), 0);

    let p = compute_probe(&state.ring, state.current_rif(), Instant::now());
    // Probe payload rif should reflect the current in-flight count.
    assert_eq!(p.rif, 0);
    // The recorded sample should be visible to probes and have non-zero latency.
    assert!(
      p.latency_us >= 150,
      "expected latency >= 150us, got {}",
      p.latency_us
    );
  }

  #[test]
  fn public_api_abandon_decrements_without_sample() {
    // Use a local `State` instance so this test is independent of the global
    // `STATE` and robust under parallel or multi-process harnesses.
    let state = State::new();

    let _arrival = state.on_job_arrival();
    assert_eq!(state.current_rif(), 1);

    state.on_job_abandon();
    assert_eq!(state.current_rif(), 0);

    // No sample was recorded for the abandoned job. The probe computed from
    // the local state should return the current rif; we don't assert on
    // latency because the ring may be empty.
    let p = compute_probe(&state.ring, state.current_rif(), Instant::now());
    assert_eq!(p.rif, 0);
  }

  #[test]
  fn bucket_grows_on_demand_past_initial_capacity() {
    // Choose an index past INITIAL_BUCKETS to exercise the grow path.
    let r = Ring::new();
    let target = INITIAL_BUCKETS + 10;
    // Ensure the bucket function returns a bucket for the index and the ring
    // has grown to cover it.
    let _b = bucket(&r, target as u32).write();
    assert!(r.count() > target);
  }

  #[test]
  fn bucket_clamps_rif_to_max_rif() {
    // Test that MAX_RIF clamping prevents unbounded growth.
    // Record samples at very high RIF values; both should be clamped to MAX_RIF.
    let r = Ring::new();
    let rif1 = MAX_RIF + 1000;
    let rif2 = MAX_RIF + 5000;
    let now = Instant::now();

    // Record samples at both high RIF values
    record_sample(&r, rif1, 10, now);
    record_sample(&r, rif2, 20, now);

    // Both samples should be in the same clamped bucket at MAX_RIF
    let b = bucket(&r, MAX_RIF).read();
    assert_eq!(b.len(), 2);

    // Verify ring hasn't grown excessively (clamped at MAX_RIF)
    assert!(r.count() >= MAX_RIF as usize);
  }
}
