//! Responder state: in-flight count + recent latency samples.
//!
//! Assumptions:
//! - `probe_response` runs ~3x more often than `on_job_complete`.
//! - The hot path queries samples by exact RIF or RIF-proximity.
//! - Old latency is not representative of current load, so each RIF's working
//!   set is naturally bounded.
//!
//! Design Choices:
//! - Sample store keyed by RIF, not a single shared ring. Each RIF gets its own
//!   bucket, so `probe_response` looks up a few buckets (`cur-k..=cur+k`)
//!   instead of scanning every sample. Each bucket is a `VecDeque`: insertion
//!   order is time order, so window eviction is a cheap prefix pop-front.
//! - `boxcar::Vec<RwLock<VecDeque<Sample>>>` for the bucket store, because RIF
//!   has no cap and the store must grow on demand.
//!   - Not a bare `Vec`: resizing reallocates and *moves* every per-bucket
//!     `RwLock`, dangling any concurrently-held bucket reference. `boxcar::Vec`
//!     is an append-only concurrent vec with *stable element addresses* —
//!     growth never moves existing buckets — so per-bucket locking needs no
//!     outer spine lock.
//!   - Not a `HashMap<u32, _>`: RIF is a counter moved by ±1, so reaching a peak
//!     of N means every value 1..=N is observed as some request's arrival RIF —
//!     there are no gaps, and a `HashMap` would hold the exact same key set with
//!     no memory saving. `boxcar` then wins outright: RIF indexes the array
//!     directly (no hashing or probing on the hot path), and there is no
//!     rehash-on-growth to move entries and dangle per-bucket refs.
//! - Per-bucket `RwLock`, not one lock over the whole store: probes share a read
//!   lock on the buckets they touch; `on_job_complete` write-locks only the one
//!   bucket it appends to. parking_lot's `RwLock` is write-preferring, so the
//!   writer is not starved by probe load.
//! - Tradeoff: memory tracks the high-water-mark RIF ever seen and never shrinks
//!   (each empty bucket is just an `RwLock<VecDeque>`, tens of bytes).

use parking_lot::RwLock;
use prequal_common::ProbePayload;
use smallvec::SmallVec;
use std::collections::VecDeque;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const BUCKET_CAPACITY: usize = 256;
const WINDOW: Duration = Duration::from_millis(10);

type Ring = boxcar::Vec<RwLock<VecDeque<Sample>>>;

static RIF: AtomicU64 = AtomicU64::new(0);
static RING: OnceLock<Ring> = OnceLock::new();

#[derive(Clone, Copy)]
struct Sample {
    finished_at: Instant,
    latency_us: u32,
}

fn ring() -> &'static Ring {
    RING.get_or_init(boxcar::Vec::new)
}

/// Returns the bucket for `rif`, growing the store if needed.
///
/// The grow loop is monotonic and idempotent under races: concurrent callers
/// may push a few extra empty buckets (overshooting RIF tail), which is harmless.
/// `boxcar` guarantees the returned reference stays valid across all later growth.
fn bucket(r: &Ring, rif: u32) -> &RwLock<VecDeque<Sample>> {
    let idx = rif as usize;
    while r.count() <= idx {
        r.push(RwLock::new(VecDeque::new()));
    }
    r.get(idx).unwrap()
}

/// Returns the current number of requests in flight.
pub fn current_rif() -> u32 {
    RIF.load(Ordering::Relaxed) as u32
}

/// Records a newly arrived request and returns the resulting in-flight count.
///
/// Call once when a request starts; pass the returned value to
/// [`on_job_complete`] when it finishes.
pub fn on_job_arrival() -> u32 {
    let prev = RIF.fetch_add(1, Ordering::Relaxed);
    (prev as u32).saturating_add(1)
}

/// Records a finished request: decrements the in-flight count and stores a
/// latency sample in the bucket for `arrival_rif`.
///
/// `arrival_rif` is the in-flight count observed at arrival (from
/// [`on_job_arrival`]); `started` is the request's start instant.
///
/// This is the sole writer of that bucket, so it owns the bucket's eviction:
/// stale entries outside the time window and overflow past `BUCKET_CAPACITY`
/// are dropped here.
pub fn on_job_complete(arrival_rif: u32, started: Instant) {
    RIF.fetch_sub(1, Ordering::Relaxed);
    let latency_us = started.elapsed().as_micros().min(u32::MAX as u128) as u32;
    record_sample(ring(), arrival_rif, latency_us, Instant::now());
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

/// Builds a probe response: the current in-flight count plus an estimated
/// latency drawn from recent samples.
///
/// Latency is the median of samples whose arrival in-flight count is near the
/// current one; if too few such samples exist, it falls back to the median of
/// all in-window samples, or 0 when no samples exist.
pub fn probe_response() -> ProbePayload {
    compute_probe(ring(), current_rif(), Instant::now())
}

/// Computes a probe payload from `r` for in-flight count `cur` as of `now`.
///
/// Read-only: probes never mutate buckets, and stale entries are skipped in the
/// scan rather than evicted (eviction is the writer's job). Each bucket's read
/// lock is held just long enough to copy latencies out; the median sort runs
/// after the guards drop.
fn compute_probe(ring: &Ring, rif: u32, now: Instant) -> ProbePayload {
    let rif_lo = rif.saturating_sub(1);
    let rif_hi = rif.saturating_add(1);

    let mut bucket_samples: SmallVec<[u32; 32]> = SmallVec::new();
    for i in rif_lo..=rif_hi {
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
mod tests {
    use super::*;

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

    // --- stress tests -------------------------------------------------------

    #[test]
    fn stress_concurrent_writers() {
        use std::sync::Arc;
        use std::thread;

        let r = Arc::new(Ring::new());
        let handles: Vec<_> = (0u32..16)
            .map(|t| {
                let r = Arc::clone(&r);
                thread::spawn(move || {
                    for i in 0u32..1_000 {
                        let rif = t * 50 + i % 50;
                        record_sample(&r, rif, i * 7, Instant::now());
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        // Ring grew to cover all RIFs written; spot-check a middle bucket.
        let p = compute_probe(&r, 400, Instant::now());
        assert_eq!(p.rif, 400);
    }

    #[test]
    fn stress_concurrent_readers_writers() {
        use std::sync::Arc;
        use std::thread;

        let r = Arc::new(Ring::new());
        // Seed enough fresh samples so readers hit the primary path immediately.
        let now = Instant::now();
        for rif in 0u32..25 {
            for lat in [10u32, 20, 30] {
                record_sample(&r, rif, lat, now);
            }
        }

        let mut handles = Vec::new();

        // 4 writer threads each owning a non-overlapping RIF band.
        for t in 0u32..4 {
            let r = Arc::clone(&r);
            handles.push(thread::spawn(move || {
                for i in 0u32..2_000 {
                    record_sample(&r, t * 5 + i % 20, i, Instant::now());
                }
            }));
        }

        // 8 reader threads probing across the same range.
        for t in 0u32..8 {
            let r = Arc::clone(&r);
            handles.push(thread::spawn(move || {
                for i in 0u32..2_000 {
                    let p = compute_probe(&r, t + i % 15, Instant::now());
                    // latency must be a valid u32; rif must round-trip.
                    assert_eq!(p.rif, t + i % 15);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn stress_high_rif_bucket_growth() {
        use std::sync::Arc;
        use std::thread;

        let r = Arc::new(Ring::new());
        // Each thread grows the ring to a distinct high RIF, all concurrently.
        // Tests that the boxcar grow loop is safe under concurrent writers.
        let handles: Vec<_> = (0u32..8)
            .map(|t| {
                let r = Arc::clone(&r);
                thread::spawn(move || {
                    let rif = 1_000 + t * 500;
                    let now = Instant::now();
                    for lat in 0u32..100 {
                        record_sample(&r, rif, lat, now);
                    }
                    // 100 fresh samples at this RIF → primary path → median of
                    // 0..100 at mid=50 is 50.
                    let p = compute_probe(&r, rif, now);
                    assert_eq!(p.latency_us, 50, "rif={rif}");
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        // Ring must have grown past the highest RIF written (1000 + 7*500 = 4500).
        assert!(r.count() > 4_500);
    }
}
