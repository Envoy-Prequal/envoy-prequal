use parking_lot::Mutex;
use prequal_common::ProbePayload;
use smallvec::SmallVec;
use std::collections::VecDeque;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const RING_CAPACITY: usize = 1024;
const WINDOW: Duration = Duration::from_millis(10);

static RIF: AtomicU64 = AtomicU64::new(0);
static RING: OnceLock<Mutex<VecDeque<Sample>>> = OnceLock::new();

#[derive(Clone, Copy)]
struct Sample {
    finished_at: Instant,
    latency_us: u32,
    arrival_rif: u32,
}

fn ring() -> &'static Mutex<VecDeque<Sample>> {
    RING.get_or_init(|| Mutex::new(VecDeque::with_capacity(RING_CAPACITY)))
}

pub fn current_rif() -> u32 {
    RIF.load(Ordering::Relaxed) as u32
}

pub fn on_arrival() -> u32 {
    let prev = RIF.fetch_add(1, Ordering::Relaxed);
    (prev as u32).saturating_add(1)
}

pub fn on_complete(arrival_rif: u32, started: Instant) {
    RIF.fetch_sub(1, Ordering::Relaxed);
    let latency_us = started.elapsed().as_micros().min(u32::MAX as u128) as u32;
    let now = Instant::now();
    let mut ring = ring().lock();
    while let Some(front) = ring.front() {
        if now.duration_since(front.finished_at) > WINDOW {
            ring.pop_front();
        } else {
            break;
        }
    }
    if ring.len() >= RING_CAPACITY {
        ring.pop_front();
    }
    ring.push_back(Sample {
        finished_at: now,
        latency_us,
        arrival_rif,
    });
}

pub fn probe_response() -> ProbePayload {
    let cur = current_rif();
    let now = Instant::now();
    let mut ring = ring().lock();

    while let Some(front) = ring.front() {
        if now.duration_since(front.finished_at) > WINDOW {
            ring.pop_front();
        } else {
            break;
        }
    }

    let lo = cur.saturating_sub(1);
    let hi = cur.saturating_add(1);

    let mut bucket: SmallVec<[u32; 32]> = SmallVec::new();
    for s in ring.iter() {
        if s.arrival_rif >= lo && s.arrival_rif <= hi {
            bucket.push(s.latency_us);
        }
    }

    let latency_us = if bucket.len() >= 3 {
        median(&mut bucket)
    } else if !ring.is_empty() {
        let mut all: SmallVec<[u32; 64]> = ring.iter().map(|s| s.latency_us).collect();
        median(&mut all)
    } else {
        0
    };

    ProbePayload { rif: cur, latency_us }
}

fn median<A: smallvec::Array<Item = u32>>(v: &mut SmallVec<A>) -> u32 {
    let mid = v.len() / 2;
    *v.select_nth_unstable(mid).1
}
