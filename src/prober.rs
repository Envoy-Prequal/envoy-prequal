use std::sync::LazyLock;
use envoy_proxy_dynamic_modules_rust_sdk::EnvoyLoadBalancer;
use tokio::runtime::{Runtime, Handle};
use rand::seq::index::sample;
use rand::rngs::ThreadRng;
use tokio::task::JoinSet;
use crate::MyLoadBalancer;
use std::sync::Arc;

static PROBER_RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
});

/// Keeps track of the per-thread state for the prober 
pub struct ProberState {
    probe_rate_remainder: f64
}

impl ProberState {
    pub fn new() -> Self {
        ProberState {
            probe_rate_remainder: 0.0
        }
    }
}


#[derive(Clone, Debug)]
struct Replica {
    address: String,
    index: usize,
    priority: usize
}

struct ProbeResult {
    rif: usize,
    latency_us: f64,
    replica: Replica
}


/// Uses a seperate thread to send probes to replicas
pub fn send_probes(envoy_lb: &dyn EnvoyLoadBalancer, prober_state: &mut ProberState, probe_rate: f64, healthy_host_count: usize) -> () {
    let handle = PROBER_RUNTIME.handle();

    // compute the number of probes to send based on the probe rate and the remainder from the previous call
    let mut probe_amount = probe_rate.floor() as usize;
    prober_state.probe_rate_remainder += probe_rate - probe_amount as f64;
    if prober_state.probe_rate_remainder >= 1.0 {
        prober_state.probe_rate_remainder -= 1.0;
        probe_amount += 1;
    }
    
    // if a replica returns None as the ip it's filtered out here, so the amount of probes sent might be lower than the computed probe amount. 
    let replica_ips = pick_replicas_to_probe(probe_amount, healthy_host_count)
        .iter()
        .filter_map(|index| {
            let address = envoy_lb.get_host_address(0, *index);
            if address.is_none() {
                return None;
            }
            Some(Replica { index: *index, address: address.unwrap(), priority: 0 })
        })
        .collect::<Vec<Replica>>();    

    handle.spawn(async move {
        send_probes_and_update_pool(replica_ips).await;
    });
}



fn pick_replicas_to_probe(probe_amount: usize, healthy_host_count: usize) -> Vec<usize> {
    let mut rng = ThreadRng::default();

    let distinct_indices = sample(&mut rng, healthy_host_count, probe_amount.min(healthy_host_count));
    distinct_indices.into_vec()
}



async fn send_probes_and_update_pool(replicas: Vec<Replica>) -> () {
    let mut probes = JoinSet::<Result<ProbeResult, ()>>::new();

    for replica in replicas {
        probes.spawn(async move {
            send_probe(&replica).await
        });
    }

    // TODO: get all the results and send them to the probe pool
}


async fn send_probe(replica: &Replica) -> Result<ProbeResult, ()> {
    // TODO: Actually send the probe
    // send probe to replica.address and return whether it was successful
    Ok(ProbeResult { rif: 0, latency_us: 0.0, replica: replica.clone() })
}

