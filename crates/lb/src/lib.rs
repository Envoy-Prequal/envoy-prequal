// allow dead code for now because of prober state, but it's not actually fully wired up yet
#![allow(unpredictable_function_pointer_comparisons, dead_code)]

mod hcl;
mod probe_pool;

use envoy_proxy_dynamic_modules_rust_sdk::*;
use std::sync::Arc;

use crate::prober::ProberState;
mod prober;


fn program_init() -> bool {
  true
}

fn new_lb_config(
  _name: &str,
  _config: &[u8],
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
) -> Option<Box<dyn LoadBalancerConfig>> {
  let counter_id = envoy_lb_config.define_counter("my_counter").ok()?;
  Some(Box::new(MyLbConfig {
    counter_id,
    envoy_lb_config,
  }))
}

declare_load_balancer_init_functions!(program_init, new_lb_config);

struct MyLbConfig {
  counter_id: EnvoyCounterId,
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
}

impl LoadBalancerConfig for MyLbConfig {
  fn new_load_balancer(&self, _envoy_lb: &dyn EnvoyLoadBalancer) -> Box<dyn LoadBalancer> {
    Box::new(MyLoadBalancer {
      next_index: 0,
      counter_id: self.counter_id,
      envoy_lb_config: self.envoy_lb_config.clone(),
      prober_state: ProberState::new(),
    })
  }
}

struct MyLoadBalancer {
  next_index: usize,
  counter_id: EnvoyCounterId,
  envoy_lb_config: Arc<dyn EnvoyLbConfig>,
  prober_state: ProberState,
}

impl LoadBalancer for MyLoadBalancer {
  fn choose_host(&mut self, envoy_lb: &dyn EnvoyLoadBalancer) -> Option<HostSelection> {
    let count = envoy_lb.get_healthy_hosts_count(0);
    if count == 0 {
      return None;
    }
    let index = self.next_index % count;
    self.next_index += 1;



    self
      .envoy_lb_config
      .increment_counter(self.counter_id, 1)
      .ok();
    Some(HostSelection::at_default_priority(index as u32))

  }
}


