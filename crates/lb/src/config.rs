include!(concat!(env!("OUT_DIR"), "/prequal.lb.v1.rs"));

const DEFAULT_Q_RIF: f32 = 0.75;
const DEFAULT_PROBE_RATE: f32 = 1.0;
const DEFAULT_POOL_SIZE: u32 = 16;
const DEFAULT_MAX_AGE_MS: u32 = 500;
const DEFAULT_B_REUSE: f32 = 2.0;
const DEFAULT_R_REMOVE: f32 = 0.5;

impl PrequalLbConfig {
  pub fn effective_q_rif(&self) -> f32 {
    self.q_rif.unwrap_or(DEFAULT_Q_RIF)
  }

  pub fn effective_probe_rate(&self) -> f64 {
    self.probe_rate.unwrap_or(DEFAULT_PROBE_RATE) as f64
  }

  pub fn effective_pool_size(&self) -> usize {
    self.pool_size.unwrap_or(DEFAULT_POOL_SIZE) as usize
  }

  pub fn effective_max_age_ms(&self) -> u64 {
    self.max_age_ms.unwrap_or(DEFAULT_MAX_AGE_MS) as u64
  }

  pub fn effective_b_reuse(&self) -> f32 {
    self.b_reuse.unwrap_or(DEFAULT_B_REUSE)
  }

  pub fn effective_r_remove(&self) -> f32 {
    self.r_remove.unwrap_or(DEFAULT_R_REMOVE)
  }
}

pub fn parse(bytes: &[u8]) -> PrequalLbConfig {
  use prost::Message;
  if bytes.is_empty() {
    return PrequalLbConfig::default();
  }
  PrequalLbConfig::decode(bytes).unwrap_or_default()
}
