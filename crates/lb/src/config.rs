//! Static PrequalLbConfig loaded once at LB init from a JSON file.
//!
//! Path comes from PREQUAL_CONFIG_PATH env var, defaulting to
//! /etc/envoy/prequal.json. Missing file or parse errors fall back to the
//! paper-recommended defaults (with an stderr line so the operator notices).

use serde::Deserialize;
use std::fs;
use std::path::{Path, PathBuf};

const DEFAULT_Q_RIF: f32 = 0.75;
const DEFAULT_PROBE_RATE: f32 = 2.0;
const DEFAULT_POOL_SIZE: u32 = 16;
const DEFAULT_MAX_AGE_MS: u32 = 100;
const DEFAULT_B_REUSE: f32 = 2.0;
const DEFAULT_R_REMOVE: f32 = 0.5;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrequalLbConfig {
  pub q_rif: Option<f32>,
  pub probe_rate: Option<f32>,
  pub pool_size: Option<u32>,
  pub max_age_ms: Option<u32>,
  pub rif_distribution_window: Option<u32>,
  pub b_reuse: Option<f32>,
  pub r_remove: Option<f32>,
}

impl PrequalLbConfig {
  pub fn effective_q_rif(&self) -> f32 {
    self.q_rif.unwrap_or(DEFAULT_Q_RIF).clamp(0.0, 1.0)
  }
  pub fn effective_probe_rate(&self) -> f64 {
    self.probe_rate.unwrap_or(DEFAULT_PROBE_RATE).max(0.0) as f64
  }
  pub fn effective_pool_size(&self) -> usize {
    self.pool_size.unwrap_or(DEFAULT_POOL_SIZE).max(1) as usize
  }
  pub fn effective_max_age_ms(&self) -> u64 {
    self.max_age_ms.unwrap_or(DEFAULT_MAX_AGE_MS) as u64
  }
  pub fn effective_window_size(&self) -> usize {
    self.rif_distribution_window.unwrap_or(100) as usize
  }
  pub fn effective_b_reuse(&self) -> f32 {
    self.b_reuse.unwrap_or(DEFAULT_B_REUSE).max(1.0)
  }
  pub fn effective_r_remove(&self) -> f32 {
    self.r_remove.unwrap_or(DEFAULT_R_REMOVE).max(0.0)
  }
}

pub fn load() -> PrequalLbConfig {
  let path: PathBuf = std::env::var_os("PREQUAL_CONFIG_PATH")
    .map(PathBuf::from)
    .unwrap_or_else(|| PathBuf::from("/etc/envoy/prequal.json"));
  load_from(&path)
}

fn load_from(path: &Path) -> PrequalLbConfig {
  let bytes = match fs::read(path) {
    Ok(b) => b,
    Err(e) => {
      eprintln!(
        "prequal-lb: cannot read {} ({e}); using defaults",
        path.display()
      );
      return PrequalLbConfig::default();
    },
  };
  match serde_json::from_slice(&bytes) {
    Ok(cfg) => cfg,
    Err(e) => {
      eprintln!(
        "prequal-lb: failed to parse {} ({e}); using defaults",
        path.display()
      );
      PrequalLbConfig::default()
    },
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::io::Write;

  fn write_tmp(name: &str, content: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("prequal-{}-{}.json", std::process::id(), name));
    let mut f = fs::File::create(&path).unwrap();
    f.write_all(content.as_bytes()).unwrap();
    path
  }

  #[test]
  fn missing_file_uses_defaults() {
    let c = load_from(Path::new("/non/existent/path"));
    assert_eq!(c.effective_q_rif(), DEFAULT_Q_RIF);
    assert_eq!(c.effective_probe_rate(), DEFAULT_PROBE_RATE as f64);
    assert_eq!(c.effective_pool_size(), DEFAULT_POOL_SIZE as usize);
    assert_eq!(c.effective_max_age_ms(), DEFAULT_MAX_AGE_MS as u64);
    assert_eq!(c.effective_b_reuse(), DEFAULT_B_REUSE);
    assert_eq!(c.effective_r_remove(), DEFAULT_R_REMOVE);
  }

  #[test]
  fn valid_json_overrides_defaults() {
    let p = write_tmp("valid", r#"{"q_rif":0.9,"pool_size":32}"#);
    let c = load_from(&p);
    assert!((c.effective_q_rif() - 0.9).abs() < 1e-6);
    assert_eq!(c.effective_pool_size(), 32);
    assert_eq!(c.effective_max_age_ms(), DEFAULT_MAX_AGE_MS as u64); // default
    let _ = fs::remove_file(&p);
  }

  #[test]
  fn garbage_json_falls_back_to_defaults() {
    let p = write_tmp("garbage", "not json at all");
    let c = load_from(&p);
    assert_eq!(c.effective_pool_size(), 16);
    let _ = fs::remove_file(&p);
  }

  #[test]
  fn out_of_range_values_are_clamped() {
    let p = write_tmp(
      "clamped",
      r#"{"q_rif":1.5,"pool_size":0,"r_remove":-1.0,"probe_rate":-2.0,"b_reuse":0.1}"#,
    );
    let c = load_from(&p);
    assert_eq!(c.effective_q_rif(), 1.0);
    assert_eq!(c.effective_pool_size(), 1);
    assert_eq!(c.effective_r_remove(), 0.0);
    assert_eq!(c.effective_probe_rate(), 0.0);
    assert_eq!(c.effective_b_reuse(), 1.0);
    let _ = fs::remove_file(&p);
  }

  #[test]
  fn unknown_field_is_rejected() {
    let p = write_tmp("unknown", r#"{"q_rif":0.9,"unknown_field":true}"#);
    let c = load_from(&p);
    // deny_unknown_fields → parse fails → defaults
    assert_eq!(c.effective_q_rif(), DEFAULT_Q_RIF);
    let _ = fs::remove_file(&p);
  }
}
