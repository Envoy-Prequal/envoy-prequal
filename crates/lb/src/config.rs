//! Static PrequalLbConfig loaded once at LB init from a JSON file.
//!
//! Path comes from PREQUAL_CONFIG_PATH env var, defaulting to
//! /etc/envoy/prequal.json. Missing file or parse errors fall back to the
//! paper-recommended defaults (with an stderr line so the operator notices).
use envoy_proxy_dynamic_modules_rust_sdk::{envoy_log_critical, envoy_log_error, envoy_log_warn};
use serde::Deserialize;
use std::fs;
use std::path::{Path, PathBuf};

const DEFAULT_Q_RIF: f32 = 0.6;
const DEFAULT_PROBE_RATE: f32 = 2.0;
const DEFAULT_POOL_SIZE: u32 = 16;
const DEFAULT_MAX_AGE_MS: u32 = 100;
const DEFAULT_R_REMOVE: f32 = 0.5;
const DEFAULT_REUSE_DELTA: f32 = 0.0;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrequalLbConfig {
  pub q_rif: Option<f32>,
  pub probe_rate: Option<f32>,
  pub pool_size: Option<u32>,
  pub max_age_ms: Option<u32>,
  pub rif_distribution_window: Option<u32>,
  pub r_remove: Option<f32>,
  pub reuse_delta: Option<f32>,
}

impl PrequalLbConfig {
  /// Get the configured q_rif value, or the default if it was not configured.
  ///
  /// This method never panics
  pub fn effective_q_rif(&self) -> f32 {
    self.q_rif.unwrap_or(DEFAULT_Q_RIF)
  }

  /// Get the configured probe rate, or the default if it was not configured.
  ///
  /// This method never panics
  pub fn effective_probe_rate(&self) -> f64 {
    self.probe_rate.unwrap_or(DEFAULT_PROBE_RATE) as f64
  }

  /// Get the configured pool size, or the default if it was not configured.
  ///
  /// This method never panics
  pub fn effective_pool_size(&self) -> usize {
    self.pool_size.unwrap_or(DEFAULT_POOL_SIZE) as usize
  }

  /// Get the configured max age, or the default if it was not configured.
  ///
  /// This method never panics
  pub fn effective_max_age_ms(&self) -> u64 {
    self.max_age_ms.unwrap_or(DEFAULT_MAX_AGE_MS) as u64
  }

  /// Get the configured rif distribution window size, or the default if it was not configured.
  ///
  /// This method never panics
  pub fn effective_window_size(&self) -> usize {
    self.rif_distribution_window.unwrap_or(100) as usize
  }

  /// Get the configured r_remove value, or the default if it was not configured.
  ///
  /// This method never panics
  pub fn effective_r_remove(&self) -> f32 {
    self.r_remove.unwrap_or(DEFAULT_R_REMOVE)
  }

  /// Get the configured reuse delta value, or the default if it was not configured.
  ///
  /// This method never panics
  pub fn effective_reuse_delta(&self) -> f32 {
    self.reuse_delta.unwrap_or(DEFAULT_REUSE_DELTA)
  }

  /// Validate the config values, ensuring each value is within permitted range. Returns a unit as
  /// Ok if all values are valid, or a vector of error strings for each invalid value.
  ///
  /// This method never panics
  pub fn validate(&self) -> Result<(), Vec<String>> {
    let mut errs = Vec::<String>::new();

    let q_rif = self.effective_q_rif();
    if !q_rif.is_finite() || !(0.0 ..= 1.0).contains(&q_rif) {
      errs.push(format!(
        "q_rif {} out of range or not finite (expected 0.0..=1.0)",
        q_rif
      ));
    }

    let probe_rate = self.effective_probe_rate();
    if !probe_rate.is_finite() || probe_rate < 0.0 {
      errs.push(format!(
        "probe_rate {} must be finite and >= 0.0",
        probe_rate
      ));
    }

    let pool_size = self.effective_pool_size();
    if pool_size == 0 {
      errs.push(format!("pool_size {} out of allowed range.", pool_size));
    }

    let max_age_ms = self.effective_max_age_ms();
    if max_age_ms == 0 {
      errs.push("max_age_ms cannot be zero".to_string());
    }

    let rif_distribution_window = self.effective_window_size();
    if rif_distribution_window == 0 {
      errs.push("rif_distribution_window cannot be zero".to_string());
    }

    let r_remove = self.effective_r_remove();
    if !r_remove.is_finite() || r_remove < 0.0 {
      errs.push(format!("r_remove {} must be finite and >= 0.0", r_remove));
    }

    let reuse_delta = self.effective_reuse_delta();
    if !reuse_delta.is_finite() || reuse_delta < -1.0 {
      errs.push(format!(
        "reuse_delta {} must be finite and >= -1.0;",
        reuse_delta
      ));
    }

    if errs.is_empty() { Ok(()) } else { Err(errs) }
  }
}

/// Load the prequal config from the path specified in `PREQUAL_CONFIG_PATH`, or
/// `/etc/envoy/prequal.json` if the env var is not set. If the file is missing or cannot be read,
/// or any of its parameters are missing, default values are returned.
///
/// The config is validated, and returned if this passes. Otherwise `None` is returned.
///
/// This method never panics.
pub fn load() -> Option<PrequalLbConfig> {
  let path: PathBuf = std::env::var_os("PREQUAL_CONFIG_PATH")
    .map(PathBuf::from)
    .unwrap_or_else(|| PathBuf::from("/etc/envoy/prequal.json"));

  load_path(&path)
}

/// Load the prequal config from a specific path.
pub fn load_path(path: &Path) -> Option<PrequalLbConfig> {
  let config = load_from(path);
  match config.validate() {
    Ok(()) => Some(config),
    Err(errs) => {
      for e in errs {
        envoy_log_critical!("Invalid config in: {}", e);
      }
      None
    },
  }
}

/// This method never panics.
fn load_from(path: &Path) -> PrequalLbConfig {
  let bytes = match fs::read(path) {
    Ok(b) => b,
    Err(e) => {
      envoy_log_warn!("Cannot read {} ({e}); using defaults", path.display());
      return PrequalLbConfig::default();
    },
  };
  match serde_json::from_slice::<PrequalLbConfig>(&bytes) {
    Ok(cfg) => cfg,
    Err(e) => {
      envoy_log_error!("Failed to parse {} ({e}); using defaults", path.display());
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
    assert_eq!(c.effective_r_remove(), DEFAULT_R_REMOVE);
    assert_eq!(c.effective_reuse_delta(), DEFAULT_REUSE_DELTA);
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
    assert_eq!(c.effective_pool_size(), DEFAULT_POOL_SIZE as usize);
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

  #[test]
  fn validate_defaults_accepted() {
    let config = PrequalLbConfig::default();
    assert!(config.validate().is_ok());
  }

  #[test]
  fn validate_boundary_values_below_are_accepted() {
    let config = PrequalLbConfig {
      q_rif: Some(0.0),
      probe_rate: Some(0.0),
      pool_size: Some(1),
      max_age_ms: Some(1),
      rif_distribution_window: Some(1),
      r_remove: Some(0.0),
      reuse_delta: Some(-1.0),
    };
    assert!(config.validate().is_ok());
  }

  #[test]
  fn validate_boundary_values_above_are_accepted() {
    let config = PrequalLbConfig {
      q_rif: Some(1.0),
      ..Default::default()
    };
    assert!(config.validate().is_ok());
  }

  #[test]
  fn validate_invalid_q_rif_rejected() {
    let config = PrequalLbConfig {
      q_rif: Some(1.5),
      ..Default::default()
    };
    assert!(config.validate().is_err());
  }

  #[test]
  fn validate_negative_probe_rate_rejected() {
    let config = PrequalLbConfig {
      probe_rate: Some(-1.0),
      ..Default::default()
    };
    assert!(config.validate().is_err());
  }

  #[test]
  fn validate_zero_pool_size_rejected() {
    let config = PrequalLbConfig {
      pool_size: Some(0),
      ..Default::default()
    };
    assert!(config.validate().is_err());
  }

  #[test]
  fn validate_other_invalid_fields_rejected() {
    // max_age_ms cannot be zero
    assert!(
      PrequalLbConfig {
        max_age_ms: Some(0),
        ..Default::default()
      }
      .validate()
      .is_err()
    );
    // rif_distribution_window cannot be zero
    assert!(
      PrequalLbConfig {
        rif_distribution_window: Some(0),
        ..Default::default()
      }
      .validate()
      .is_err()
    );
    // r_remove < 0.0 or not finite
    assert!(
      PrequalLbConfig {
        r_remove: Some(-0.1),
        ..Default::default()
      }
      .validate()
      .is_err()
    );
    assert!(
      PrequalLbConfig {
        r_remove: Some(f32::NAN),
        ..Default::default()
      }
      .validate()
      .is_err()
    );
    // reuse_delta < -1.0 or not finite
    assert!(
      PrequalLbConfig {
        reuse_delta: Some(-1.5),
        ..Default::default()
      }
      .validate()
      .is_err()
    );
    assert!(
      PrequalLbConfig {
        reuse_delta: Some(f32::NAN),
        ..Default::default()
      }
      .validate()
      .is_err()
    );
  }

  #[test]
  fn test_load_function() {
    // Valid config path
    let p = write_tmp("load_valid", r#"{"pool_size":20}"#);
    let c = load_path(&p).unwrap();
    assert_eq!(c.effective_pool_size(), 20);
    let _ = fs::remove_file(&p);

    // Invalid config → None
    let p = write_tmp("load_invalid", r#"{"pool_size":0}"#);
    assert!(load_path(&p).is_none());
    let _ = fs::remove_file(&p);
  }
}
