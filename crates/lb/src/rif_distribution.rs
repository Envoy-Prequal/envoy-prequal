use statrs::distribution::{ContinuousCDF, Normal};

fn icdf_standard_normal(p: f64) -> f64 {
  Normal::new(0.0, 1.0).unwrap().inverse_cdf(p)
}

pub struct RifDistribution {
  samples: Vec<u32>,
  size: usize,
  idx: usize,
  rif_acc: u64,
  rif_sq_acc: u64,
  icdf_p: f64,
}

impl RifDistribution {
  pub fn new(window_size: usize, q_rif: f32) -> Self {
    Self {
      samples: vec![0; window_size.max(1)],
      size: 0,
      idx: 0,
      rif_acc: 0,
      rif_sq_acc: 0,
      icdf_p: icdf_standard_normal(q_rif as f64),
    }
  }

  #[allow(dead_code)]
  pub fn set_window_size(&mut self, window_size: usize) {
    let window_size = window_size.max(1);
    if window_size == self.samples.len() {
      return;
    }

    if window_size > self.samples.len() {
      // Rotate so newest sample is last element
      self.samples.rotate_left(self.idx);
      self.idx = self.samples.len();
      self.samples.resize(window_size, 0);
    } else {
      // Rotate so idx is at end of new samples window, truncate will then remove oldest samples
      let rotate = (self.samples.len() + window_size - self.idx) % self.samples.len();
      self.samples.rotate_right(rotate);
      self.idx = 0;

      // Remove samples above new window size
      for i in window_size .. self.samples.len() {
        self.rif_acc -= self.samples[i] as u64;
        self.rif_sq_acc -= (self.samples[i] as u64).pow(2);
      }
      self.samples.truncate(window_size);
      self.size = self.size.min(window_size);
    }
  }

  #[allow(dead_code)]
  pub fn set_q_rif(&mut self, q_rif: f32) {
    self.icdf_p = icdf_standard_normal(q_rif as f64);
  }

  pub fn push(&mut self, rif: u32) {
    if self.size < self.samples.len() {
      self.size += 1;
    }

    self.rif_acc += rif as u64;
    self.rif_acc -= self.samples[self.idx] as u64;
    self.rif_sq_acc += (rif as u64).pow(2);
    self.rif_sq_acc -= (self.samples[self.idx] as u64).pow(2);
    self.samples[self.idx] = rif;
    self.idx = (self.idx + 1) % self.samples.len();
  }

  #[allow(dead_code)] // A/B branch bypasses the estimator (empirical threshold instead)
  pub fn get_rif_threshold(&self) -> u32 {
    let n = self.size.max(1) as f64;
    let mean = self.rif_acc as f64 / n;
    let variance = (self.rif_sq_acc as f64 / n) - mean.powi(2);
    if variance <= 0.0 {
      mean as u32
    } else {
      (mean + self.icdf_p * variance.sqrt()) as u32
    }
  }
}
