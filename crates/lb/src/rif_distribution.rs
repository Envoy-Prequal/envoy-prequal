use statrs::distribution::{ContinuousCDF, Normal};

/// Computes the icdf_q value for the standard normal distribution. This is the value v for which
/// the area under the curve from -inf to v is equal to the specified quantile.
///
/// Preconditions:
/// - `0.0 <= quantile <= 1.0`
///
/// This method never panics
fn icdf_standard_normal(quantile: f64) -> f64 {
  debug_assert!((0.0 ..= 1.0).contains(&quantile));
  Normal::new(0.0, 1.0).unwrap().inverse_cdf(quantile)
}

/// Assumptions:
/// - The sum of squares of all samples will fit in a u64.
///
/// Invariants:
/// - `samples.len()` is greater than 0
/// - `size` is less than or equal to `samples.len()`
/// - `idx` is less than `samples.len()`
/// - Element before `idx`, respecting modular arithmetic, contains a sample, or there are no
///   samples.
/// - Samples are ordered from oldest to newest based on when `push()` was called, with `idx`
///   pointing at the oldest sample.
/// - `rif_acc` is the sum of all samples currently in the window
/// - `rif_sq_acc` is the sum of squares of all samples currently in the window
pub struct RifDistribution {
  samples: Vec<u32>,
  size: usize,
  idx: usize,
  rif_acc: u64,
  rif_sq_acc: u64,
  icdf_p: f64,
  q_rif: f64, // A/B variant: empirical quantile uses q_rif directly, not the Gaussian icdf_p
}

impl RifDistribution {
  /// Creates a new `RifDistribution` with the specified window size and quantile for the RIF
  /// threshold.
  ///
  /// Preconditions:
  /// - `window_size` is greater than 0
  /// - `0.0 <= q_rif <= 1.0`
  ///
  /// This method never panics
  pub fn new(window_size: usize, q_rif: f32) -> Self {
    debug_assert!(window_size > 0);
    debug_assert!((0.0 ..= 1.0).contains(&q_rif));
    Self {
      samples: vec![0; window_size],
      size: 0,
      idx: 0,
      rif_acc: 0,
      rif_sq_acc: 0,
      icdf_p: icdf_standard_normal(q_rif as f64),
      q_rif: q_rif as f64,
    }
  }

  #[allow(dead_code)]
  /// Preconditions:
  /// - `window_size` is greater than 0
  ///
  /// This method never panics
  pub fn set_window_size(&mut self, window_size: usize) {
    debug_assert!(window_size > 0);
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
  /// Sets the new quantile for the RIF threshold.
  ///
  /// Preconditions:
  /// - `0.0 <= q_rif <= 1.0`
  ///
  /// This methods never panics
  pub fn set_q_rif(&mut self, q_rif: f32) {
    debug_assert!((0.0 ..= 1.0).contains(&q_rif));
    self.icdf_p = icdf_standard_normal(q_rif as f64);
    self.q_rif = q_rif as f64;
  }

  /// This method never panics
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

  /// This method never panics
  pub fn get_rif_threshold(&self) -> u32 {
    // A/B VARIANT: EMPIRICAL quantile via in-place partition (quickselect, O(n) average — no full
    // sort), instead of the Gaussian approximation `mean + icdf_p * stddev`. Distribution-agnostic,
    // so it does not mis-place the hot/cold boundary on a multimodal/skewed RIF distribution.
    // Everything else in the LB is byte-identical to the Gaussian build.
    if self.size == 0 {
      return 0;
    }
    let mut window: Vec<u32> = self.samples[.. self.size].to_vec();
    let n = window.len();
    let k = ((self.q_rif * (n as f64 - 1.0)).round() as usize).min(n - 1);
    let (_, kth, _) = window.select_nth_unstable(k);
    *kth
  }
}

#[cfg(test)]
mod tests {
  use crate::rif_distribution::RifDistribution;

  // Hand-written full branch+region coverage
  #[test]
  fn basic_mean_test() {
    let mut distribution = RifDistribution::new(3, 0.5);
    distribution.push(25);
    distribution.push(50);
    distribution.push(75);
    assert_eq!(distribution.get_rif_threshold(), 50);
  }

  #[test]
  fn set_window_size_to_size_test() {
    let mut distribution = RifDistribution::new(3, 0.5);
    distribution.push(25);
    distribution.push(50);
    distribution.push(75);
    distribution.set_window_size(3);
    assert_eq!(distribution.get_rif_threshold(), 50);
  }

  #[test]
  fn set_window_size_shrink_window_test() {
    let mut distribution = RifDistribution::new(3, 0.5);
    distribution.push(25);
    distribution.push(50);
    distribution.push(75);
    distribution.set_window_size(1);
    assert_eq!(distribution.get_rif_threshold(), 75);
  }

  #[test]
  fn set_window_size_grow_window_size_test() {
    let mut distribution = RifDistribution::new(3, 0.5);
    distribution.push(25);
    distribution.push(50);
    distribution.push(75);
    distribution.set_window_size(400);
    assert_eq!(distribution.get_rif_threshold(), 50);
  }

  #[test]
  fn no_variance_is_mean_test() {
    let mut distribution = RifDistribution::new(3, 0.5);
    distribution.push(999);
    assert_eq!(distribution.get_rif_threshold(), 999);
  }

  #[test]
  fn q_rif_is_zero_test() {
    let mut distribution = RifDistribution::new(3, 0.0);
    distribution.push(999);
    distribution.push(1000);
    assert_eq!(distribution.get_rif_threshold(), 0);
  }

  #[test]
  fn q_rif_is_one_test() {
    // q_rif = 1 means the threshold is infinity, so all probes are cold
    let mut distribution = RifDistribution::new(3, 1.0);
    distribution.push(1);
    distribution.push(500);
    distribution.push(1000);
    assert_eq!(distribution.get_rif_threshold(), u32::MAX);
  }

  #[test]
  fn set_q_rif_test() {
    let mut distribution = RifDistribution::new(3, 0.0);
    distribution.push(999);
    distribution.push(1000);
    assert_eq!(distribution.get_rif_threshold(), 0);
    distribution.set_q_rif(0.5);
    assert_eq!(distribution.get_rif_threshold(), 999);
  }

  #[test]
  fn full_window_test() {
    let mut distribution = RifDistribution::new(2, 0.5);
    distribution.push(999);
    distribution.push(1000);
    distribution.push(1);
    distribution.push(1);
    assert_eq!(distribution.get_rif_threshold(), 1);
  }

  // AI-assisted coverage
  #[test]
  fn partial_fill_uses_size_not_capacity_test() {
    // create a larger window but only push a few values
    let mut distribution = RifDistribution::new(4, 0.5);
    distribution.push(10);
    distribution.push(20);
    // mean should be computed over two samples (10 and 20) -> 15
    assert_eq!(distribution.get_rif_threshold(), 15);
  }

  #[test]
  fn grow_window_then_push_keeps_new_values_test() {
    // push into a small window, grow it, then push more values into the new slots
    let mut d = RifDistribution::new(3, 0.5);
    d.push(10);
    d.push(20);
    d.push(30);
    // grow to 5 -> internal buffer will have two zero slots appended
    d.set_window_size(5);
    d.push(40);
    d.push(50);
    // final samples in use should be 10,20,30,40,50 -> mean = 30
    assert_eq!(d.get_rif_threshold(), 30);
  }
}
