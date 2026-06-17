/// Response header carrying the replica's current requests-in-flight count.
pub const HEADER_RIF: &str = "x-prequal-rif";
/// Response header carrying the replica's estimated latency in microseconds.
pub const HEADER_LATENCY_US: &str = "x-prequal-latency-us";

#[derive(Debug, Clone, Copy)]
pub struct ProbePayload {
  pub rif: u32,
  pub latency_us: u32,
}

impl ProbePayload {
  /// Encode the payload as `(name, value)` header pairs for a probe response.
  pub fn to_header_pairs(&self) -> [(&'static str, String); 2] {
    [
      (HEADER_RIF, self.rif.to_string()),
      (HEADER_LATENCY_US, self.latency_us.to_string()),
    ]
  }

  /// Decode a payload from probe-response header values, returning `None` if a
  /// header is missing or unparseable.
  pub fn from_header_values(rif: Option<&str>, latency_us: Option<&str>) -> Option<Self> {
    Some(ProbePayload {
      rif: rif?.trim().parse().ok()?,
      latency_us: latency_us?.trim().parse().ok()?,
    })
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn header_round_trip() {
    let payload = ProbePayload {
      rif: 7,
      latency_us: 1234,
    };
    let pairs = payload.to_header_pairs();
    let decoded = ProbePayload::from_header_values(Some(&pairs[0].1), Some(&pairs[1].1)).unwrap();
    assert_eq!(decoded.rif, 7);
    assert_eq!(decoded.latency_us, 1234);
  }

  #[test]
  fn missing_or_malformed_headers_yield_none() {
    assert!(ProbePayload::from_header_values(None, Some("1")).is_none());
    assert!(ProbePayload::from_header_values(Some("1"), None).is_none());
    assert!(ProbePayload::from_header_values(Some("abc"), Some("1")).is_none());
  }
}
