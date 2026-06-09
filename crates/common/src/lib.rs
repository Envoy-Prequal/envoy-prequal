#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProbePayload {
  pub rif: u32,
  pub latency_us: u32,
}

impl ProbePayload {
  /// Encodes to `q=<rif>,l=<latency_us>`
  pub fn to_load_header(&self) -> String {
    format!("q={},l={}", self.rif, self.latency_us)
  }
}

/// Parses into a [`ProbePayload`].
/// returns `None` if either `q` or `l` is missing or not a valid `u32`.
/// Key order is tolerated, unknown keys are ignored.
pub fn parse_load_header(s: &str) -> Option<ProbePayload> {
  let mut rif = None;
  let mut latency_us = None;
  for part in s.split(',') {
    let Some((key, value)) = part.split_once('=') else {
      continue;
    };
    match key.trim() {
      "q" => rif = Some(value.trim().parse().ok()?),
      "l" => latency_us = Some(value.trim().parse().ok()?),
      _ => {},
    }
  }
  Some(ProbePayload {
    rif: rif?,
    latency_us: latency_us?,
  })
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn load_header_round_trip() {
    let payload = ProbePayload {
      rif: 3,
      latency_us: 1500,
    };
    assert_eq!(payload.to_load_header(), "q=3,l=1500");
    assert_eq!(parse_load_header(&payload.to_load_header()), Some(payload));
  }

  #[test]
  fn parse_tolerates_order_and_unknown_keys() {
    assert_eq!(
      parse_load_header("l=42,q=7,x=ignored"),
      Some(ProbePayload {
        rif: 7,
        latency_us: 42
      })
    );
    assert_eq!(
      parse_load_header("q=3,l=5,"),
      Some(ProbePayload {
        rif: 3,
        latency_us: 5
      })
    );
  }

  #[test]
  fn parse_rejects_malformed() {
    assert_eq!(parse_load_header(""), None); // no q/l
    assert_eq!(parse_load_header("q=3"), None); // missing l
    assert_eq!(parse_load_header("q=,l=5"), None); // empty value
    assert_eq!(parse_load_header("q=abc,l=5"), None); // non-numeric
    assert_eq!(parse_load_header("q3,l5"), None); // no '='
  }
}
