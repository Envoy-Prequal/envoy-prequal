use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, Clone, Copy)]
pub struct ProbePayload {
    pub rif: u32,
    pub latency_us: u32,
}
