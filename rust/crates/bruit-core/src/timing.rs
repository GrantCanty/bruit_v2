/// Monotonic boundaries carried with the exact published book view.
#[derive(Debug, Clone)]
pub struct StageTiming {
    pub frame_id: u64,
    pub decode_started: std::time::Instant,
    pub decoded: std::time::Instant,
    pub applied: std::time::Instant,
    pub publishing: std::time::Instant,
}
