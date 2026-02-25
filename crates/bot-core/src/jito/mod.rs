// ─────────────────────────────────────────────────────────────────
// bot-core/src/jito/mod.rs
// Jito bundle types and configuration.
// ─────────────────────────────────────────────────────────────────

/// Jito block engine endpoints (rotate for redundancy).
#[derive(Debug, Clone)]
pub struct JitoConfig {
    pub block_engine_url: String,
    pub fallback_urls: Vec<String>,
    pub tip_account: String,
    pub min_tip_lamports: u64,
    pub max_tip_edge_bps: u16,
    pub bundle_timeout_ms: u64,
}

/// Status of a submitted Jito bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BundleStatus {
    Accepted,
    Landed,
    Dropped,
    Rejected,
    Unknown,
}
