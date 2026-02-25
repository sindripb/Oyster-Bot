// ─────────────────────────────────────────────────────────────────
// bot-core/src/jito/mod.rs
// Jito bundle submission layer
//
// Flow: ScoredSignal → build txs → wrap in Bundle → submit via gRPC
//       → track BundleResult → report back as FillReport
//
// Key integration points:
//   - jito-searcher-client: gRPC connection to block engine
//   - jito-protos: protobuf types for Bundle, BundleResult
//   - Tip calculation: dynamic based on expected edge vs. competition
// ─────────────────────────────────────────────────────────────────

pub mod bundle;
pub mod searcher;
pub mod tip_calculator;

use crate::error::{BotError, BotResult};

/// Jito block engine endpoints (rotate for redundancy).
#[derive(Debug, Clone)]
pub struct JitoConfig {
    /// Primary block engine gRPC endpoint
    pub block_engine_url: String,
    /// Fallback endpoints for failover
    pub fallback_urls: Vec<String>,
    /// Tip account (Jito tip distribution program)
    pub tip_account: String,
    /// Minimum tip in lamports (floor to ensure bundle inclusion)
    pub min_tip_lamports: u64,
    /// Maximum tip as basis points of expected edge
    pub max_tip_edge_bps: u16,
    /// Bundle timeout before considering it dropped
    pub bundle_timeout_ms: u64,
}

/// Status of a submitted Jito bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BundleStatus {
    /// Accepted by block engine, awaiting leader slot
    Accepted,
    /// Landed in a block
    Landed,
    /// Dropped — leader slot passed without inclusion
    Dropped,
    /// Rejected by block engine (simulation failure, etc.)
    Rejected,
    /// Unknown — confirmation timed out
    Unknown,
}
