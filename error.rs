// ─────────────────────────────────────────────────────────────────
// bot-core/src/error.rs
// Unified error type — zero unwrap() policy enforced here.
// ─────────────────────────────────────────────────────────────────

use thiserror::Error;

/// Convenience alias used across the entire codebase.
pub type BotResult<T> = Result<T, BotError>;

#[derive(Debug, Error)]
pub enum BotError {
    // ── Solana / RPC ────────────────────────────────────────────
    #[error("solana client error: {0}")]
    SolanaClient(#[from] solana_sdk::transport::TransportError),

    #[error("rpc request failed: {0}")]
    RpcRequest(String),

    #[error("transaction simulation failed — logs: {logs:?}")]
    SimulationFailed { logs: Vec<String> },

    #[error("transaction expired: signature {signature} not confirmed within {timeout_ms}ms")]
    TxExpired { signature: String, timeout_ms: u64 },

    // ── Anchor / Program ────────────────────────────────────────
    #[error("anchor error code {code}: {msg}")]
    AnchorProgram { code: u32, msg: String },

    #[error("account deserialization failed for {pubkey}: {reason}")]
    AccountDeserialize { pubkey: String, reason: String },

    // ── Helius ──────────────────────────────────────────────────
    #[error("helius webhook delivery error: {0}")]
    HeliusWebhook(String),

    #[error("helius DAS API error: {0}")]
    HeliusDas(String),

    #[error("helius priority fee oracle unavailable: {0}")]
    HeliusPriorityFee(String),

    #[error("helius rate limited: {calls_attempted} calls attempted, bucket exhausted")]
    HeliusRateLimited { calls_attempted: u32 },

    // ── Jito ────────────────────────────────────────────────────
    #[error("jito bundle rejected: {reason}")]
    JitoBundleRejected { reason: String },

    #[error("jito searcher client connection failed: {0}")]
    JitoConnection(String),

    #[error("jito tip calculation error: expected {expected_lamports}, available {available_lamports}")]
    JitoTipInsufficient {
        expected_lamports: u64,
        available_lamports: u64,
    },

    // ── Regime Agent ────────────────────────────────────────────
    #[error("regime classification failed: insufficient data ({samples} samples, need {min_required})")]
    RegimeInsufficientData { samples: usize, min_required: usize },

    #[error("regime transition rejected: {from} → {to} blocked by cooldown ({remaining_ms}ms)")]
    RegimeTransitionCooldown {
        from: String,
        to: String,
        remaining_ms: u64,
    },

    // ── Filter Agent ────────────────────────────────────────────
    #[error("signal rejected: score {score:.4} below threshold {threshold:.4}")]
    SignalBelowThreshold { score: f64, threshold: f64 },

    #[error("cluster analysis: {mint} flagged — {clustered}/{total} holders ({pct:.1}%) share lead wallet {lead}")]
    HighRiskCluster {
        mint: String,
        lead: String,
        clustered: usize,
        total: usize,
        pct: f64,
    },

    #[error("reclaim validation failed for {mint}: only {unique_signers} unique signers (need {min_required})")]
    ReclaimInsufficientSigners {
        mint: String,
        unique_signers: usize,
        min_required: usize,
    },

    #[error("token validation blocked trade on {mint}: cluster={cluster_safe}, reclaim={reclaim_valid}")]
    TokenValidationFailed {
        mint: String,
        cluster_safe: bool,
        reclaim_valid: bool,
    },

    // ── Execution Agent ─────────────────────────────────────────
    #[error("execution guard tripped: {guard}")]
    ExecutionGuardTripped { guard: String },

    #[error("slippage exceeded: expected {expected_bps}bps, got {actual_bps}bps")]
    SlippageExceeded { expected_bps: u16, actual_bps: u16 },

    #[error("position limit reached: {current}/{max} concurrent positions")]
    PositionLimitReached { current: usize, max: usize },

    // ── Monitor / Risk ──────────────────────────────────────────
    #[error("circuit breaker OPEN: {reason}")]
    CircuitBreakerOpen { reason: String },

    #[error("daily drawdown limit hit: {drawdown_bps}bps exceeds {limit_bps}bps")]
    DrawdownLimitHit { drawdown_bps: u16, limit_bps: u16 },

    // ── Infrastructure ──────────────────────────────────────────
    #[error("config error: {0}")]
    Config(String),

    #[error("channel closed: {channel_name}")]
    ChannelClosed { channel_name: String },

    #[error("websocket error: {0}")]
    WebSocket(String),

    #[error("grpc error: {0}")]
    Grpc(#[from] tonic::Status),

    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("timeout after {ms}ms: {operation}")]
    Timeout { ms: u64, operation: String },
}

// ── Convenience conversions ─────────────────────────────────────

impl From<serde_json::Error> for BotError {
    fn from(e: serde_json::Error) -> Self {
        Self::Serialization(e.to_string())
    }
}

impl From<borsh::io::Error> for BotError {
    fn from(e: borsh::io::Error) -> Self {
        Self::Serialization(format!("borsh: {e}"))
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for BotError {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(e.to_string())
    }
}
