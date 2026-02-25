// ─────────────────────────────────────────────────────────────────
// bot-core/examples/safety_gate.rs
// Integration example: how RegimeFilter + TokenValidator compose
// as the pre-trade safety gate.
//
// Run: cargo run --example safety_gate -- <MINT_ADDRESS>
// ─────────────────────────────────────────────────────────────────
//
//  ┌───────────────┐     Hot?      ┌──────────────────┐    Clean?     ┌───────────┐
//  │ RegimeFilter  │ ─────────────►│  TokenValidator   │ ────────────►│ EXECUTION │
//  │ (impulse+     │    yes        │  (clusters +      │    yes        │           │
//  │  reclaim %)   │               │   volume delta)   │               │  proceed  │
//  └───────┬───────┘               └────────┬──────────┘               └───────────┘
//          │ Cold                           │ HighRisk / Invalid
//          ▼                                ▼
//     ╔═══════════╗                  ╔═══════════════╗
//     ║ DO NOT    ║                  ║ DO NOT TRADE  ║
//     ║ TRADE     ║                  ║ (flagged)     ║
//     ╚═══════════╝                  ╚═══════════════╝

use std::str::FromStr;
use solana_sdk::pubkey::Pubkey;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;
use tokio::time::Duration;

// Hypothetical imports from bot-core.
// In the real workspace these are:
//   use bot_core::regime::filter::{RegimeFilter, MarketStatus};
//   use bot_core::filter::token_validator::{TokenValidator, ClusterRisk, TokenValidation};
//   use bot_core::helius::client::HeliusClient;
//   use bot_core::rate_limit::{RateLimiter, RateLimitConfig};
//   use bot_core::error::{BotError, BotResult};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ── Observability ───────────────────────────────────────────
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .json()
        .init();

    // ── Parse CLI arg ───────────────────────────────────────────
    let mint_str = std::env::args()
        .nth(1)
        .unwrap_or_else(|| {
            eprintln!("Usage: safety_gate <MINT_PUBKEY>");
            std::process::exit(1);
        });
    let mint = Pubkey::from_str(&mint_str)?;

    // ── Build shared infrastructure ─────────────────────────────
    let api_key = std::env::var("HELIUS_API_KEY")
        .map_err(|_| "HELIUS_API_KEY env var not set")?;

    let limiter = RateLimiter::new(RateLimitConfig::helius_developer());
    let client = HeliusClient::new(api_key, limiter)?;

    // ── Construct the safety gate agents ─────────────────────────
    let regime_filter = RegimeFilter::new(client.clone());
    let token_validator = TokenValidator::new(client.clone());

    // ═══════════════════════════════════════════════════════════════
    // GATE 1: Regime Check
    // ═══════════════════════════════════════════════════════════════
    info!(mint = %mint, "GATE 1: running regime classification...");

    let regime_report = regime_filter.classify(&mint).await;

    info!(
        status = ?regime_report.status,
        qualifying = regime_report.qualifying_count,
        total = regime_report.total_evaluated,
        pct = format!("{:.1}%", regime_report.qualifying_pct * 100.0),
        "regime classification result"
    );

    if !regime_report.status.is_tradeable() {
        error!(
            mint = %mint,
            "❌ GATE 1 FAILED: Market is Cold — aborting trade pipeline"
        );
        // In the real bot, this returns early / sets the circuit breaker.
        return Ok(());
    }
    info!("✅ GATE 1 PASSED: Market is Hot");

    // ═══════════════════════════════════════════════════════════════
    // GATE 2: Token Validation (Clusters + Volume Delta)
    // ═══════════════════════════════════════════════════════════════
    info!(mint = %mint, "GATE 2: running token validation...");

    // In the real bot, these slot numbers come from the regime filter's
    // detection of the impulse and reclaim candle boundaries.
    let impulse_start_slot = 279_999_900; // placeholder
    let impulse_end_slot   = 280_000_000; // placeholder
    let reclaim_start_slot = 280_000_000; // placeholder
    let reclaim_end_slot   = 280_000_100; // placeholder

    let validation = token_validator
        .validate(
            &mint,
            impulse_start_slot,
            impulse_end_slot,
            reclaim_start_slot,
            reclaim_end_slot,
        )
        .await;

    // ── Cluster report ──────────────────────────────────────────
    match &validation.cluster_risk {
        ClusterRisk::Clean => {
            info!("  ✅ Cluster analysis: Clean");
        }
        ClusterRisk::HighRiskCluster {
            lead_wallet,
            clustered_holders,
            total_holders_checked,
            pct,
        } => {
            error!(
                lead = %lead_wallet,
                clustered = clustered_holders,
                total = total_holders_checked,
                pct = format!("{:.1}%", pct * 100.0),
                "  ❌ Cluster analysis: HIGH RISK — coordinated wallets detected"
            );
        }
        ClusterRisk::MultiCluster {
            cluster_count,
            largest_cluster_pct,
        } => {
            error!(
                clusters = cluster_count,
                largest_pct = format!("{:.1}%", largest_cluster_pct * 100.0),
                "  ❌ Cluster analysis: MULTI-CLUSTER — multiple coordinated groups"
            );
        }
    }

    // ── Reclaim report ──────────────────────────────────────────
    let rv = &validation.reclaim_valid;
    if rv.is_valid {
        info!(
            unique_signers = rv.unique_signers,
            total_txs = rv.total_transactions,
            top_signer_pct = format!("{:.1}%", rv.top_signer_pct * 100.0),
            "  ✅ Reclaim validation: PASSED"
        );
    } else {
        error!(
            unique_signers = rv.unique_signers,
            total_txs = rv.total_transactions,
            top_signer_pct = format!("{:.1}%", rv.top_signer_pct * 100.0),
            "  ❌ Reclaim validation: FAILED (wash trading suspected)"
        );
    }

    // ── Final gate ──────────────────────────────────────────────
    if validation.tradeable {
        info!(
            mint = %mint,
            "✅ GATE 2 PASSED — ALL CLEAR: token approved for execution"
        );
    } else {
        error!(
            mint = %mint,
            "❌ GATE 2 FAILED — TRADE BLOCKED"
        );
    }

    Ok(())
}

// Placeholder type aliases for the example to compile standalone.
// In the real workspace, these come from bot_core.
use std::collections::HashMap;

struct RateLimitConfig;
impl RateLimitConfig {
    fn helius_developer() -> Self { Self }
}

struct RateLimiter;
impl RateLimiter {
    fn new(_: RateLimitConfig) -> Self { Self }
}

#[derive(Clone)]
struct HeliusClient;
impl HeliusClient {
    fn new(_: String, _: RateLimiter) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self)
    }
}

struct RegimeFilter;
impl RegimeFilter {
    fn new(_: HeliusClient) -> Self { Self }
    async fn classify(&self, _: &Pubkey) -> RegimeReport {
        RegimeReport {
            status: MarketStatus::Hot,
            qualifying_count: 4,
            total_evaluated: 10,
            qualifying_pct: 0.40,
        }
    }
}

struct RegimeReport {
    status: MarketStatus,
    qualifying_count: usize,
    total_evaluated: usize,
    qualifying_pct: f64,
}

#[derive(Debug)]
enum MarketStatus { Hot, Cold }
impl MarketStatus {
    fn is_tradeable(&self) -> bool { matches!(self, MarketStatus::Hot) }
}

struct TokenValidator;
impl TokenValidator {
    fn new(_: HeliusClient) -> Self { Self }
    async fn validate(
        &self,
        _mint: &Pubkey,
        _impulse_start_slot: u64,
        _impulse_end_slot: u64,
        _reclaim_start_slot: u64,
        _reclaim_end_slot: u64,
    ) -> TokenValidation {
        TokenValidation {
            cluster_risk: ClusterRisk::Clean,
            reclaim_valid: ReclaimValidation {
                is_valid: true,
                unique_signers: 23,
                total_transactions: 45,
                top_signer_pct: 0.089,
            },
            tradeable: true,
        }
    }
}

enum ClusterRisk {
    Clean,
    HighRiskCluster { lead_wallet: String, clustered_holders: usize, total_holders_checked: usize, pct: f64 },
    MultiCluster { cluster_count: usize, largest_cluster_pct: f64 },
}

struct ReclaimValidation { is_valid: bool, unique_signers: usize, total_transactions: usize, top_signer_pct: f64 }
struct TokenValidation { cluster_risk: ClusterRisk, reclaim_valid: ReclaimValidation, tradeable: bool }
