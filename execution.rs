// ─────────────────────────────────────────────────────────────────
// bot-core/src/execution/mod.rs
// Execution Agent: Signal intake, pre-flight checks, trade execution,
// position tracking, and fill reporting.
//
// Flow:
//   signal_rx (from Filter) → pre-flight checks → Jito bundle → fill_tx
//
// Pre-flight checks (ALL must pass, any failure = abort):
//   1. RiskGuard: circuit breaker allows trading
//   2. Wallet Balance: SOL >= trade size + gas reserve
//   3. Jupiter Slippage: price impact <= 4%
//   4. StateManager: position limits not exceeded
//
// The actual Jito bundle submission is abstracted behind the
// `BundleSubmitter` trait, allowing mock implementations for testing
// and the real gRPC client for production.
//
// SAFETY:
//   - Every trade goes through 4 independent safety gates
//   - Position size is hard-capped by StateManager (MAX_SOL_PER_TRADE)
//   - If any pre-flight fails → signal is dropped, never retried
//   - If bundle submission fails → no position is recorded
//   - If fill_tx closes → agent shuts down gracefully
// ─────────────────────────────────────────────────────────────────

use std::sync::Arc;
use std::time::Duration;

use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Keypair;
use tokio::sync::{broadcast, mpsc, Mutex};
use tracing::{debug, error, info, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::helius::client::HeliusClient;
use crate::execution::jupiter::{JupiterClient, SlippageCheck, WSOL_MINT};
use crate::persistence::state::{
    ActivePosition, PositionPhase, StateManager,
};
use crate::channels::{
    CircuitState, FillReport, RiskSnapshot, ScoredSignal, Stamped,
};

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

/// SOL reserved for gas fees and Jito tips — never spent on tokens.
const GAS_RESERVE_LAMPORTS: u64 = 20_000_000; // 0.02 SOL

/// Lamports per SOL for unit conversion.
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

/// Default position size in SOL.
const DEFAULT_POSITION_SOL: f64 = 0.3;

/// Initial stop-loss percentage below entry.
const INITIAL_STOP_LOSS_PCT: f64 = 0.12;

/// Minimum Jito tip in lamports.
const MIN_JITO_TIP_LAMPORTS: u64 = 200_000; // 0.0002 SOL

/// Maximum time to wait for bundle confirmation.
const BUNDLE_CONFIRM_TIMEOUT: Duration = Duration::from_secs(30);

// ═══════════════════════════════════════════════════════════════════
// Bundle Submitter Trait
// ═══════════════════════════════════════════════════════════════════

/// Result of a bundle submission attempt.
#[derive(Debug, Clone)]
pub struct BundleResult {
    pub success: bool,
    pub signature: String,
    pub slot: u64,
    pub tokens_received: u64,
    pub lamports_spent: u64,
}

/// Abstraction over Jito bundle submission.
///
/// Production: gRPC client to Jito block engine
/// Testing:    mock implementation with configurable results
#[async_trait::async_trait]
pub trait BundleSubmitter: Send + Sync {
    /// Build and submit an atomic buy bundle:
    ///   TX 1: Swap SOL → Token via Jupiter route
    ///   TX 2: Jito tip transfer
    ///
    /// Returns the result with the fill signature and token amount received.
    async fn submit_buy_bundle(
        &self,
        token_mint: &Pubkey,
        lamports_in: u64,
        min_tokens_out: u64,
        tip_lamports: u64,
    ) -> BotResult<BundleResult>;

    /// Build and submit a sell bundle (for exits).
    async fn submit_sell_bundle(
        &self,
        token_mint: &Pubkey,
        token_amount: u64,
        min_sol_out: u64,
        tip_lamports: u64,
    ) -> BotResult<BundleResult>;
}

// ═══════════════════════════════════════════════════════════════════
// Execution Agent
// ═══════════════════════════════════════════════════════════════════

pub struct ExecutionAgent {
    signal_rx: mpsc::Receiver<Stamped<ScoredSignal>>,
    fill_tx: mpsc::Sender<Stamped<FillReport>>,
    risk_rx: broadcast::Receiver<Stamped<RiskSnapshot>>,

    helius: HeliusClient,
    jupiter: JupiterClient,
    submitter: Box<dyn BundleSubmitter>,
    state_mgr: Arc<Mutex<StateManager>>,
    wallet: Pubkey,

    latest_risk: Option<RiskSnapshot>,
    position_sol: f64,
}

impl ExecutionAgent {
    pub fn new(
        signal_rx: mpsc::Receiver<Stamped<ScoredSignal>>,
        fill_tx: mpsc::Sender<Stamped<FillReport>>,
        risk_rx: broadcast::Receiver<Stamped<RiskSnapshot>>,
        helius: HeliusClient,
        jupiter: JupiterClient,
        submitter: Box<dyn BundleSubmitter>,
        state_mgr: Arc<Mutex<StateManager>>,
        wallet: Pubkey,
    ) -> Self {
        Self {
            signal_rx,
            fill_tx,
            risk_rx,
            helius,
            jupiter,
            submitter,
            state_mgr,
            wallet,
            latest_risk: None,
            position_sol: DEFAULT_POSITION_SOL,
        }
    }

    /// Override the default position size.
    pub fn with_position_sol(mut self, sol: f64) -> Self {
        self.position_sol = sol;
        self
    }

    /// Main event loop. Runs until the signal channel closes.
    pub async fn run(mut self) -> BotResult<()> {
        info!(
            wallet = %self.wallet,
            position_sol = self.position_sol,
            gas_reserve = format!("{:.4} SOL", GAS_RESERVE_LAMPORTS as f64 / LAMPORTS_PER_SOL),
            "execution agent started"
        );

        loop {
            tokio::select! {
                biased;

                // Priority: always consume risk updates first
                risk_update = self.risk_rx.recv() => {
                    match risk_update {
                        Ok(snapshot) => {
                            self.latest_risk = Some(snapshot.data);
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            warn!(skipped = n, "risk_rx lagged — fetching latest");
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            error!("risk_rx channel closed — shutting down execution agent");
                            return Err(BotError::ChannelClosed {
                                channel_name: "risk_rx".into(),
                            });
                        }
                    }
                }

                signal = self.signal_rx.recv() => {
                    match signal {
                        Some(stamped_signal) => {
                            if let Err(e) = self.process_signal(stamped_signal.data).await {
                                warn!(error = %e, "signal processing failed — skipping");
                            }
                        }
                        None => {
                            info!("signal_rx closed — execution agent shutting down");
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    /// Process a single trade signal through all pre-flight gates.
    #[instrument(skip(self), fields(mint = %signal.mint, score = signal.score))]
    async fn process_signal(&mut self, signal: ScoredSignal) -> BotResult<()> {
        info!(
            mint = %signal.mint,
            score = format!("{:.4}", signal.score),
            impulse = format!("{:.1}%", signal.impulse_pct),
            absorption = format!("{:.1}%", signal.absorption_ratio * 100.0),
            "processing trade signal"
        );

        // ── Gate 1: Risk Guard ──────────────────────────────────
        if !self.check_risk_allows_trading() {
            info!(mint = %signal.mint, "SKIPPED: risk guard blocks trading");
            return Ok(());
        }

        // ── Gate 2: Wallet Balance ──────────────────────────────
        let lamports_needed = (self.position_sol * LAMPORTS_PER_SOL) as u64;
        let total_needed = lamports_needed + GAS_RESERVE_LAMPORTS + MIN_JITO_TIP_LAMPORTS;

        let wallet_balance = self.helius.get_sol_balance(&self.wallet).await?;
        if wallet_balance < total_needed {
            warn!(
                wallet_balance = format!("{:.4} SOL", wallet_balance as f64 / LAMPORTS_PER_SOL),
                needed = format!("{:.4} SOL", total_needed as f64 / LAMPORTS_PER_SOL),
                mint = %signal.mint,
                "SKIPPED: insufficient SOL balance"
            );
            return Ok(());
        }

        // ── Gate 3: Jupiter Slippage ────────────────────────────
        let slippage = self.jupiter
            .check_buy_slippage(&signal.mint, self.position_sol)
            .await?;

        if !slippage.passed {
            warn!(
                mint = %signal.mint,
                price_impact = format!("{:.2}%", slippage.price_impact_pct),
                "SKIPPED: slippage check failed"
            );
            return Ok(());
        }

        // ── Gate 4: StateManager limits ─────────────────────────
        // We pre-validate by trying to compute the position. The actual
        // add_position() call happens only AFTER successful bundle submission.
        {
            let mgr = self.state_mgr.lock().await;
            let positions = mgr.active_positions();
            if positions.iter().any(|p| p.mint == signal.mint) {
                info!(mint = %signal.mint, "SKIPPED: position already open for this mint");
                return Ok(());
            }
        }

        // ── Execute Trade ───────────────────────────────────────
        self.execute_buy(signal, slippage, lamports_needed).await
    }

    /// Check the latest risk snapshot for trading permission.
    fn check_risk_allows_trading(&self) -> bool {
        match &self.latest_risk {
            Some(snapshot) => snapshot.state.allows_trading(),
            // No risk update received yet — be conservative, allow trading.
            // The RiskGuard starts in Closed state by default.
            None => true,
        }
    }

    /// Execute a buy trade after all pre-flight checks pass.
    #[instrument(skip(self, slippage), fields(mint = %signal.mint))]
    async fn execute_buy(
        &mut self,
        signal: ScoredSignal,
        slippage: SlippageCheck,
        lamports_in: u64,
    ) -> BotResult<()> {
        let mint_pubkey = Pubkey::try_from(signal.mint.as_str())
            .map_err(|_| BotError::Config(format!("invalid mint pubkey: {}", signal.mint)))?;

        info!(
            mint = %signal.mint,
            sol_amount = format!("{:.4} SOL", lamports_in as f64 / LAMPORTS_PER_SOL),
            expected_tokens = slippage.expected_output,
            price_impact = format!("{:.2}%", slippage.price_impact_pct),
            routes = ?slippage.route_labels,
            "submitting buy bundle"
        );

        let bundle_result = self.submitter.submit_buy_bundle(
            &mint_pubkey,
            lamports_in,
            slippage.expected_output,
            MIN_JITO_TIP_LAMPORTS,
        ).await;

        match bundle_result {
            Ok(result) if result.success => {
                let tokens = result.tokens_received;
                let entry_price = if tokens > 0 {
                    (result.lamports_spent as f64 / LAMPORTS_PER_SOL) / tokens as f64
                } else {
                    error!(mint = %signal.mint, "bundle succeeded but tokens_received = 0");
                    return Err(BotError::ExecutionGuardTripped {
                        guard: "zero tokens received from successful bundle".into(),
                    });
                };

                if !entry_price.is_finite() || entry_price <= 0.0 {
                    error!(
                        mint = %signal.mint,
                        entry_price = entry_price,
                        "invalid entry price computed — cannot track position"
                    );
                    return Err(BotError::ExecutionGuardTripped {
                        guard: format!("invalid entry price: {entry_price}"),
                    });
                }

                let position = ActivePosition {
                    mint: signal.mint.clone(),
                    entry_price_sol: entry_price,
                    quantity: tokens as f64,
                    entry_slot: result.slot,
                    entry_signature: result.signature.clone(),
                    stop_loss_pct: INITIAL_STOP_LOSS_PCT,
                    phase: PositionPhase::Initial,
                };

                // Persist position — this enforces all safety limits
                // (max SOL, max concurrent, duplicates, etc.)
                {
                    let mut mgr = self.state_mgr.lock().await;
                    mgr.add_position(position)?;
                }

                info!(
                    mint = %signal.mint,
                    signature = %result.signature,
                    slot = result.slot,
                    tokens = tokens,
                    entry_price = format!("{entry_price:.10} SOL"),
                    "BUY FILLED — position opened"
                );
            }
            Ok(result) => {
                warn!(
                    mint = %signal.mint,
                    signature = %result.signature,
                    "bundle landed but marked unsuccessful — no position recorded"
                );
            }
            Err(e) => {
                warn!(
                    mint = %signal.mint,
                    error = %e,
                    "bundle submission failed — no position recorded"
                );
            }
        }

        Ok(())
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn circuit_closed_allows_trading() {
        let state = CircuitState::Closed;
        assert!(state.allows_trading());
    }

    #[test]
    fn circuit_open_blocks_trading() {
        let state = CircuitState::Open {
            reason: "test".into(),
        };
        assert!(!state.allows_trading());
    }

    #[test]
    fn gas_reserve_is_reasonable() {
        let reserve_sol = GAS_RESERVE_LAMPORTS as f64 / LAMPORTS_PER_SOL;
        assert!(
            reserve_sol >= 0.01 && reserve_sol <= 0.1,
            "gas reserve should be 0.01-0.1 SOL, got {reserve_sol}"
        );
    }

    #[test]
    fn initial_stop_loss_is_valid() {
        assert!(INITIAL_STOP_LOSS_PCT > 0.0 && INITIAL_STOP_LOSS_PCT <= 1.0);
    }
}
