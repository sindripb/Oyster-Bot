// ─────────────────────────────────────────────────────────────────
// bot-core/src/pipeline.rs
// Signal Pipeline — connects Helius webhook events through the
// full filter stack to produce ScoredSignals for the Execution Agent.
//
// Data flow:
//   webhook_rx (WebhookMintEvent)
//     → extract mint + pool from token transfers
//     → RegimeFilter::classify (Hot/Cold gate)
//     → StructuralValidator::validate (LP, authorities, top wallet)
//     → TokenValidator::validate (cluster + absorption)
//     → ScoredSignal → signal_tx → Execution Agent
//
// SAFETY:
//   - Every gate is fail-closed: any error → skip, do not trade.
//   - Regime must be Hot before any on-chain queries run (saves RPC).
//   - Circuit breaker state is checked before expensive validation.
// ─────────────────────────────────────────────────────────────────

use std::str::FromStr;

use solana_sdk::pubkey::Pubkey;
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, error, info, warn, instrument};

use crate::channels::{
    RegimeState, RiskSnapshot, ScoredSignal, Stamped,
};
use crate::error::BotResult;
use crate::filter::structural::StructuralValidator;
use crate::filter::token_validator::TokenValidator;
use crate::helius::client::HeliusClient;
use crate::helius::types::WebhookMintEvent;
use crate::price_oracle::SolPriceOracle;
use crate::regime::filter::RegimeFilter;

const RAYDIUM_AMM_V4: &str = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8";

pub struct PipelineAgent {
    webhook_rx: mpsc::Receiver<WebhookMintEvent>,
    signal_tx: mpsc::Sender<Stamped<ScoredSignal>>,
    risk_rx: broadcast::Receiver<Stamped<RiskSnapshot>>,

    regime_filter: RegimeFilter,
    structural_validator: StructuralValidator,
    token_validator: TokenValidator,
    sol_oracle: SolPriceOracle,

    latest_risk: Option<RiskSnapshot>,
    regime_state: RegimeState,
}

impl PipelineAgent {
    pub fn new(
        webhook_rx: mpsc::Receiver<WebhookMintEvent>,
        signal_tx: mpsc::Sender<Stamped<ScoredSignal>>,
        risk_rx: broadcast::Receiver<Stamped<RiskSnapshot>>,
        helius: HeliusClient,
        sol_oracle: SolPriceOracle,
    ) -> Self {
        Self {
            webhook_rx,
            signal_tx,
            risk_rx,
            regime_filter: RegimeFilter::new(helius.clone()),
            structural_validator: StructuralValidator::new(helius.clone()),
            token_validator: TokenValidator::new(helius),
            sol_oracle,
            latest_risk: None,
            regime_state: RegimeState::Cold,
        }
    }

    pub async fn run(mut self) -> BotResult<()> {
        info!("pipeline agent started — waiting for webhook events");

        loop {
            tokio::select! {
                biased;

                risk_update = self.risk_rx.recv() => {
                    match risk_update {
                        Ok(snapshot) => {
                            self.latest_risk = Some(snapshot.data);
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            warn!(skipped = n, "pipeline lagged on risk broadcast");
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            error!("risk channel closed — pipeline shutting down");
                            return Ok(());
                        }
                    }
                }

                event = self.webhook_rx.recv() => {
                    match event {
                        Some(evt) => {
                            if let Err(e) = self.process_event(evt).await {
                                error!(error = %e, "pipeline event processing error");
                            }
                        }
                        None => {
                            info!("webhook channel closed — pipeline shutting down");
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    #[instrument(skip(self, event), fields(sig = %event.signature, slot = event.slot))]
    async fn process_event(&mut self, event: WebhookMintEvent) -> BotResult<()> {
        // ── Gate 0: Circuit breaker ──────────────────────────────
        if let Some(ref risk) = self.latest_risk {
            if !risk.allows_trading() {
                debug!("pipeline: circuit breaker active — skipping event");
                return Ok(());
            }
        }

        // ── Extract mint and pool from the event ─────────────────
        let (mint_str, pool_str) = match self.extract_mint_and_pool(&event) {
            Some(pair) => pair,
            None => {
                debug!("no actionable mint/pool found in event");
                return Ok(());
            }
        };

        let mint = match Pubkey::from_str(&mint_str) {
            Ok(pk) => pk,
            Err(_) => {
                warn!(mint = %mint_str, "invalid mint pubkey — skipping");
                return Ok(());
            }
        };

        let pool = match Pubkey::from_str(&pool_str) {
            Ok(pk) => pk,
            Err(_) => {
                warn!(pool = %pool_str, "invalid pool pubkey — skipping");
                return Ok(());
            }
        };

        info!(mint = %mint_str, pool = %pool_str, "processing new token event");

        // ── Gate 1: Regime Filter (Hot/Cold) ─────────────────────
        let regime_report = self.regime_filter.classify(&mint).await;
        if !regime_report.status.is_tradeable() {
            info!(
                mint = %mint_str,
                qualifying_pct = format!("{:.1}%", regime_report.qualifying_pct * 100.0),
                "REJECTED: market regime is Cold"
            );
            self.regime_state = RegimeState::Cold;
            return Ok(());
        }
        self.regime_state = RegimeState::Hot;

        let best_detail = regime_report
            .details
            .iter()
            .filter(|d| d.qualifies)
            .max_by(|a, b| a.impulse_pct.total_cmp(&b.impulse_pct));

        let (impulse_pct, reclaim_pct) = match best_detail {
            Some(d) => (d.impulse_pct, d.reclaim_pct),
            None => {
                warn!("regime Hot but no qualifying details found — skipping");
                return Ok(());
            }
        };

        // ── Gate 2: Structural Validator ─────────────────────────
        let sol_price = match self.sol_oracle.price_usd() {
            Some(p) => p,
            None => {
                warn!(mint = %mint_str, "SOL price unavailable — skipping structural check");
                return Ok(());
            }
        };

        let structural_ok = self
            .structural_validator
            .validate(&mint, &pool, sol_price)
            .await?;

        if !structural_ok {
            info!(mint = %mint_str, "REJECTED: failed structural validation");
            return Ok(());
        }

        // ── Gate 3: Token Validator (clusters + absorption) ──────
        let token_result = self
            .token_validator
            .validate(
                &mint,
                event.slot.saturating_sub(20),
                event.slot.saturating_sub(5),
                event.slot.saturating_sub(5),
                event.slot,
            )
            .await;

        if !token_result.tradeable {
            info!(
                mint = %mint_str,
                cluster = ?token_result.cluster_risk,
                absorption = format!("{:.1}%", token_result.reclaim_valid.absorption_ratio * 100.0),
                "REJECTED: failed token validation"
            );
            return Ok(());
        }

        // ── All gates passed — emit ScoredSignal ─────────────────
        let score = self.compute_score(
            impulse_pct,
            reclaim_pct,
            token_result.reclaim_valid.absorption_ratio,
        );

        let signal = ScoredSignal {
            mint: mint_str.clone(),
            pool_address: pool_str,
            score,
            impulse_pct,
            reclaim_pct,
            absorption_ratio: token_result.reclaim_valid.absorption_ratio,
            slot: event.slot,
        };

        info!(
            mint = %mint_str,
            score = format!("{score:.3}"),
            impulse = format!("{:.1}%", impulse_pct * 100.0),
            reclaim = format!("{:.1}%", reclaim_pct * 100.0),
            absorption = format!("{:.1}%", signal.absorption_ratio * 100.0),
            "SIGNAL PASSED all gates"
        );

        if let Err(e) = self.signal_tx.send(Stamped::now(signal)).await {
            error!(error = %e, "failed to send signal to execution — channel full or closed");
        }

        Ok(())
    }

    /// Extract the most relevant non-WSOL mint and a potential Raydium pool
    /// address from the webhook event. Returns `None` if no actionable
    /// token is found.
    fn extract_mint_and_pool(&self, event: &WebhookMintEvent) -> Option<(String, String)> {
        const WSOL: &str = "So11111111111111111111111111111111111111112";

        let mut token_mint: Option<String> = None;

        for transfer in &event.token_transfers {
            if transfer.mint != WSOL {
                token_mint = Some(transfer.mint.clone());
                break;
            }
        }

        let mint = token_mint?;

        // Require a candidate account to touch BOTH the target mint and WSOL
        // within token balance changes. This is stricter than the previous
        // fallback and avoids selecting unrelated accounts as pools.
        let pool = event.account_data.iter()
            .find(|entry| {
                if entry.account == mint || entry.account == WSOL || entry.account == RAYDIUM_AMM_V4 {
                    return false;
                }
                let has_mint = entry.token_balance_changes.iter().any(|c| c.mint == mint);
                let has_wsol = entry.token_balance_changes.iter().any(|c| c.mint == WSOL);
                has_mint && has_wsol && entry.native_balance_change != 0
            })
            .or_else(|| {
                event.account_data.iter().find(|entry| {
                    if entry.account == mint || entry.account == WSOL || entry.account == RAYDIUM_AMM_V4 {
                        return false;
                    }
                    let has_mint = entry.token_balance_changes.iter().any(|c| c.mint == mint);
                    let has_wsol = entry.token_balance_changes.iter().any(|c| c.mint == WSOL);
                    has_mint && has_wsol
                })
            })
            .map(|entry| entry.account.clone())?;

        Some((mint, pool))
    }

    /// Composite score: weighted combination of impulse strength,
    /// reclaim strength, and absorption ratio. Higher is better.
    fn compute_score(
        &self,
        impulse_pct: f64,
        reclaim_pct: f64,
        absorption_ratio: f64,
    ) -> f64 {
        let impulse_score = (impulse_pct / 0.50).min(1.0);
        let reclaim_score = (reclaim_pct / 0.30).min(1.0);
        let absorption_score = (absorption_ratio / 1.0).min(1.0);

        let raw = impulse_score * 0.35 + reclaim_score * 0.30 + absorption_score * 0.35;

        if raw.is_finite() { raw } else { 0.0 }
    }
}
