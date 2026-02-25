// ─────────────────────────────────────────────────────────────────
// bot-core/src/monitor/mod.rs
// Monitor Agent: Position lifecycle management and exit enforcement.
//
// Runs a continuous poll loop that checks live prices for every
// active position and enforces the exit strategy:
//
//   Phase 1 — Initial (full position, -12% stop-loss)
//     Entry → watches price. If price drops 12% below entry → SELL ALL.
//     If price rises 19% above entry → sell 50% (House Money), move
//     stop-loss to breakeven.
//
//   Phase 2 — HouseMoney (50% position, breakeven stop)
//     Remaining 50% held. If price drops to entry → SELL ALL remaining.
//     If price continues up → transition to Trailing at current price.
//
//   Phase 3 — Trailing (50% position, 15% ratcheting stop)
//     Stop ratchets UP only — every poll cycle, if current price >
//     previous peak, the stop moves to (peak * 0.85). Stop never
//     moves down. If price drops below trailing stop → SELL ALL.
//
// SAFETY:
//   - Fail closed: if price feed fails → trigger dead man's switch
//     after STALE_PRICE_TIMEOUT (close all positions)
//   - If sell bundle fails → retry with increasing urgency (3 attempts)
//   - If circuit breaker Open → force-liquidate ALL positions
//   - All stop/TP comparisons use <= / >= (no gaps)
//   - NaN/Inf prices are rejected immediately
// ─────────────────────────────────────────────────────────────────

pub mod risk_guard;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;


use solana_sdk::pubkey::Pubkey;
use tokio::sync::{broadcast, mpsc, Mutex};
use tokio::time::Instant;
use tracing::{debug, error, info, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::execution::jupiter::JupiterClient;
use crate::persistence::state::{
    ActivePosition, PositionPhase, StateManager,
};
use crate::price_oracle::SolPriceOracle;
use crate::channels::{
    CircuitState, FillEventKind, FillReport, RiskSnapshot, Stamped,
};

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

/// How often to poll prices for all active positions.
const PRICE_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// If no valid price update arrives within this window, trigger
/// the dead man's switch and close all positions.
const STALE_PRICE_TIMEOUT: Duration = Duration::from_secs(30);

/// Take-profit threshold: sell 50% at +19% gain.
const HOUSE_MONEY_TRIGGER_PCT: f64 = 0.19;

/// Fraction of position to sell at house money trigger.
const HOUSE_MONEY_SELL_FRACTION: f64 = 0.50;

/// Initial stop-loss: -12% below entry.
const INITIAL_STOP_LOSS_PCT: f64 = 0.12;

/// Trailing stop: 15% below the peak.
const TRAILING_STOP_PCT: f64 = 0.15;

/// Lamports per SOL for unit conversion.
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

/// Maximum sell retries before giving up on a single exit attempt.
const MAX_SELL_RETRIES: u32 = 3;

/// Minimum Jito tip for exit transactions.
const EXIT_TIP_LAMPORTS: u64 = 200_000; // 0.0002 SOL

/// Require at least 96% of quoted SOL-out on exits.
const EXIT_MIN_OUT_QUOTE_BPS: u64 = 9600;

/// Safety floor when quote is unavailable: require at least 1% of
/// cost basis to avoid accepting near-zero-value toxic fills.
const EXIT_MIN_OUT_COST_FLOOR_BPS: u64 = 100;

/// Retry-time relaxation for min_out to avoid getting stuck in a fast tape.
/// Attempt 1: 100%, Attempt 2: 85%, Attempt 3: 70% of computed min_out.
const EXIT_MIN_OUT_RETRY_MULTIPLIERS_BPS: [u64; 3] = [10_000, 8_500, 7_000];

// ═══════════════════════════════════════════════════════════════════
// Sell Executor Trait
// ═══════════════════════════════════════════════════════════════════

/// Result of an exit sell attempt.
#[derive(Debug, Clone)]
pub struct SellResult {
    pub success: bool,
    pub signature: String,
    pub slot: u64,
    pub sol_received_lamports: u64,
    pub tokens_sold: u64,
}

/// Abstraction over sell execution (mirrors BundleSubmitter).
#[async_trait::async_trait]
pub trait SellExecutor: Send + Sync {
    async fn sell_tokens(
        &self,
        token_mint: &Pubkey,
        token_amount: u64,
        min_sol_out: u64,
        tip_lamports: u64,
    ) -> BotResult<SellResult>;
}

// ═══════════════════════════════════════════════════════════════════
// Price Provider Trait
// ═══════════════════════════════════════════════════════════════════

/// Live price feed for a specific token.
#[async_trait::async_trait]
pub trait PriceProvider: Send + Sync {
    /// Get the current price of a token in SOL.
    /// Returns None if the token has no liquidity or the feed is stale.
    async fn get_price_sol(&self, mint: &Pubkey) -> BotResult<Option<f64>>;
}

/// Jupiter-based price provider that uses the Quote API to derive
/// a live price from the best swap route.
pub struct JupiterPriceProvider {
    http: reqwest::Client,
}

impl JupiterPriceProvider {
    pub fn new() -> BotResult<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| BotError::Config(format!("price provider http: {e}")))?;
        Ok(Self { http })
    }
}

#[async_trait::async_trait]
impl PriceProvider for JupiterPriceProvider {
    async fn get_price_sol(&self, mint: &Pubkey) -> BotResult<Option<f64>> {
        let url = format!(
            "https://lite-api.jup.ag/price/v3?ids={},So11111111111111111111111111111111111111112",
            mint,
        );

        let resp = self.http.get(&url).send().await.map_err(|e| {
            BotError::RpcRequest(format!("jupiter price: {e}"))
        })?;

        if !resp.status().is_success() {
            return Ok(None);
        }

        let body: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("jupiter price json: {e}"))
        })?;

        let mint_key = mint.to_string();
        let token_usd = body
            .get(&mint_key)
            .and_then(|token| token.get("usdPrice"))
            .and_then(|p| if let Some(s) = p.as_str() { s.parse::<f64>().ok() } else { p.as_f64() });
        let sol_usd = body
            .get("So11111111111111111111111111111111111111112")
            .and_then(|sol| sol.get("usdPrice"))
            .and_then(|p| if let Some(s) = p.as_str() { s.parse::<f64>().ok() } else { p.as_f64() });

        match (token_usd, sol_usd) {
            (Some(token), Some(sol)) if token.is_finite() && token > 0.0 && sol.is_finite() && sol > 0.0 => {
                Ok(Some(token / sol))
            }
            (Some(token), Some(sol)) => {
                warn!(
                    mint = %mint,
                    token_usd = token,
                    sol_usd = sol,
                    "invalid price from Jupiter — treating as unavailable"
                );
                Ok(None)
            }
            _ => Ok(None),
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tracked Position (internal state extending persisted data)
// ═══════════════════════════════════════════════════════════════════

/// Runtime tracking state for an active position.
struct TrackedPosition {
    mint_pubkey: Pubkey,
    peak_price_sol: f64,
    last_price_sol: f64,
    last_price_time: Instant,
}

// ═══════════════════════════════════════════════════════════════════
// Monitor Agent
// ═══════════════════════════════════════════════════════════════════

pub struct MonitorAgent {
    fill_tx: mpsc::Sender<Stamped<FillReport>>,
    risk_rx: broadcast::Receiver<Stamped<RiskSnapshot>>,

    price_provider: Box<dyn PriceProvider>,
    jupiter_slippage: JupiterClient,
    sell_executor: Box<dyn SellExecutor>,
    state_mgr: Arc<Mutex<StateManager>>,
    sol_oracle: SolPriceOracle,

    tracked: HashMap<String, TrackedPosition>,
    latest_risk: Option<RiskSnapshot>,
}

impl MonitorAgent {
    pub fn new(
        fill_tx: mpsc::Sender<Stamped<FillReport>>,
        risk_rx: broadcast::Receiver<Stamped<RiskSnapshot>>,
        price_provider: Box<dyn PriceProvider>,
        jupiter_slippage: JupiterClient,
        sell_executor: Box<dyn SellExecutor>,
        state_mgr: Arc<Mutex<StateManager>>,
        sol_oracle: SolPriceOracle,
    ) -> Self {
        Self {
            fill_tx,
            risk_rx,
            price_provider,
            jupiter_slippage,
            sell_executor,
            state_mgr,
            sol_oracle,
            tracked: HashMap::new(),
            latest_risk: None,
        }
    }

    /// Get the current SOL/USD price from the oracle, falling back
    /// to a conservative estimate if the feed is stale.
    fn sol_price_usd(&self) -> f64 {
        self.sol_oracle.price_usd().unwrap_or_else(|| {
            warn!("SOL price oracle stale — using conservative fallback $100");
            100.0
        })
    }

    /// Main event loop.
    pub async fn run(mut self) -> BotResult<()> {
        info!("monitor agent started — watching active positions");

        let mut poll_interval = tokio::time::interval(PRICE_POLL_INTERVAL);
        poll_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;

                risk_update = self.risk_rx.recv() => {
                    match risk_update {
                        Ok(snapshot) => {
                            let force_close = matches!(
                                snapshot.data.state,
                                CircuitState::Open { .. }
                            );
                            self.latest_risk = Some(snapshot.data);

                            if force_close {
                                error!("CIRCUIT BREAKER OPEN — force-liquidating all positions");
                                self.emergency_liquidate_all().await;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            warn!(skipped = n, "monitor risk_rx lagged");
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            error!("monitor risk_rx closed — emergency liquidation");
                            self.emergency_liquidate_all().await;
                            return Err(BotError::ChannelClosed {
                                channel_name: "monitor_risk_rx".into(),
                            });
                        }
                    }
                }

                _ = poll_interval.tick() => {
                    if let Err(e) = self.poll_positions().await {
                        error!(error = %e, "position poll cycle failed");
                    }
                }
            }
        }
    }

    /// Poll all active positions, check prices, enforce exits.
    async fn poll_positions(&mut self) -> BotResult<()> {
        let positions: Vec<ActivePosition> = {
            let mgr = self.state_mgr.lock().await;
            mgr.active_positions().to_vec()
        };

        if positions.is_empty() {
            return Ok(());
        }

        // Sync tracked state with persisted positions
        self.sync_tracked(&positions);

        for position in &positions {
            if let Err(e) = self.check_position(position).await {
                warn!(
                    mint = %position.mint,
                    error = %e,
                    "failed to check position — will retry next cycle"
                );
            }
        }

        // Dead man's switch: check for stale prices
        self.check_dead_man_switch(&positions).await;

        Ok(())
    }

    /// Ensure tracked state matches persisted positions.
    fn sync_tracked(&mut self, positions: &[ActivePosition]) {
        // Remove tracked entries for positions that no longer exist
        self.tracked.retain(|mint, _| {
            positions.iter().any(|p| &p.mint == mint)
        });

        // Add new entries for untracked positions
        for pos in positions {
            if !self.tracked.contains_key(&pos.mint) {
                if let Ok(pubkey) = Pubkey::try_from(pos.mint.as_str()) {
                    self.tracked.insert(pos.mint.clone(), TrackedPosition {
                        mint_pubkey: pubkey,
                        peak_price_sol: pos.entry_price_sol,
                        last_price_sol: pos.entry_price_sol,
                        last_price_time: Instant::now(),
                    });
                }
            }
        }
    }

    /// Check a single position against its exit rules.
    #[instrument(skip(self), fields(mint = %position.mint, phase = ?position.phase))]
    async fn check_position(&mut self, position: &ActivePosition) -> BotResult<()> {
        let tracked = match self.tracked.get_mut(&position.mint) {
            Some(t) => t,
            None => return Ok(()),
        };

        let mint_pubkey = tracked.mint_pubkey;
        let current_price = match self.price_provider.get_price_sol(&mint_pubkey).await? {
            Some(price) if price.is_finite() && price > 0.0 => {
                tracked.last_price_sol = price;
                tracked.last_price_time = Instant::now();
                if price > tracked.peak_price_sol {
                    tracked.peak_price_sol = price;
                }
                price
            }
            _ => {
                debug!(mint = %position.mint, "no valid price — skipping this cycle");
                return Ok(());
            }
        };

        let entry_price = position.entry_price_sol;
        let gain_pct = (current_price - entry_price) / entry_price;

        match position.phase {
            PositionPhase::Initial => {
                self.check_initial_phase(position, current_price, gain_pct).await?;
            }
            PositionPhase::HouseMoney => {
                self.check_house_money_phase(position, current_price, gain_pct).await?;
            }
            PositionPhase::Trailing { stop_price_sol } => {
                self.check_trailing_phase(position, current_price, stop_price_sol).await?;
            }
        }

        Ok(())
    }

    /// Phase 1: Full position with -12% stop-loss and +19% TP trigger.
    async fn check_initial_phase(
        &mut self,
        position: &ActivePosition,
        current_price: f64,
        gain_pct: f64,
    ) -> BotResult<()> {
        let stop_price = position.entry_price_sol * (1.0 - INITIAL_STOP_LOSS_PCT);

        // STOP-LOSS: price dropped below -12%
        if current_price <= stop_price {
            warn!(
                mint = %position.mint,
                current_price = format!("{current_price:.10}"),
                stop_price = format!("{stop_price:.10}"),
                loss_pct = format!("{:.1}%", gain_pct * 100.0),
                "STOP-LOSS HIT — selling full position"
            );
            self.execute_full_sell(position, "stop_loss_initial").await?;
            return Ok(());
        }

        // TAKE-PROFIT: price rose above +19% — enter House Money
        if gain_pct >= HOUSE_MONEY_TRIGGER_PCT {
            info!(
                mint = %position.mint,
                gain_pct = format!("{:.1}%", gain_pct * 100.0),
                "HOUSE MONEY TRIGGERED — selling 50%, moving SL to breakeven"
            );
            self.execute_house_money_transition(position).await?;
        }

        Ok(())
    }

    /// Phase 2: 50% position with breakeven stop.
    async fn check_house_money_phase(
        &mut self,
        position: &ActivePosition,
        current_price: f64,
        _gain_pct: f64,
    ) -> BotResult<()> {
        let breakeven_price = position.entry_price_sol;

        // STOP-LOSS at breakeven: price dropped to entry
        if current_price <= breakeven_price {
            info!(
                mint = %position.mint,
                current_price = format!("{current_price:.10}"),
                entry_price = format!("{:.10}", breakeven_price),
                "BREAKEVEN STOP HIT — selling remaining position"
            );
            self.execute_full_sell(position, "stop_loss_breakeven").await?;
            return Ok(());
        }

        // Transition to trailing phase once price is sufficiently above entry
        // (use +19% again as the trigger since we already sold 50% at this level)
        let trailing_trigger = breakeven_price * (1.0 + HOUSE_MONEY_TRIGGER_PCT);
        if current_price >= trailing_trigger {
            let stop_price = current_price * (1.0 - TRAILING_STOP_PCT);
            info!(
                mint = %position.mint,
                current_price = format!("{current_price:.10}"),
                trailing_stop = format!("{stop_price:.10}"),
                "transitioning to TRAILING PHASE"
            );
            let mut mgr = self.state_mgr.lock().await;
            mgr.update_position_phase(
                &position.mint,
                PositionPhase::Trailing { stop_price_sol: stop_price },
            )?;
        }

        Ok(())
    }

    /// Phase 3: 50% position with ratcheting trailing stop.
    async fn check_trailing_phase(
        &mut self,
        position: &ActivePosition,
        current_price: f64,
        stop_price_sol: f64,
    ) -> BotResult<()> {
        // TRAILING STOP HIT
        if current_price <= stop_price_sol {
            info!(
                mint = %position.mint,
                current_price = format!("{current_price:.10}"),
                trailing_stop = format!("{stop_price_sol:.10}"),
                "TRAILING STOP HIT — selling remaining position"
            );
            self.execute_full_sell(position, "trailing_stop").await?;
            return Ok(());
        }

        // Ratchet stop UP if price made a new high
        let new_stop = current_price * (1.0 - TRAILING_STOP_PCT);
        if new_stop > stop_price_sol {
            debug!(
                mint = %position.mint,
                old_stop = format!("{stop_price_sol:.10}"),
                new_stop = format!("{new_stop:.10}"),
                current_price = format!("{current_price:.10}"),
                "ratcheting trailing stop UP"
            );
            let mut mgr = self.state_mgr.lock().await;
            mgr.update_position_phase(
                &position.mint,
                PositionPhase::Trailing { stop_price_sol: new_stop },
            )?;
        }

        Ok(())
    }

    // ─────────────────────────────────────────────────────────────
    // Sell Execution
    // ─────────────────────────────────────────────────────────────

    /// Compute guarded minimum SOL out in lamports for a sell order.
    ///
    /// Priority:
    /// 1) 96% of Jupiter quoted output.
    /// 2) 1% of cost basis fallback if quote is unavailable.
    /// 3) Always at least 1 lamport.
    async fn min_sol_out_lamports(
        &self,
        mint_pubkey: &Pubkey,
        token_amount: u64,
        cost_basis_sol: f64,
    ) -> u64 {
        let floor_from_cost = if cost_basis_sol.is_finite() && cost_basis_sol > 0.0 {
            let lamports = (cost_basis_sol * LAMPORTS_PER_SOL).floor();
            if lamports.is_finite() && lamports > 0.0 {
                (lamports as u64)
                    .saturating_mul(EXIT_MIN_OUT_COST_FLOOR_BPS)
                    / 10_000
            } else {
                0
            }
        } else {
            0
        };

        let quote_floor = match self
            .jupiter_slippage
            .check_sell_slippage(&mint_pubkey.to_string(), token_amount)
            .await
        {
            Ok(quote) => quote
                .expected_output
                .saturating_mul(EXIT_MIN_OUT_QUOTE_BPS)
                / 10_000,
            Err(e) => {
                warn!(
                    mint = %mint_pubkey,
                    amount = token_amount,
                    error = %e,
                    "sell quote unavailable — using cost-basis floor for min_sol_out"
                );
                0
            }
        };

        quote_floor.max(floor_from_cost).max(1)
    }

    /// Execute a full position sell (stop-loss or trailing stop exit).
    async fn execute_full_sell(
        &mut self,
        position: &ActivePosition,
        reason: &str,
    ) -> BotResult<()> {
        let mint_pubkey = Pubkey::try_from(position.mint.as_str())
            .map_err(|_| BotError::Config(format!("invalid mint: {}", position.mint)))?;

        let token_amount = position.quantity as u64;
        if token_amount == 0 {
            warn!(mint = %position.mint, "position has zero quantity — removing");
            let mut mgr = self.state_mgr.lock().await;
            mgr.remove_position(&position.mint)?;
            return Ok(());
        }

        let cost_basis_sol = position.entry_price_sol * position.quantity;
        let base_min_sol_out = self
            .min_sol_out_lamports(&mint_pubkey, token_amount, cost_basis_sol)
            .await;
        let hard_floor_sol_out = if cost_basis_sol.is_finite() && cost_basis_sol > 0.0 {
            ((cost_basis_sol * LAMPORTS_PER_SOL).max(0.0) as u64)
                .saturating_mul(EXIT_MIN_OUT_COST_FLOOR_BPS)
                / 10_000
        } else {
            1
        }.max(1);

        let mut last_error = None;
        for attempt in 1..=MAX_SELL_RETRIES {
            let tip = EXIT_TIP_LAMPORTS * attempt as u64;
            let retry_mult = EXIT_MIN_OUT_RETRY_MULTIPLIERS_BPS
                .get((attempt - 1) as usize)
                .copied()
                .unwrap_or(7_000);
            let min_sol_out = base_min_sol_out
                .saturating_mul(retry_mult)
                / 10_000
                .max(hard_floor_sol_out);

            info!(
                mint = %position.mint,
                attempt = attempt,
                tokens = token_amount,
                tip = format!("{:.4} SOL", tip as f64 / LAMPORTS_PER_SOL),
                min_sol_out = min_sol_out,
                reason = reason,
                "submitting sell"
            );

            match self.sell_executor.sell_tokens(
                &mint_pubkey,
                token_amount,
                min_sol_out,
                tip,
            ).await {
                Ok(result) if result.success => {
                    let sol_received = result.sol_received_lamports as f64 / LAMPORTS_PER_SOL;
                    let cost_basis = position.entry_price_sol * position.quantity;
                    let pnl_sol = sol_received - cost_basis;
                    let pnl_usd = pnl_sol * self.sol_price_usd();

                    info!(
                        mint = %position.mint,
                        signature = %result.signature,
                        sol_received = format!("{sol_received:.6} SOL"),
                        pnl_sol = format!("{pnl_sol:.6} SOL"),
                        pnl_usd = format!("${pnl_usd:.4}"),
                        reason = reason,
                        "SELL FILLED"
                    );

                    // Remove position from state
                    {
                        let mut mgr = self.state_mgr.lock().await;
                        mgr.remove_position(&position.mint)?;
                        mgr.record_trade(pnl_usd)?;
                    }

                    // Report fill to RiskGuard
                    let fill = FillReport {
                        event: FillEventKind::PositionClosed,
                        mint: position.mint.clone(),
                        realized_pnl_usd: pnl_usd,
                        slot: result.slot,
                        signature: result.signature,
                    };

                    if self.fill_tx.send(Stamped::now(fill)).await.is_err() {
                        error!("fill_tx closed — cannot report fill to risk guard");
                    }

                    return Ok(());
                }
                Ok(result) => {
                    warn!(
                        mint = %position.mint,
                        attempt = attempt,
                        signature = %result.signature,
                        "sell bundle unsuccessful"
                    );
                    last_error = Some(BotError::ExecutionGuardTripped {
                        guard: format!("sell unsuccessful after attempt {attempt}"),
                    });
                }
                Err(e) => {
                    warn!(
                        mint = %position.mint,
                        attempt = attempt,
                        error = %e,
                        "sell submission failed"
                    );
                    last_error = Some(e);
                }
            }

            if attempt < MAX_SELL_RETRIES {
                tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
            }
        }

        error!(
            mint = %position.mint,
            reason = reason,
            "CRITICAL: all {} sell attempts failed — position remains open",
            MAX_SELL_RETRIES
        );
        Err(last_error.unwrap_or_else(|| BotError::ExecutionGuardTripped {
            guard: "sell retries exhausted".into(),
        }))
    }

    /// Execute the House Money transition: sell 50%, update phase.
    async fn execute_house_money_transition(
        &mut self,
        position: &ActivePosition,
    ) -> BotResult<()> {
        let mint_pubkey = Pubkey::try_from(position.mint.as_str())
            .map_err(|_| BotError::Config(format!("invalid mint: {}", position.mint)))?;

        let sell_amount = (position.quantity * HOUSE_MONEY_SELL_FRACTION) as u64;
        let remaining = position.quantity - sell_amount as f64;

        if sell_amount == 0 {
            warn!(mint = %position.mint, "house money sell amount is 0 — skipping");
            return Ok(());
        }

        let partial_cost_basis_sol = position.entry_price_sol * sell_amount as f64;
        let base_min_sol_out = self
            .min_sol_out_lamports(&mint_pubkey, sell_amount, partial_cost_basis_sol)
            .await;
        let hard_floor_sol_out = if partial_cost_basis_sol.is_finite() && partial_cost_basis_sol > 0.0 {
            ((partial_cost_basis_sol * LAMPORTS_PER_SOL).max(0.0) as u64)
                .saturating_mul(EXIT_MIN_OUT_COST_FLOOR_BPS)
                / 10_000
        } else {
            1
        }.max(1);

        let mut last_error = None;
        for attempt in 1..=MAX_SELL_RETRIES {
            let tip = EXIT_TIP_LAMPORTS * attempt as u64;
            let retry_mult = EXIT_MIN_OUT_RETRY_MULTIPLIERS_BPS
                .get((attempt - 1) as usize)
                .copied()
                .unwrap_or(7_000);
            let min_sol_out = base_min_sol_out
                .saturating_mul(retry_mult)
                / 10_000
                .max(hard_floor_sol_out);

            match self.sell_executor.sell_tokens(
                &mint_pubkey,
                sell_amount,
                min_sol_out,
                tip,
            ).await {
                Ok(result) if result.success => {
                    let sol_received = result.sol_received_lamports as f64 / LAMPORTS_PER_SOL;
                    let partial_cost = position.entry_price_sol * sell_amount as f64;
                    let partial_pnl_sol = sol_received - partial_cost;
                    let partial_pnl_usd = partial_pnl_sol * self.sol_price_usd();

                    info!(
                        mint = %position.mint,
                        sold = sell_amount,
                        remaining = remaining as u64,
                        sol_received = format!("{sol_received:.6} SOL"),
                        pnl_usd = format!("${partial_pnl_usd:.4}"),
                        "HOUSE MONEY: 50% sold"
                    );

                    // Update position: reduce quantity, change phase
                    {
                        let mut mgr = self.state_mgr.lock().await;
                        mgr.update_position_quantity(&position.mint, remaining)?;
                        mgr.update_position_phase(
                            &position.mint,
                            PositionPhase::HouseMoney,
                        )?;
                        mgr.record_trade(partial_pnl_usd)?;
                    }

                    let fill = FillReport {
                        event: FillEventKind::PositionClosed,
                        mint: position.mint.clone(),
                        realized_pnl_usd: partial_pnl_usd,
                        slot: result.slot,
                        signature: result.signature,
                    };

                    if self.fill_tx.send(Stamped::now(fill)).await.is_err() {
                        error!("fill_tx closed — cannot report partial fill");
                    }

                    return Ok(());
                }
                Ok(_result) => {
                    warn!(
                        mint = %position.mint,
                        attempt = attempt,
                        "house money sell unsuccessful"
                    );
                    last_error = Some(BotError::ExecutionGuardTripped {
                        guard: format!("house money sell unsuccessful attempt {attempt}"),
                    });
                }
                Err(e) => {
                    warn!(
                        mint = %position.mint,
                        attempt = attempt,
                        error = %e,
                        "house money sell failed"
                    );
                    last_error = Some(e);
                }
            }

            if attempt < MAX_SELL_RETRIES {
                tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
            }
        }

        error!(
            mint = %position.mint,
            "house money sell failed after {} attempts — keeping full position",
            MAX_SELL_RETRIES
        );
        Err(last_error.unwrap_or_else(|| BotError::ExecutionGuardTripped {
            guard: "house money sell retries exhausted".into(),
        }))
    }

    // ─────────────────────────────────────────────────────────────
    // Dead Man's Switch
    // ─────────────────────────────────────────────────────────────

    /// If any position's price hasn't been updated within
    /// STALE_PRICE_TIMEOUT, force-close all positions.
    async fn check_dead_man_switch(&mut self, positions: &[ActivePosition]) {
        let now = Instant::now();

        for pos in positions {
            if let Some(tracked) = self.tracked.get(&pos.mint) {
                let elapsed = now.duration_since(tracked.last_price_time);
                if elapsed > STALE_PRICE_TIMEOUT {
                    error!(
                        mint = %pos.mint,
                        stale_secs = elapsed.as_secs(),
                        "DEAD MAN'S SWITCH: price feed stale — force-liquidating ALL"
                    );
                    self.emergency_liquidate_all().await;
                    return;
                }
            }
        }
    }

    // ─────────────────────────────────────────────────────────────
    // Emergency Liquidation
    // ─────────────────────────────────────────────────────────────

    /// Force-close every active position. Called when:
    ///   - Circuit breaker trips to Open
    ///   - Risk channel closes
    ///   - Price feed goes stale (dead man's switch)
    async fn emergency_liquidate_all(&mut self) {
        let positions: Vec<ActivePosition> = {
            match self.state_mgr.try_lock() {
                Ok(mgr) => mgr.active_positions().to_vec(),
                Err(_) => {
                    error!("cannot acquire state lock for emergency liquidation");
                    return;
                }
            }
        };

        if positions.is_empty() {
            info!("emergency liquidation: no active positions");
            return;
        }

        error!(
            count = positions.len(),
            "EMERGENCY LIQUIDATION — closing {} positions",
            positions.len()
        );

        for pos in &positions {
            if let Err(e) = self.execute_full_sell(pos, "emergency_liquidation").await {
                error!(
                    mint = %pos.mint,
                    error = %e,
                    "CRITICAL: emergency sell FAILED — position remains open"
                );
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn house_money_trigger_at_19_pct() {
        let entry = 0.001;
        let trigger = entry * (1.0 + HOUSE_MONEY_TRIGGER_PCT);
        let gain = (trigger - entry) / entry;
        assert!((gain - 0.19).abs() < 1e-10);
    }

    #[test]
    fn initial_stop_at_12_pct() {
        let entry = 0.001;
        let stop = entry * (1.0 - INITIAL_STOP_LOSS_PCT);
        let loss = (stop - entry) / entry;
        assert!((loss - (-0.12)).abs() < 1e-10);
    }

    #[test]
    fn trailing_stop_ratchets_correctly() {
        let peak = 0.002;
        let stop = peak * (1.0 - TRAILING_STOP_PCT);
        assert!((stop - 0.0017).abs() < 1e-10);

        // Higher peak → higher stop
        let new_peak = 0.003;
        let new_stop = new_peak * (1.0 - TRAILING_STOP_PCT);
        assert!(new_stop > stop, "trailing stop must ratchet up");
    }

    #[test]
    fn stale_timeout_is_reasonable() {
        assert!(
            STALE_PRICE_TIMEOUT.as_secs() >= 15 && STALE_PRICE_TIMEOUT.as_secs() <= 60,
            "stale timeout should be 15-60s, got {}s",
            STALE_PRICE_TIMEOUT.as_secs()
        );
    }

    #[test]
    fn sell_retries_reasonable() {
        assert!(MAX_SELL_RETRIES >= 2 && MAX_SELL_RETRIES <= 5);
    }

    #[test]
    fn house_money_sells_exactly_half() {
        let quantity = 1_000_000.0;
        let sell = (quantity * HOUSE_MONEY_SELL_FRACTION) as u64;
        assert_eq!(sell, 500_000);
    }

    #[test]
    fn stop_never_ratchets_down() {
        let old_stop = 0.0017;
        let current_price = 0.0015; // price dropped
        let new_stop = current_price * (1.0 - TRAILING_STOP_PCT);
        // new_stop < old_stop, so ratchet should NOT apply
        assert!(new_stop < old_stop, "lower price should produce lower stop");
        // The check `if new_stop > stop_price_sol` prevents this update
    }
}
