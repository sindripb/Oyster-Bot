// ─────────────────────────────────────────────────────────────────
// bot-core/src/regime/filter.rs
// RegimeFilter: Impulse / Reclaim pattern recognition.
//
// CORE LOGIC:
//   1. Fetch the last 10 transactions from the Helius Mint webhook.
//   2. Extract price trajectory per transaction.
//   3. For each tx, determine if a +30% impulse occurred followed
//      by a successful +10% reclaim above a reference level.
//   4. If < 30% of transactions show this pattern → MarketStatus::Cold.
//
// SAFETY INVARIANT:
//   On ANY Helius error, the default state is Cold (do not trade).
//   We never, ever default to "hot" when data is missing.
// ─────────────────────────────────────────────────────────────────

use std::collections::HashMap;
use solana_sdk::pubkey::Pubkey;
use tracing::{debug, error, info, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::helius::client::HeliusClient;
use crate::helius::types::{EnhancedTransaction, TxPricePoint};

// ── Configuration Constants ─────────────────────────────────────

/// Number of recent mint transactions to evaluate.
const REGIME_SAMPLE_SIZE: usize = 10;

/// Minimum impulse magnitude (30% above entry) for a tx to qualify.
const IMPULSE_THRESHOLD_PCT: f64 = 0.30;

/// Minimum reclaim above the pre-impulse level (10%).
const RECLAIM_THRESHOLD_PCT: f64 = 0.10;

/// Shakeout: minimum pullback from peak (15%).
const SHAKEOUT_MIN_PCT: f64 = 0.15;

/// Shakeout: maximum pullback from peak (25%).
/// Beyond this is capitulation, not a healthy shakeout.
const SHAKEOUT_MAX_PCT: f64 = 0.25;

/// Minimum data points between peak and trough to rule out a
/// single waterfall dump candle.
const MIN_PULLBACK_POINTS: usize = 2;

/// Sliding window size for second-leg pattern detection.
/// Needs room for: base → peak → pullback interior → trough → reclaim.
const SECOND_LEG_WINDOW: usize = 5;

/// If fewer than this % of sampled windows show the full pattern,
/// market is classified Cold.
const WARM_MARKET_THRESHOLD_PCT: f64 = 0.30;

/// Minimum number of transactions needed to make a classification.
/// Below this, we default to Cold.
const MIN_TRANSACTIONS_FOR_REGIME: usize = 5;

// ── Market Status ───────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketStatus {
    /// Impulse+reclaim pattern present → market is actively traded.
    Hot,
    /// Pattern absent or data insufficient → DO NOT TRADE.
    Cold,
}

impl MarketStatus {
    /// Safety: the default is always Cold.
    pub fn is_tradeable(self) -> bool {
        matches!(self, MarketStatus::Hot)
    }
}

impl Default for MarketStatus {
    fn default() -> Self {
        MarketStatus::Cold
    }
}

// ── Regime Filter ───────────────────────────────────────────────

/// Result of a full second-leg pattern analysis on a price window.
#[derive(Debug, Clone)]
struct ImpulseReclaimResult {
    impulse_detected: bool,
    /// Shakeout: pullback is 15–25% from peak with no waterfall.
    shakeout_valid: bool,
    reclaim_confirmed: bool,
    peak_impulse_pct: f64,
    /// Pullback magnitude as a fraction of peak price.
    pullback_from_peak_pct: f64,
    reclaim_pct: f64,
    /// True if the entire pullback occurred in a single candle.
    waterfall_detected: bool,
}

/// Classification report returned to the caller.
#[derive(Debug, Clone)]
pub struct RegimeReport {
    pub status: MarketStatus,
    /// How many of the sampled txs showed the full pattern.
    pub qualifying_count: usize,
    /// Total txs evaluated.
    pub total_evaluated: usize,
    /// Qualifying percentage [0.0, 1.0].
    pub qualifying_pct: f64,
    /// Per-transaction breakdown (for logging/debugging).
    pub details: Vec<TxRegimeDetail>,
}

#[derive(Debug, Clone)]
pub struct TxRegimeDetail {
    pub signature: String,
    pub slot: u64,
    pub impulse_pct: f64,
    pub pullback_pct: f64,
    pub reclaim_pct: f64,
    pub waterfall: bool,
    pub qualifies: bool,
}

/// The RegimeFilter fetches recent mint activity and classifies
/// the market as Hot or Cold based on impulse/reclaim patterns.
#[derive(Clone, Debug)]
pub struct RegimeFilter {
    client: HeliusClient,
}

impl RegimeFilter {
    pub fn new(client: HeliusClient) -> Self {
        Self { client }
    }

    /// Classify the current market status for a given mint.
    ///
    /// SAFETY: Returns `MarketStatus::Cold` on ANY error. The caller
    /// does not need to handle errors for safety — Cold is always safe.
    /// Errors are still returned via `BotResult` so the caller can log
    /// and track failure rates.
    #[instrument(skip(self), fields(mint = %mint))]
    pub async fn classify(&self, mint: &Pubkey) -> RegimeReport {
        match self.classify_inner(mint).await {
            Ok(report) => report,
            Err(e) => {
                error!(
                    error = %e,
                    mint = %mint,
                    "regime filter: classification failed, defaulting to Cold"
                );
                RegimeReport {
                    status: MarketStatus::Cold,
                    qualifying_count: 0,
                    total_evaluated: 0,
                    qualifying_pct: 0.0,
                    details: Vec::new(),
                }
            }
        }
    }

    /// Inner implementation that can return errors.
    async fn classify_inner(&self, mint: &Pubkey) -> BotResult<RegimeReport> {
        // ── Step 1: Fetch last N transactions for this mint ─────
        let txs = self
            .client
            .get_parsed_transactions(mint, REGIME_SAMPLE_SIZE)
            .await?;

        if txs.len() < MIN_TRANSACTIONS_FOR_REGIME {
            warn!(
                have = txs.len(),
                need = MIN_TRANSACTIONS_FOR_REGIME,
                "regime filter: insufficient transactions, defaulting Cold"
            );
            return Ok(RegimeReport {
                status: MarketStatus::Cold,
                qualifying_count: 0,
                total_evaluated: txs.len(),
                qualifying_pct: 0.0,
                details: Vec::new(),
            });
        }

        // ── Step 2: Extract price points from swap events ───────
        let price_series = self.extract_price_series(&txs)?;

        if price_series.len() < MIN_TRANSACTIONS_FOR_REGIME {
            warn!(
                price_points = price_series.len(),
                "regime filter: not enough price data from swap events"
            );
            return Ok(RegimeReport {
                status: MarketStatus::Cold,
                qualifying_count: 0,
                total_evaluated: price_series.len(),
                qualifying_pct: 0.0,
                details: Vec::new(),
            });
        }

        // ── Step 3: Evaluate full second-leg pattern per window ─
        let mut details = Vec::with_capacity(price_series.len());
        let mut qualifying = 0usize;

        for window in price_series.windows(SECOND_LEG_WINDOW) {
            let result = self.evaluate_impulse_reclaim(window);
            let qualifies = result.impulse_detected
                && result.shakeout_valid
                && result.reclaim_confirmed;

            if qualifies {
                qualifying += 1;
            }

            details.push(TxRegimeDetail {
                signature: format!("slot_{}", window[0].slot),
                slot: window[0].slot,
                impulse_pct: result.peak_impulse_pct,
                pullback_pct: result.pullback_from_peak_pct,
                reclaim_pct: result.reclaim_pct,
                waterfall: result.waterfall_detected,
                qualifies,
            });
        }

        // ── Step 4: Classify ────────────────────────────────────
        let total = details.len();
        let pct = if total > 0 {
            qualifying as f64 / total as f64
        } else {
            0.0
        };

        let status = if pct >= WARM_MARKET_THRESHOLD_PCT {
            MarketStatus::Hot
        } else {
            MarketStatus::Cold
        };

        info!(
            mint = %mint,
            status = ?status,
            qualifying = qualifying,
            total = total,
            pct = format!("{:.1}%", pct * 100.0),
            "regime filter: classification complete"
        );

        Ok(RegimeReport {
            status,
            qualifying_count: qualifying,
            total_evaluated: total,
            qualifying_pct: pct,
            details,
        })
    }

    // ─────────────────────────────────────────────────────────────
    // Price extraction from Helius Enhanced Transactions
    // ─────────────────────────────────────────────────────────────

    /// Extract a time-ordered series of price points from swap events.
    fn extract_price_series(
        &self,
        txs: &[EnhancedTransaction],
    ) -> BotResult<Vec<TxPricePoint>> {
        let mut points = Vec::with_capacity(txs.len());

        for tx in txs {
            // Only process transactions that contain swap events.
            let swap = match &tx.events.swap {
                Some(s) => s,
                None => continue,
            };

            // Calculate effective price from swap legs.
            // Price = output_amount / input_amount (in base/quote terms).
            let input_value = swap
                .token_inputs
                .iter()
                .map(|leg| leg.amount)
                .sum::<f64>()
                + swap
                    .native_input
                    .as_ref()
                    .map(|ni| ni.amount)
                    .unwrap_or(0.0);

            let output_value = swap
                .token_outputs
                .iter()
                .map(|leg| leg.amount)
                .sum::<f64>()
                + swap
                    .native_output
                    .as_ref()
                    .map(|no| no.amount)
                    .unwrap_or(0.0);

            if input_value <= 0.0 || output_value <= 0.0 {
                continue;
            }

            // Determine direction: if native_input exists, this is a buy
            // (SOL → Token). Otherwise it's a sell (Token → SOL).
            let is_buy = swap.native_input.is_some();
            let price = if is_buy {
                input_value / output_value // SOL per token
            } else {
                output_value / input_value // SOL per token
            };

            // Use a simple hash of the signature for dedup.
            let sig_hash = hash_signature(&tx.signature);

            points.push(TxPricePoint {
                slot: tx.slot,
                timestamp: tx.timestamp,
                signature_hash: sig_hash,
                price,
                volume_base: if is_buy { output_value } else { input_value },
                is_buy,
            });
        }

        // Sort by slot ascending (oldest first).
        points.sort_by_key(|p| p.slot);

        Ok(points)
    }

    // ─────────────────────────────────────────────────────────────
    // Impulse + Reclaim evaluation
    // ─────────────────────────────────────────────────────────────

    /// Evaluate a sliding window for the full second-leg pattern:
    ///
    ///   [0]       = pre-impulse base price
    ///   [1..n-1]  = interior: search for peak and pullback trough
    ///   [n-1]     = reclaim candle (must close above local structure)
    ///
    /// Four phases checked:
    ///   1. Impulse:   peak >= +30% above base
    ///   2. Shakeout:  trough is 15–25% below peak (healthy pullback)
    ///   3. No waterfall: pullback spans >= 2 data points
    ///   4. Reclaim:   final price >= +10% above base
    fn evaluate_impulse_reclaim(&self, window: &[TxPricePoint]) -> ImpulseReclaimResult {
        let reject = || ImpulseReclaimResult {
            impulse_detected: false,
            shakeout_valid: false,
            reclaim_confirmed: false,
            peak_impulse_pct: 0.0,
            pullback_from_peak_pct: 0.0,
            reclaim_pct: 0.0,
            waterfall_detected: false,
        };

        let n = window.len();
        if n < 3 {
            return reject();
        }

        let base_price = window[0].price;
        if base_price <= 0.0 || !base_price.is_finite() {
            return reject();
        }

        if window.iter().any(|p| !p.price.is_finite()) {
            return reject();
        }

        // ── Phase 1: Impulse ────────────────────────────────────
        // Search the interior for the peak (reserve last point for reclaim).
        let search_end = if n > 3 { n - 1 } else { n };
        let (peak_idx, peak_price) = window[1..search_end]
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.price.total_cmp(&b.price))
            .map(|(i, p)| (i + 1, p.price))
            .unwrap_or((1, window[1].price));

        let impulse_pct = (peak_price - base_price) / base_price;
        let impulse_detected = impulse_pct >= IMPULSE_THRESHOLD_PCT;

        if !impulse_detected {
            return ImpulseReclaimResult {
                impulse_detected: false,
                shakeout_valid: false,
                reclaim_confirmed: false,
                peak_impulse_pct: impulse_pct,
                pullback_from_peak_pct: 0.0,
                reclaim_pct: 0.0,
                waterfall_detected: false,
            };
        }

        // ── Phase 2: Shakeout ───────────────────────────────────
        // Find the trough between peak and reclaim.
        let trough_start = peak_idx + 1;
        let trough_end = n - 1;

        let (trough_idx, trough_price) = if trough_start < trough_end {
            window[trough_start..trough_end]
                .iter()
                .enumerate()
                .min_by(|(_, a), (_, b)| a.price.total_cmp(&b.price))
                .map(|(i, p)| (i + trough_start, p.price))
                .unwrap_or((trough_start, peak_price))
        } else {
            (peak_idx, peak_price)
        };

        let pullback_from_peak_pct = if peak_price > 0.0 {
            (peak_price - trough_price) / peak_price
        } else {
            0.0
        };

        let shakeout_in_range = pullback_from_peak_pct >= SHAKEOUT_MIN_PCT
            && pullback_from_peak_pct <= SHAKEOUT_MAX_PCT;

        // ── Phase 3: Waterfall detection ────────────────────────
        // A healthy shakeout spans multiple candles. If the entire
        // pullback happened in a single step (peak → trough with no
        // intermediate data points), it's a waterfall dump.
        let pullback_span = trough_idx.saturating_sub(peak_idx);
        let waterfall_detected = pullback_span < MIN_PULLBACK_POINTS
            && pullback_from_peak_pct >= SHAKEOUT_MIN_PCT;

        let shakeout_valid = shakeout_in_range && !waterfall_detected;

        // ── Phase 4: Reclaim ────────────────────────────────────
        let reclaim_price = window[n - 1].price;
        let reclaim_pct = (reclaim_price - base_price) / base_price;
        let reclaim_confirmed = reclaim_pct >= RECLAIM_THRESHOLD_PCT;

        ImpulseReclaimResult {
            impulse_detected,
            shakeout_valid,
            reclaim_confirmed,
            peak_impulse_pct: impulse_pct,
            pullback_from_peak_pct,
            reclaim_pct,
            waterfall_detected,
        }
    }
}

// ── Utilities ───────────────────────────────────────────────────

/// Simple FNV-1a-style hash for deduplicating signatures without
/// pulling in a full hash crate.
fn hash_signature(sig: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in sig.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

// ── Tests ───────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_point(slot: u64, price: f64) -> TxPricePoint {
        TxPricePoint {
            slot,
            timestamp: slot as i64 * 400,
            signature_hash: slot,
            price,
            volume_base: 1000.0,
            is_buy: true,
        }
    }

    fn make_filter() -> RegimeFilter {
        let limiter = crate::rate_limit::RateLimiter::new(
            crate::rate_limit::RateLimitConfig::conservative(),
        );
        let client = crate::helius::client::HeliusClient::new(
            "test-key-not-used".into(),
            limiter,
        )
        .unwrap();
        RegimeFilter { client }
    }

    // ── Full second-leg pattern ─────────────────────────────

    #[test]
    fn full_second_leg_detected() {
        let f = make_filter();
        // Base 1.0 → Peak 1.40 (+40%) → gradual pullback → Trough 1.19
        // (15% from peak) → Reclaim 1.15 (+15% above base)
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.30),
            make_point(4, 1.19),
            make_point(5, 1.15),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(r.impulse_detected);
        assert!(r.shakeout_valid);
        assert!(r.reclaim_confirmed);
        assert!(!r.waterfall_detected);
    }

    // ── Impulse gate ────────────────────────────────────────

    #[test]
    fn no_impulse_rejects() {
        let f = make_filter();
        // +20% peak < 30% threshold
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.20),
            make_point(3, 1.15),
            make_point(4, 1.10),
            make_point(5, 1.12),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(!r.impulse_detected);
        assert!(!r.shakeout_valid);
    }

    // ── Shakeout band ───────────────────────────────────────

    #[test]
    fn shallow_pullback_rejects() {
        let f = make_filter();
        // Peak 1.40 → Trough 1.35 → (1.40-1.35)/1.40 = 3.6% < 15%
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.38),
            make_point(4, 1.35),
            make_point(5, 1.15),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(r.impulse_detected);
        assert!(!r.shakeout_valid, "3.6% pullback too shallow for 15% min");
    }

    #[test]
    fn deep_pullback_rejects() {
        let f = make_filter();
        // Peak 1.40 → Trough 1.00 → (1.40-1.00)/1.40 = 28.6% > 25%
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.20),
            make_point(4, 1.00),
            make_point(5, 1.12),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(r.impulse_detected);
        assert!(!r.shakeout_valid, "28.6% pullback exceeds 25% max");
    }

    #[test]
    fn pullback_at_lower_boundary() {
        let f = make_filter();
        // Exactly 15% pullback: (1.40 - 1.19) / 1.40 = 0.15
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.30),
            make_point(4, 1.19),
            make_point(5, 1.15),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(r.shakeout_valid, "exactly 15% pullback should pass");
    }

    #[test]
    fn pullback_at_upper_boundary() {
        let f = make_filter();
        // Exactly 25% pullback: (1.40 - 1.05) / 1.40 = 0.25
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.20),
            make_point(4, 1.05),
            make_point(5, 1.15),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(r.shakeout_valid, "exactly 25% pullback should pass");
    }

    // ── Waterfall detection ─────────────────────────────────

    #[test]
    fn waterfall_dump_rejects() {
        let f = make_filter();
        // Peak at [1], immediate dump to trough at [2] — single candle
        // (1.40 - 1.12) / 1.40 = 20% in-range but span = 1 < 2
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.12),
            make_point(4, 1.13),
            make_point(5, 1.15),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(r.impulse_detected);
        assert!(r.waterfall_detected);
        assert!(!r.shakeout_valid, "single-candle waterfall must reject");
    }

    #[test]
    fn gradual_pullback_passes_waterfall_check() {
        let f = make_filter();
        // Peak at [1], two-step decline to trough at [3] — span = 2
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.30),
            make_point(4, 1.19),
            make_point(5, 1.15),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(!r.waterfall_detected);
        assert!(r.shakeout_valid);
    }

    // ── Reclaim gate ────────────────────────────────────────

    #[test]
    fn weak_reclaim_rejects() {
        let f = make_filter();
        // Good impulse + shakeout, but reclaim only +5% < 10%
        let window = vec![
            make_point(1, 1.00),
            make_point(2, 1.40),
            make_point(3, 1.25),
            make_point(4, 1.19),
            make_point(5, 1.05),
        ];
        let r = f.evaluate_impulse_reclaim(&window);
        assert!(r.impulse_detected);
        assert!(r.shakeout_valid);
        assert!(!r.reclaim_confirmed, "+5% reclaim below 10% threshold");
    }

    // ── Market status thresholds ────────────────────────────

    #[test]
    fn market_status_default_is_cold() {
        assert_eq!(MarketStatus::default(), MarketStatus::Cold);
        assert!(!MarketStatus::Cold.is_tradeable());
    }

    #[test]
    fn below_threshold_is_cold() {
        let pct = 2.0 / 10.0;
        let status = if pct >= WARM_MARKET_THRESHOLD_PCT {
            MarketStatus::Hot
        } else {
            MarketStatus::Cold
        };
        assert_eq!(status, MarketStatus::Cold);
    }

    #[test]
    fn above_threshold_is_hot() {
        let pct = 4.0 / 10.0;
        let status = if pct >= WARM_MARKET_THRESHOLD_PCT {
            MarketStatus::Hot
        } else {
            MarketStatus::Cold
        };
        assert_eq!(status, MarketStatus::Hot);
    }
}
