// ─────────────────────────────────────────────────────────────────
// bot-core/src/price_oracle.rs
// SOL/USD price oracle — polls Jupiter Price API v2 for the
// current spot price of SOL denominated in USDC.
//
// Runs as a background task that updates an AtomicF64 every
// POLL_INTERVAL. All consumers read the price lock-free via
// `oracle.price_usd()`.
//
// Staleness safety:
//   - If the price feed fails for > STALE_TIMEOUT, `price_usd()`
//     returns `None` instead of a cached stale value.
//   - Consumers must handle `None` by failing closed (no trading).
//
// SAFETY:
//   - Never returns NaN/Inf — invalid prices are rejected at parse
//   - Never returns prices outside SANITY_MIN..SANITY_MAX
//   - Purely read-only — never submits transactions
// ─────────────────────────────────────────────────────────────────

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::Client;
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::error::{BotError, BotResult};

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

const JUPITER_PRICE_URL: &str = "https://api.jup.ag/price/v2";
const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

const POLL_INTERVAL: Duration = Duration::from_secs(10);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// If the price hasn't been updated in this window, consider it stale.
const STALE_TIMEOUT: Duration = Duration::from_secs(60);

/// Reject prices outside this range as clearly erroneous.
const SANITY_MIN_USD: f64 = 1.0;    // SOL below $1 = something's wrong
const SANITY_MAX_USD: f64 = 10_000.0; // SOL above $10k = something's wrong

// ═══════════════════════════════════════════════════════════════════
// Shared Price State (lock-free)
// ═══════════════════════════════════════════════════════════════════

/// Shared price state readable by any agent without locking.
///
/// Clone-cheap: inner state is `Arc`.
#[derive(Clone)]
pub struct SolPriceOracle {
    /// Price stored as u64 bits (f64 transmuted). 0 = uninitialized.
    price_bits: Arc<AtomicU64>,
    /// Timestamp of last successful update (epoch millis).
    last_update_ms: Arc<AtomicU64>,
}

impl SolPriceOracle {
    pub fn new() -> Self {
        Self {
            price_bits: Arc::new(AtomicU64::new(0)),
            last_update_ms: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Get the current SOL/USD price, or `None` if stale or uninitialized.
    pub fn price_usd(&self) -> Option<f64> {
        let bits = self.price_bits.load(Ordering::Relaxed);
        if bits == 0 {
            return None;
        }

        let price = f64::from_bits(bits);
        if !price.is_finite() || price <= 0.0 {
            return None;
        }

        // Check staleness
        let last_ms = self.last_update_ms.load(Ordering::Relaxed);
        let now_ms = chrono::Utc::now().timestamp_millis() as u64;
        let age_ms = now_ms.saturating_sub(last_ms);

        if age_ms > STALE_TIMEOUT.as_millis() as u64 {
            warn!(
                age_secs = age_ms / 1000,
                "SOL price is stale — returning None"
            );
            return None;
        }

        Some(price)
    }

    /// Get the price or a fallback of 0.0 (for logging only — never trade with 0).
    pub fn price_usd_or_zero(&self) -> f64 {
        self.price_usd().unwrap_or(0.0)
    }

    fn set_price(&self, price: f64) {
        self.price_bits.store(price.to_bits(), Ordering::Relaxed);
        let now_ms = chrono::Utc::now().timestamp_millis() as u64;
        self.last_update_ms.store(now_ms, Ordering::Relaxed);
    }
}

impl std::fmt::Debug for SolPriceOracle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let price = self.price_usd();
        f.debug_struct("SolPriceOracle")
            .field("price_usd", &price)
            .finish()
    }
}

// ═══════════════════════════════════════════════════════════════════
// Background Poller
// ═══════════════════════════════════════════════════════════════════

/// Background task that polls Jupiter for SOL/USD price.
///
/// Start via `tokio::spawn(run_price_oracle(oracle))`.
/// Runs indefinitely; returns only on unrecoverable error.
pub async fn run_price_oracle(oracle: SolPriceOracle) -> BotResult<()> {
    let http = Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()
        .map_err(|e| BotError::Config(format!("price oracle http: {e}")))?;

    info!("SOL/USD price oracle started — polling every {}s", POLL_INTERVAL.as_secs());

    let mut consecutive_failures = 0u32;
    let mut interval = tokio::time::interval(POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        match fetch_sol_price(&http).await {
            Ok(price) => {
                if consecutive_failures > 0 {
                    info!(
                        price = format!("${price:.2}"),
                        recovered_after = consecutive_failures,
                        "price oracle recovered"
                    );
                }
                consecutive_failures = 0;
                oracle.set_price(price);

                debug!(
                    price = format!("${price:.2}"),
                    "SOL/USD price updated"
                );
            }
            Err(e) => {
                consecutive_failures += 1;
                if consecutive_failures <= 3 {
                    warn!(
                        error = %e,
                        consecutive_failures = consecutive_failures,
                        "price oracle fetch failed"
                    );
                } else {
                    error!(
                        error = %e,
                        consecutive_failures = consecutive_failures,
                        "price oracle repeatedly failing — cached price may go stale"
                    );
                }
            }
        }
    }
}

/// Fetch the current SOL/USD price from Jupiter Price API v2.
async fn fetch_sol_price(http: &Client) -> BotResult<f64> {
    let url = format!(
        "{}?ids={}&vsToken={}",
        JUPITER_PRICE_URL, SOL_MINT, USDC_MINT
    );

    let resp = http
        .get(&url)
        .send()
        .await
        .map_err(|e| BotError::RpcRequest(format!("jupiter price API: {e}")))?;

    if !resp.status().is_success() {
        let status = resp.status();
        return Err(BotError::RpcRequest(format!(
            "jupiter price API HTTP {status}"
        )));
    }

    let body: serde_json::Value = resp.json().await.map_err(|e| {
        BotError::Serialization(format!("jupiter price json: {e}"))
    })?;

    let price_str = body
        .get("data")
        .and_then(|d| d.get(SOL_MINT))
        .and_then(|sol| sol.get("price"))
        .and_then(|p| p.as_str())
        .ok_or_else(|| BotError::RpcRequest(
            "SOL price not found in Jupiter response".into()
        ))?;

    let price: f64 = price_str.parse().map_err(|e| {
        BotError::Serialization(format!("SOL price parse: {e}"))
    })?;

    if !price.is_finite() {
        return Err(BotError::RpcRequest(format!(
            "SOL price is not finite: {price}"
        )));
    }

    if price < SANITY_MIN_USD || price > SANITY_MAX_USD {
        return Err(BotError::RpcRequest(format!(
            "SOL price ${price:.2} outside sanity range ${SANITY_MIN_USD:.0}-${SANITY_MAX_USD:.0}"
        )));
    }

    Ok(price)
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_oracle_returns_none() {
        let oracle = SolPriceOracle::new();
        assert!(oracle.price_usd().is_none());
    }

    #[test]
    fn set_price_returns_correct_value() {
        let oracle = SolPriceOracle::new();
        oracle.set_price(150.0);
        let price = oracle.price_usd();
        assert!(price.is_some());
        assert!((price.unwrap() - 150.0).abs() < f64::EPSILON);
    }

    #[test]
    fn nan_price_returns_none() {
        let oracle = SolPriceOracle::new();
        oracle.set_price(f64::NAN);
        assert!(oracle.price_usd().is_none());
    }

    #[test]
    fn negative_price_returns_none() {
        let oracle = SolPriceOracle::new();
        oracle.set_price(-50.0);
        assert!(oracle.price_usd().is_none());
    }

    #[test]
    fn zero_price_returns_none() {
        let oracle = SolPriceOracle::new();
        oracle.set_price(0.0);
        // 0.0 bits != 0u64 actually, but our check is price <= 0.0
        assert!(oracle.price_usd().is_none());
    }

    #[test]
    fn sanity_bounds_are_reasonable() {
        assert!(SANITY_MIN_USD >= 0.1);
        assert!(SANITY_MAX_USD <= 100_000.0);
        assert!(SANITY_MIN_USD < SANITY_MAX_USD);
    }

    #[test]
    fn price_or_zero_fallback() {
        let oracle = SolPriceOracle::new();
        assert_eq!(oracle.price_usd_or_zero(), 0.0);

        oracle.set_price(123.45);
        assert!((oracle.price_usd_or_zero() - 123.45).abs() < f64::EPSILON);
    }

    #[test]
    fn oracle_is_clone_cheap() {
        let oracle = SolPriceOracle::new();
        oracle.set_price(100.0);
        let clone = oracle.clone();
        assert!((clone.price_usd().unwrap() - 100.0).abs() < f64::EPSILON);

        // Update original — clone sees it (shared Arc)
        oracle.set_price(200.0);
        assert!((clone.price_usd().unwrap() - 200.0).abs() < f64::EPSILON);
    }
}
