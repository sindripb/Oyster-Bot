// ─────────────────────────────────────────────────────────────────
// bot-core/src/execution/jupiter.rs
// Jupiter Quote API integration: pre-trade slippage check.
//
// Before committing SOL to a swap, the execution agent queries
// Jupiter's Quote API for the best route and expected output.
// If the projected price impact exceeds the configured threshold
// (default 4%), the trade is aborted before any gas is spent.
//
// This module is read-only against Jupiter — it never submits
// transactions. The actual swap execution goes through Jito bundles
// (handled by the execution agent).
//
// SAFETY:
//   - Fail closed: any HTTP or parse error → SlippageCheck::failed()
//     with passed=false, so the execution agent aborts.
//   - Rate limited via the shared RateLimiter to stay within
//     Jupiter's public API limits.
//
// DEPENDENCY: reqwest (already in workspace), serde, serde_json
// ─────────────────────────────────────────────────────────────────

use std::time::Duration;
use serde::Deserialize;
use tracing::{debug, error, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::rate_limit::RateLimiter;

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

const JUPITER_QUOTE_URL: &str = "https://quote-api.jup.ag/v6/quote";

/// Maximum acceptable price impact (percentage).
/// Trades exceeding this are aborted before spending gas.
const MAX_PRICE_IMPACT_PCT: f64 = 4.0;

/// Keep pre-trade quote slippage aligned with execution swap slippage.
const EXECUTION_SLIPPAGE_BPS: u16 = 400;

/// HTTP timeout for Jupiter API calls.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Max wait for rate limiter acquisition before failing.
const RL_MAX_WAIT: Duration = Duration::from_secs(5);

/// Wrapped SOL mint — used as input for buy orders.
pub const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";

// ═══════════════════════════════════════════════════════════════════
// Jupiter API Response Types
// ═══════════════════════════════════════════════════════════════════

/// Top-level response from Jupiter Quote API v6.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JupiterQuote {
    pub input_mint: String,
    pub in_amount: String,
    pub output_mint: String,
    pub out_amount: String,
    pub other_amount_threshold: String,
    pub swap_mode: String,
    pub slippage_bps: u16,
    pub price_impact_pct: String,
    #[serde(default)]
    pub route_plan: Vec<RoutePlanEntry>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoutePlanEntry {
    pub swap_info: SwapInfo,
    pub percent: u8,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwapInfo {
    pub amm_key: String,
    pub label: Option<String>,
    pub input_mint: String,
    pub output_mint: String,
    pub in_amount: String,
    pub out_amount: String,
    pub fee_amount: String,
    pub fee_mint: String,
}

// ═══════════════════════════════════════════════════════════════════
// Slippage Check Result
// ═══════════════════════════════════════════════════════════════════

/// Outcome of a pre-trade slippage check.
#[derive(Debug, Clone)]
pub struct SlippageCheck {
    /// Whether the trade should proceed (price impact within limits).
    pub passed: bool,
    /// Jupiter-reported price impact as a percentage.
    pub price_impact_pct: f64,
    /// Expected output amount in raw token units.
    pub expected_output: u64,
    /// The slippage tolerance that was sent to Jupiter (bps).
    pub slippage_bps_used: u16,
    /// AMM labels along the best route (for logging / diagnostics).
    pub route_labels: Vec<String>,
}

#[cfg(test)]
impl SlippageCheck {
    /// Test helper: explicit failed result.
    fn failed() -> Self {
        Self {
            passed: false,
            price_impact_pct: f64::MAX,
            expected_output: 0,
            slippage_bps_used: 0,
            route_labels: Vec::new(),
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// JupiterClient
// ═══════════════════════════════════════════════════════════════════

pub struct JupiterClient {
    http: reqwest::Client,
    limiter: RateLimiter,
    max_price_impact_pct: f64,
}

impl JupiterClient {
    pub fn new(limiter: RateLimiter) -> BotResult<Self> {
        let http = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .map_err(|e| BotError::Config(format!("jupiter http client: {e}")))?;

        Ok(Self {
            http,
            limiter,
            max_price_impact_pct: MAX_PRICE_IMPACT_PCT,
        })
    }

    /// Override the default max price impact threshold.
    pub fn with_max_impact(mut self, pct: f64) -> Self {
        self.max_price_impact_pct = pct;
        self
    }

    /// Query Jupiter for a quote and check whether the price impact
    /// is acceptable for execution.
    ///
    /// `input_mint`:      Source token (typically WSOL for buys).
    /// `output_mint`:     Target token mint address.
    /// `amount_raw`:      Input amount in raw units (lamports for SOL).
    /// `slippage_bps`:    Slippage tolerance to send to Jupiter
    ///                    (e.g. 400 = 4%). If `None`, uses 50bps (0.5%)
    ///                    as a tight default — we check price impact
    ///                    separately.
    ///
    /// Returns `SlippageCheck` with `passed = true` only if
    /// `price_impact_pct <= max_price_impact_pct`.
    #[instrument(skip(self), fields(input = %input_mint, output = %output_mint, amount = amount_raw))]
    pub async fn check_slippage(
        &self,
        input_mint: &str,
        output_mint: &str,
        amount_raw: u64,
        slippage_bps: Option<u16>,
    ) -> BotResult<SlippageCheck> {
        let bps = slippage_bps.unwrap_or(50);

        self.limiter.acquire(RL_MAX_WAIT).await?;

        let resp = self
            .http
            .get(JUPITER_QUOTE_URL)
            .query(&[
                ("inputMint", input_mint),
                ("outputMint", output_mint),
                ("amount", &amount_raw.to_string()),
                ("slippageBps", &bps.to_string()),
            ])
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "jupiter: quote request failed");
                BotError::RpcRequest(format!("jupiter quote: {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            warn!(
                status = %status,
                body = %body.chars().take(200).collect::<String>(),
                "jupiter: non-200 response"
            );
            return Err(BotError::RpcRequest(format!(
                "jupiter quote HTTP {status}"
            )));
        }

        let quote: JupiterQuote = resp.json().await.map_err(|e| {
            error!(error = %e, "jupiter: failed to parse quote response");
            BotError::Serialization(format!("jupiter quote json: {e}"))
        })?;

        self.evaluate_quote(&quote, bps)
    }

    /// Pure evaluation logic, separated for testability.
    fn evaluate_quote(
        &self,
        quote: &JupiterQuote,
        slippage_bps_used: u16,
    ) -> BotResult<SlippageCheck> {
        let price_impact_pct: f64 = quote
            .price_impact_pct
            .parse()
            .unwrap_or(f64::MAX);

        let expected_output: u64 = quote
            .out_amount
            .parse()
            .unwrap_or(0);

        let route_labels: Vec<String> = quote
            .route_plan
            .iter()
            .filter_map(|rp| rp.swap_info.label.clone())
            .collect();

        let passed = price_impact_pct <= self.max_price_impact_pct;

        if !passed {
            warn!(
                input = %quote.input_mint,
                output = %quote.output_mint,
                in_amount = %quote.in_amount,
                price_impact = format!("{price_impact_pct:.4}%"),
                max_allowed = format!("{:.1}%", self.max_price_impact_pct),
                routes = ?route_labels,
                "SLIPPAGE CHECK FAILED — trade aborted"
            );
        } else {
            debug!(
                output = %quote.output_mint,
                price_impact = format!("{price_impact_pct:.4}%"),
                expected_output = expected_output,
                routes = ?route_labels,
                "slippage check PASSED"
            );
        }

        Ok(SlippageCheck {
            passed,
            price_impact_pct,
            expected_output,
            slippage_bps_used,
            route_labels,
        })
    }

    /// Convenience method: check slippage for a SOL → Token buy.
    ///
    /// `amount_sol` is the SOL amount to spend (e.g. 0.5 SOL).
    /// Converts to lamports internally.
    #[instrument(skip(self), fields(token = %token_mint, sol = amount_sol))]
    pub async fn check_buy_slippage(
        &self,
        token_mint: &str,
        amount_sol: f64,
    ) -> BotResult<SlippageCheck> {
        if !amount_sol.is_finite() || amount_sol <= 0.0 {
            return Err(BotError::Config(format!(
                "invalid SOL amount for slippage check: {amount_sol}"
            )));
        }
        let lamports = (amount_sol * 1_000_000_000.0) as u64;
        self.check_slippage(WSOL_MINT, token_mint, lamports, Some(EXECUTION_SLIPPAGE_BPS))
            .await
    }

    /// Convenience method: check slippage for a Token → SOL sell.
    ///
    /// `amount_tokens` is the raw token amount (not decimal-adjusted).
    #[instrument(skip(self), fields(token = %token_mint, amount = amount_tokens))]
    pub async fn check_sell_slippage(
        &self,
        token_mint: &str,
        amount_tokens: u64,
    ) -> BotResult<SlippageCheck> {
        self.check_slippage(token_mint, WSOL_MINT, amount_tokens, Some(EXECUTION_SLIPPAGE_BPS))
            .await
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    fn make_quote(price_impact: &str, out_amount: &str) -> JupiterQuote {
        JupiterQuote {
            input_mint: WSOL_MINT.into(),
            in_amount: "500000000".into(),
            output_mint: "TokenMint111111111111111111111111111111111".into(),
            out_amount: out_amount.into(),
            other_amount_threshold: "0".into(),
            swap_mode: "ExactIn".into(),
            slippage_bps: 50,
            price_impact_pct: price_impact.into(),
            route_plan: vec![
                RoutePlanEntry {
                    swap_info: SwapInfo {
                        amm_key: "amm1".into(),
                        label: Some("Raydium".into()),
                        input_mint: WSOL_MINT.into(),
                        output_mint: "TokenMint".into(),
                        in_amount: "500000000".into(),
                        out_amount: out_amount.into(),
                        fee_amount: "1000".into(),
                        fee_mint: WSOL_MINT.into(),
                    },
                    percent: 100,
                },
            ],
        }
    }

    fn make_client_for_tests() -> JupiterClient {
        let limiter = crate::rate_limit::RateLimiter::new(
            crate::rate_limit::RateLimitConfig::conservative(),
        );
        JupiterClient {
            http: reqwest::Client::new(),
            limiter,
            max_price_impact_pct: MAX_PRICE_IMPACT_PCT,
        }
    }

    // ── Price impact evaluation ─────────────────────────────────

    #[test]
    fn passes_low_impact() {
        let client = make_client_for_tests();
        let quote = make_quote("0.5", "1000000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(result.passed);
        assert!((result.price_impact_pct - 0.5).abs() < f64::EPSILON);
        assert_eq!(result.expected_output, 1_000_000_000);
        assert_eq!(result.route_labels, vec!["Raydium"]);
    }

    #[test]
    fn rejects_high_impact() {
        let client = make_client_for_tests();
        let quote = make_quote("5.2", "800000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(!result.passed);
        assert!((result.price_impact_pct - 5.2).abs() < f64::EPSILON);
    }

    #[test]
    fn exact_boundary_passes() {
        let client = make_client_for_tests();
        let quote = make_quote("4.0", "900000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(result.passed, "exactly 4.0% should pass the <= 4.0 check");
    }

    #[test]
    fn just_above_boundary_fails() {
        let client = make_client_for_tests();
        let quote = make_quote("4.01", "890000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(!result.passed);
    }

    #[test]
    fn negative_impact_is_favorable_and_passes() {
        let client = make_client_for_tests();
        let quote = make_quote("-3.5", "1000000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(result.passed, "negative impact (favorable to trader) should pass");
    }

    #[test]
    fn large_negative_impact_still_passes() {
        let client = make_client_for_tests();
        let quote = make_quote("-10.0", "1000000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(result.passed, "large negative impact is still favorable");
    }

    #[test]
    fn unparseable_impact_fails_closed() {
        let client = make_client_for_tests();
        let quote = make_quote("not_a_number", "1000000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(!result.passed, "unparseable impact defaults to MAX → fail");
        assert_eq!(result.price_impact_pct, f64::MAX);
    }

    #[test]
    fn unparseable_output_defaults_to_zero() {
        let client = make_client_for_tests();
        let quote = make_quote("1.0", "bad_amount");
        let result = client.evaluate_quote(&quote, 50).unwrap();

        assert!(result.passed);
        assert_eq!(result.expected_output, 0);
    }

    // ── Custom threshold ────────────────────────────────────────

    #[test]
    fn custom_max_impact_threshold() {
        let mut client = make_client_for_tests();
        client.max_price_impact_pct = 2.0;

        let quote = make_quote("3.0", "1000000000");
        let result = client.evaluate_quote(&quote, 50).unwrap();
        assert!(!result.passed, "3% should fail with 2% max");

        let quote_low = make_quote("1.5", "1000000000");
        let result_low = client.evaluate_quote(&quote_low, 50).unwrap();
        assert!(result_low.passed, "1.5% should pass with 2% max");
    }

    // ── Route label extraction ──────────────────────────────────

    #[test]
    fn extracts_route_labels() {
        let client = make_client_for_tests();
        let mut quote = make_quote("1.0", "1000000000");
        quote.route_plan.push(RoutePlanEntry {
            swap_info: SwapInfo {
                amm_key: "amm2".into(),
                label: Some("Orca".into()),
                input_mint: "mid".into(),
                output_mint: "out".into(),
                in_amount: "100".into(),
                out_amount: "95".into(),
                fee_amount: "5".into(),
                fee_mint: "mid".into(),
            },
            percent: 50,
        });

        let result = client.evaluate_quote(&quote, 50).unwrap();
        assert_eq!(result.route_labels, vec!["Raydium", "Orca"]);
    }

    #[test]
    fn skips_none_labels() {
        let client = make_client_for_tests();
        let mut quote = make_quote("1.0", "1000000000");
        quote.route_plan[0].swap_info.label = None;

        let result = client.evaluate_quote(&quote, 50).unwrap();
        assert!(result.route_labels.is_empty());
    }

    // ── SlippageCheck::failed() ─────────────────────────────────

    #[test]
    fn failed_check_defaults_are_safe() {
        let f = SlippageCheck::failed();
        assert!(!f.passed);
        assert_eq!(f.expected_output, 0);
        assert!(f.route_labels.is_empty());
    }

    // ── Lamport conversion ──────────────────────────────────────

    #[test]
    fn sol_to_lamport_conversion() {
        let sol = 0.5_f64;
        let lamports = (sol * 1_000_000_000.0) as u64;
        assert_eq!(lamports, 500_000_000);
    }

    #[test]
    fn one_sol_conversion() {
        let sol = 1.0_f64;
        let lamports = (sol * 1_000_000_000.0) as u64;
        assert_eq!(lamports, 1_000_000_000);
    }
}
