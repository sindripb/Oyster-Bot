// ─────────────────────────────────────────────────────────────────
// bot-core/src/filter/structural.rs
// StructuralValidator: On-chain structural safety checks.
//
// Three independent guards that ALL must pass before a token is
// eligible for trade execution:
//
//   1. Authorities
//      Query the SPL Token Program mint account.
//      Reject if mint_authority or freeze_authority are Option::Some.
//      A live mint authority can inflate supply; a live freeze
//      authority can lock holder accounts arbitrarily.
//
//   2. Liquidity
//      Query the Raydium AMM v4 Pool account (offset-based deser).
//      Fetch vault balances via getTokenAccountBalance.
//      Calculate total USD value via the SOL side of the
//      constant-product invariant. Reject if < $20,000.
//
//   3. Top Wallet Concentration
//      Query the largest token holders via getTokenLargestAccounts.
//      Reject if any single wallet — excluding the Raydium LP
//      vault — holds > 20% of total supply.
//
// SAFETY INVARIANT:
//   Fail closed. On ANY RPC error, deserialization failure, or
//   missing data → return Err(...) or Ok(false). We NEVER assume
//   a token is structurally safe when evidence is absent.
// ─────────────────────────────────────────────────────────────────

use std::str::FromStr;
use solana_sdk::pubkey::Pubkey;
use tracing::{debug, error, info, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::helius::client::HeliusClient;
use crate::helius::types::ParsedMintInfo;
use crate::accounts::RaydiumPoolInfo;

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

/// Minimum total liquidity (USD) in the Raydium pool.
const MIN_LIQUIDITY_USD: f64 = 20_000.0;

/// Maximum fraction of supply a single non-LP wallet may hold.
const MAX_TOP_WALLET_PCT: f64 = 0.20;

/// Number of top holders to inspect via getTokenLargestAccounts.
const TOP_HOLDER_COUNT: usize = 20;

/// Lamports per SOL for unit conversion.
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

/// Wrapped SOL mint address (native SOL in SPL token form).
const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";

// ═══════════════════════════════════════════════════════════════════
// StructuralValidator
// ═══════════════════════════════════════════════════════════════════

#[derive(Clone, Debug)]
pub struct StructuralValidator {
    client: HeliusClient,
}

impl StructuralValidator {
    pub fn new(client: HeliusClient) -> Self {
        Self { client }
    }

    /// Run all three structural checks against a token mint and its
    /// associated Raydium pool.
    ///
    /// Returns `Ok(true)` only when every gate passes.
    /// Returns `Ok(false)` on any policy violation.
    /// Returns `Err(...)` on infrastructure failure (also means "do not trade").
    ///
    /// `sol_price_usd` is the current SOL/USD spot price from the
    /// caller's price oracle — required for the liquidity USD calc.
    #[instrument(skip(self), fields(mint = %mint, pool = %pool_address))]
    pub async fn validate(
        &self,
        mint: &Pubkey,
        pool_address: &Pubkey,
        sol_price_usd: f64,
    ) -> BotResult<bool> {
        if !sol_price_usd.is_finite() || sol_price_usd <= 0.0 {
            error!(
                sol_price_usd = sol_price_usd,
                "REJECTED: invalid SOL price — cannot compute liquidity safely"
            );
            return Ok(false);
        }

        // ── Gate 1: Authorities ─────────────────────────────────
        let mint_info = self.client.get_mint_info(mint).await?;

        if !Self::check_authorities(mint, &mint_info) {
            return Ok(false);
        }

        // ── Gate 2: Liquidity ───────────────────────────────────
        let pool_data = self.client.get_account_data_raw(pool_address).await?;
        let pool_info = RaydiumPoolInfo::parse(
            &pool_address.to_string(),
            &pool_data,
        )?;

        if !pool_info.is_swappable() {
            warn!(
                mint = %mint,
                status = pool_info.status,
                "REJECTED: pool is not in a swappable state"
            );
            return Ok(false);
        }

        let wsol_pubkey = Pubkey::from_str(WSOL_MINT)
            .map_err(|_| BotError::Config("invalid WSOL mint constant".into()))?;

        // Identify which side of the pool is SOL and which is our token.
        let (sol_vault, token_vault) =
            if pool_info.coin_mint == wsol_pubkey {
                (&pool_info.coin_vault, &pool_info.pc_vault)
            } else if pool_info.pc_mint == wsol_pubkey {
                (&pool_info.pc_vault, &pool_info.coin_vault)
            } else {
                warn!(
                    mint = %mint,
                    coin_mint = %pool_info.coin_mint,
                    pc_mint = %pool_info.pc_mint,
                    "REJECTED: pool does not match expected TOKEN/WSOL pair"
                );
                return Ok(false);
            };

        let sol_vault_balance = self.client.get_token_account_balance(sol_vault).await?;

        if !Self::check_liquidity(mint, sol_vault_balance, sol_price_usd) {
            return Ok(false);
        }

        // ── Gate 3: Top Wallet Concentration ────────────────────
        let lp_vault_address = token_vault.to_string();

        let passes_wallet = self
            .check_top_wallet(mint, mint_info.supply, &lp_vault_address)
            .await?;

        if !passes_wallet {
            return Ok(false);
        }

        info!(
            mint = %mint,
            pool = %pool_address,
            supply = mint_info.supply,
            "structural validation PASSED — all three gates clear"
        );
        Ok(true)
    }

    // ─────────────────────────────────────────────────────────────
    // Gate 1: Authority Check
    // ─────────────────────────────────────────────────────────────

    /// Reject if either mint_authority or freeze_authority is Some.
    fn check_authorities(mint: &Pubkey, info: &ParsedMintInfo) -> bool {
        if info.mint_authority.is_some() {
            warn!(
                mint = %mint,
                authority = ?info.mint_authority,
                "REJECTED: mint authority is NOT revoked — issuer can inflate supply"
            );
            return false;
        }

        if info.freeze_authority.is_some() {
            warn!(
                mint = %mint,
                authority = ?info.freeze_authority,
                "REJECTED: freeze authority is NOT revoked — accounts can be frozen"
            );
            return false;
        }

        debug!(mint = %mint, "gate 1 PASSED: both authorities revoked");
        true
    }

    // ─────────────────────────────────────────────────────────────
    // Gate 2: Liquidity Check
    // ─────────────────────────────────────────────────────────────

    /// Calculate total LP USD value from the SOL vault balance.
    /// Uses the constant-product invariant: total LP ≈ 2 × SOL side.
    fn check_liquidity(
        mint: &Pubkey,
        sol_vault_lamports: u64,
        sol_price_usd: f64,
    ) -> bool {
        let sol_amount = sol_vault_lamports as f64 / LAMPORTS_PER_SOL;
        let total_lp_usd = 2.0 * sol_amount * sol_price_usd;

        if total_lp_usd < MIN_LIQUIDITY_USD {
            warn!(
                mint = %mint,
                total_lp_usd = format!("${total_lp_usd:.2}"),
                min_required = format!("${MIN_LIQUIDITY_USD:.2}"),
                sol_reserves = format!("{sol_amount:.4} SOL"),
                "REJECTED: insufficient pool liquidity"
            );
            return false;
        }

        debug!(
            mint = %mint,
            total_lp_usd = format!("${total_lp_usd:.2}"),
            sol_reserves = format!("{sol_amount:.4} SOL"),
            "gate 2 PASSED: liquidity sufficient"
        );
        true
    }

    // ─────────────────────────────────────────────────────────────
    // Gate 3: Top Wallet Concentration
    // ─────────────────────────────────────────────────────────────

    /// Reject if any single wallet (excluding the Raydium LP vault)
    /// holds > 20% of total supply.
    async fn check_top_wallet(
        &self,
        mint: &Pubkey,
        total_supply: u64,
        lp_vault_address: &str,
    ) -> BotResult<bool> {
        if total_supply == 0 {
            warn!(mint = %mint, "REJECTED: zero total supply");
            return Ok(false);
        }

        let holders = self
            .client
            .get_largest_holders(mint, TOP_HOLDER_COUNT)
            .await?;

        if holders.is_empty() {
            warn!(mint = %mint, "REJECTED: no holder data returned from RPC");
            return Ok(false);
        }

        for entry in &holders {
            if entry.address == lp_vault_address {
                debug!(
                    ata = %entry.address,
                    "skipping Raydium LP vault in concentration check"
                );
                continue;
            }

            // FIX H2: fail CLOSED on unparseable balance instead of
            // defaulting to 0 (which would hide a whale).
            let balance = match entry.amount.parse::<u64>() {
                Ok(b) => b,
                Err(e) => {
                    warn!(
                        mint = %mint,
                        ata = %entry.address,
                        raw_amount = %entry.amount,
                        error = %e,
                        "REJECTED: holder balance unparseable — fail closed"
                    );
                    return Ok(false);
                }
            };

            let pct = balance as f64 / total_supply as f64;

            if pct > MAX_TOP_WALLET_PCT {
                let owner = self
                    .client
                    .resolve_ata_owner(&entry.address)
                    .await
                    .unwrap_or_else(|_| entry.address.clone());

                warn!(
                    mint = %mint,
                    wallet = %owner,
                    token_account = %entry.address,
                    holding_pct = format!("{:.2}%", pct * 100.0),
                    threshold = format!("{:.0}%", MAX_TOP_WALLET_PCT * 100.0),
                    "REJECTED: single wallet exceeds concentration limit"
                );
                return Ok(false);
            }
        }

        debug!(
            mint = %mint,
            holders_checked = holders.len(),
            max_allowed_pct = format!("{:.0}%", MAX_TOP_WALLET_PCT * 100.0),
            "gate 3 PASSED: no wallet exceeds concentration limit"
        );
        Ok(true)
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    // ── Gate 1: Authority tests ─────────────────────────────────

    #[test]
    fn rejects_live_mint_authority() {
        let mint = Pubkey::new_unique();
        let info = ParsedMintInfo {
            mint_authority: Some("SomeAuthority111111111111111".into()),
            freeze_authority: None,
            supply: 1_000_000_000,
            decimals: 9,
        };
        assert!(!StructuralValidator::check_authorities(&mint, &info));
    }

    #[test]
    fn rejects_live_freeze_authority() {
        let mint = Pubkey::new_unique();
        let info = ParsedMintInfo {
            mint_authority: None,
            freeze_authority: Some("SomeFreezeAuth1111111111111".into()),
            supply: 1_000_000_000,
            decimals: 9,
        };
        assert!(!StructuralValidator::check_authorities(&mint, &info));
    }

    #[test]
    fn rejects_both_authorities_live() {
        let mint = Pubkey::new_unique();
        let info = ParsedMintInfo {
            mint_authority: Some("MintAuth11111111111111111111".into()),
            freeze_authority: Some("FreezeAuth111111111111111111".into()),
            supply: 1_000_000_000,
            decimals: 9,
        };
        assert!(!StructuralValidator::check_authorities(&mint, &info));
    }

    #[test]
    fn passes_both_authorities_revoked() {
        let mint = Pubkey::new_unique();
        let info = ParsedMintInfo {
            mint_authority: None,
            freeze_authority: None,
            supply: 1_000_000_000,
            decimals: 9,
        };
        assert!(StructuralValidator::check_authorities(&mint, &info));
    }

    // ── Gate 2: Liquidity tests ─────────────────────────────────

    #[test]
    fn rejects_thin_liquidity() {
        let mint = Pubkey::new_unique();
        // 50 SOL at $150 = $7,500 per side → $15,000 total < $20,000
        assert!(!StructuralValidator::check_liquidity(
            &mint,
            50_000_000_000, // 50 SOL in lamports
            150.0,
        ));
    }

    #[test]
    fn passes_sufficient_liquidity() {
        let mint = Pubkey::new_unique();
        // 100 SOL at $150 = $15,000 per side → $30,000 total >= $20,000
        assert!(StructuralValidator::check_liquidity(
            &mint,
            100_000_000_000, // 100 SOL
            150.0,
        ));
    }

    #[test]
    fn liquidity_boundary_exact_threshold() {
        let mint = Pubkey::new_unique();
        // Exactly $20,000: 2 × (66.666... SOL × $150) = $20,000
        // 66.666... SOL = 66_666_666_667 lamports
        assert!(StructuralValidator::check_liquidity(
            &mint,
            66_666_666_667,
            150.0,
        ));
    }

    #[test]
    fn rejects_zero_lamports() {
        let mint = Pubkey::new_unique();
        assert!(!StructuralValidator::check_liquidity(&mint, 0, 150.0));
    }

    // ── Gate 3: Top wallet (pure logic portion) ─────────────────

    #[test]
    fn concentration_math_above_threshold() {
        let balance: u64 = 2_500_000_000;
        let supply: u64 = 10_000_000_000;
        let pct = balance as f64 / supply as f64;
        assert_eq!(pct, 0.25);
        assert!(pct > MAX_TOP_WALLET_PCT);
    }

    #[test]
    fn concentration_math_below_threshold() {
        let balance: u64 = 1_900_000_000;
        let supply: u64 = 10_000_000_000;
        let pct = balance as f64 / supply as f64;
        assert_eq!(pct, 0.19);
        assert!(pct <= MAX_TOP_WALLET_PCT);
    }

    #[test]
    fn concentration_exact_boundary() {
        let balance: u64 = 2_000_000_000;
        let supply: u64 = 10_000_000_000;
        let pct = balance as f64 / supply as f64;
        assert_eq!(pct, 0.20);
        // Exactly 20% does NOT exceed the > 20% check.
        assert!(!(pct > MAX_TOP_WALLET_PCT));
    }
}
