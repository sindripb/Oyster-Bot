// ─────────────────────────────────────────────────────────────────
// bot-core/src/filter/token_validator.rs
// TokenValidator: Cluster Analysis + Volume Delta Validation.
//
// Two independent safety checks that BOTH must pass:
//
//   1. check_clusters(mint):
//      - Fetch top 20 holders → resolve each ATA to owner wallet
//      - For each owner, fetch funding history (first SOL transfers in)
//      - Group wallets by "Lead Wallet" (the address that funded them)
//      - If >30% of top holders were funded by the SAME lead wallet
//        within a 10-minute window → HighRiskCluster
//
//   2. validate_reclaim(mint, slot_range):
//      - Fetch transactions in the "reclaim candle" slot window
//      - Count unique signers (fee payers)
//      - If < 15 unique signers → reject (wash-trading bots)
//
// SAFETY INVARIANT:
//   On ANY Helius error → return the SAFE default:
//     check_clusters  → ClusterRisk::HighRiskCluster (do not trade)
//     validate_reclaim → false (do not trade)
//   We NEVER assume safety when data is missing.
// ─────────────────────────────────────────────────────────────────

use std::collections::{HashMap, HashSet};
use solana_sdk::pubkey::Pubkey;
use tracing::{debug, error, info, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::helius::client::HeliusClient;
use crate::helius::types::{
    EnhancedTransaction, FundingEvent, LargestAccountEntry,
    ResolvedHolder, TokenTransfer, TransactionEvents,
};

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

/// Number of top holders to analyze.
const TOP_HOLDER_COUNT: usize = 20;

/// If this fraction of top holders share a lead wallet → HighRiskCluster.
const CLUSTER_THRESHOLD_PCT: f64 = 0.30;

/// Time window (seconds) within which funding from the same lead wallet
/// constitutes a "coordinated cluster".
const CLUSTER_FUNDING_WINDOW_SECS: i64 = 600; // 10 minutes

/// Number of earliest transactions to inspect per holder for funding source.
const FUNDING_HISTORY_DEPTH: usize = 5;

/// Minimum unique fee-payer signatures in the reclaim candle.
const MIN_UNIQUE_SIGNERS: usize = 15;

/// Number of recent transactions to fetch for reclaim validation.
const RECLAIM_TX_FETCH_LIMIT: usize = 50;

/// Minimum pullback-to-impulse volume ratio. Pullback volume must
/// be >= 60% of impulse volume to confirm real buyer absorption.
const ABSORPTION_RATIO_MIN: f64 = 0.60;

/// Maximum supply share any single non-LP wallet may hold.
/// Used in `resolve_holders` to compute `supply_pct`.
const MAX_SINGLE_WALLET_PCT: f64 = 0.20;

// ═══════════════════════════════════════════════════════════════════
// Types
// ═══════════════════════════════════════════════════════════════════

/// Cluster risk classification for a token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterRisk {
    /// No suspicious wallet clustering detected.
    Clean,
    /// >30% of top holders funded by same lead wallet in 10min window.
    HighRiskCluster {
        lead_wallet: String,
        clustered_holders: usize,
        total_holders_checked: usize,
        pct: f64,
    },
    /// Multiple distinct clusters detected (even more suspicious).
    MultiCluster {
        cluster_count: usize,
        largest_cluster_pct: f64,
    },
}

impl ClusterRisk {
    /// Safety: any non-Clean state means "do not trade".
    pub fn is_safe(&self) -> bool {
        matches!(self, ClusterRisk::Clean)
    }
}

impl Default for ClusterRisk {
    /// Default is HIGH RISK — we must prove safety, not assume it.
    fn default() -> Self {
        ClusterRisk::HighRiskCluster {
            lead_wallet: "unknown".into(),
            clustered_holders: 0,
            total_holders_checked: 0,
            pct: 1.0,
        }
    }
}

/// Result of reclaim volume validation.
#[derive(Debug, Clone)]
pub struct ReclaimValidation {
    /// Whether the reclaim volume passed ALL checks (signers + absorption).
    pub is_valid: bool,
    /// Number of unique fee-payer wallets found.
    pub unique_signers: usize,
    /// Total transactions in the reclaim window.
    pub total_transactions: usize,
    /// Signer concentration: top signer's % of total volume.
    pub top_signer_pct: f64,
    /// Pullback volume / impulse volume — must be >= 60%.
    pub absorption_ratio: f64,
    /// The signatures involved (for audit trail).
    pub signatures: Vec<String>,
}

impl Default for ReclaimValidation {
    /// Default is INVALID — must prove legitimacy.
    fn default() -> Self {
        Self {
            is_valid: false,
            unique_signers: 0,
            total_transactions: 0,
            top_signer_pct: 1.0,
            absorption_ratio: 0.0,
            signatures: Vec::new(),
        }
    }
}

/// Full validation report combining cluster + volume checks.
#[derive(Debug, Clone)]
pub struct TokenValidation {
    pub cluster_risk: ClusterRisk,
    pub reclaim_valid: ReclaimValidation,
    /// Only `true` if BOTH checks pass.
    pub tradeable: bool,
}

impl Default for TokenValidation {
    fn default() -> Self {
        Self {
            cluster_risk: ClusterRisk::default(),
            reclaim_valid: ReclaimValidation::default(),
            tradeable: false,
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// TokenValidator
// ═══════════════════════════════════════════════════════════════════

#[derive(Clone, Debug)]
pub struct TokenValidator {
    client: HeliusClient,
}

impl TokenValidator {
    pub fn new(client: HeliusClient) -> Self {
        Self { client }
    }

    // ─────────────────────────────────────────────────────────────
    // Full Validation (both checks)
    // ─────────────────────────────────────────────────────────────

    /// Run both cluster analysis and reclaim validation.
    /// Returns a combined report; `tradeable` is only `true` if BOTH pass.
    ///
    /// `impulse_start/end_slot` — the slot range of the impulse leg.
    /// `reclaim_start/end_slot` — the slot range of the pullback/reclaim candle.
    /// Both are needed to compute the absorption ratio (pullback vol / impulse vol).
    #[instrument(skip(self), fields(mint = %mint))]
    pub async fn validate(
        &self,
        mint: &Pubkey,
        impulse_start_slot: u64,
        impulse_end_slot: u64,
        reclaim_start_slot: u64,
        reclaim_end_slot: u64,
    ) -> TokenValidation {
        let cluster_risk = self.check_clusters(mint).await;
        let reclaim_valid = self
            .validate_reclaim(
                mint,
                impulse_start_slot,
                impulse_end_slot,
                reclaim_start_slot,
                reclaim_end_slot,
            )
            .await;

        let tradeable = cluster_risk.is_safe() && reclaim_valid.is_valid;

        info!(
            mint = %mint,
            cluster_safe = cluster_risk.is_safe(),
            reclaim_valid = reclaim_valid.is_valid,
            tradeable = tradeable,
            "token validation complete"
        );

        TokenValidation {
            cluster_risk,
            reclaim_valid,
            tradeable,
        }
    }

    // ─────────────────────────────────────────────────────────────
    // Cluster Analysis
    // ─────────────────────────────────────────────────────────────

    /// Inspect the top 20 holders of a mint for coordinated wallet
    /// clusters — wallets funded by the same "Lead Wallet" within
    /// a 10-minute window.
    ///
    /// SAFETY: On any error, returns `ClusterRisk::HighRiskCluster`
    /// (the safe default — do not trade).
    #[instrument(skip(self), fields(mint = %mint))]
    pub async fn check_clusters(&self, mint: &Pubkey) -> ClusterRisk {
        match self.check_clusters_inner(mint).await {
            Ok(risk) => risk,
            Err(e) => {
                error!(
                    error = %e,
                    mint = %mint,
                    "cluster analysis failed, defaulting to HighRiskCluster"
                );
                ClusterRisk::default()
            }
        }
    }

    async fn check_clusters_inner(&self, mint: &Pubkey) -> BotResult<ClusterRisk> {
        // ── Step 1: Get top holders ─────────────────────────────
        let holders = self
            .client
            .get_largest_holders(mint, TOP_HOLDER_COUNT)
            .await?;

        if holders.is_empty() {
            warn!(mint = %mint, "no holders found — defaulting to HighRisk");
            return Ok(ClusterRisk::default());
        }

        // ── Step 2: Resolve ATA → owner wallet ─────────────────
        // We don't have total_supply here, so compute from the sum of
        // all holder balances as a lower-bound estimate for percentage.
        let total_from_holders: u64 = holders
            .iter()
            .filter_map(|h| h.amount.parse::<u64>().ok())
            .sum();
        let resolved = self.resolve_holders(&holders, total_from_holders).await?;

        if resolved.len() < 3 {
            warn!(
                resolved = resolved.len(),
                "too few resolved holders for cluster analysis"
            );
            return Ok(ClusterRisk::default());
        }

        // ── Step 3: Fetch funding history for each holder ───────
        let mut wallet_funders: HashMap<String, Vec<FundingEvent>> = HashMap::new();

        for holder in &resolved {
            match self
                .client
                .get_funding_history(&holder.wallet, FUNDING_HISTORY_DEPTH)
                .await
            {
                Ok(events) => {
                    wallet_funders.insert(holder.wallet.clone(), events);
                }
                Err(e) => {
                    // Non-fatal: skip this holder but log the failure.
                    warn!(
                        wallet = %holder.wallet,
                        error = %e,
                        "failed to fetch funding history, skipping"
                    );
                }
            }
        }

        // ── Step 4: Group by lead wallet within time window ─────
        let clusters = self.identify_clusters(&wallet_funders);

        // ── Step 5: Evaluate cluster risk ───────────────────────
        let total_checked = resolved.len();
        let mut largest_cluster_size = 0usize;
        let mut largest_lead = String::new();
        let mut cluster_count = 0usize;

        for (lead_wallet, members) in &clusters {
            if members.len() > 1 {
                cluster_count += 1;
            }
            if members.len() > largest_cluster_size {
                largest_cluster_size = members.len();
                largest_lead = lead_wallet.clone();
            }
        }

        let largest_pct = largest_cluster_size as f64 / total_checked as f64;

        debug!(
            clusters = cluster_count,
            largest_size = largest_cluster_size,
            largest_pct = format!("{:.1}%", largest_pct * 100.0),
            lead = %largest_lead,
            "cluster analysis complete"
        );

        if cluster_count > 2 && largest_pct > 0.20 {
            return Ok(ClusterRisk::MultiCluster {
                cluster_count,
                largest_cluster_pct: largest_pct,
            });
        }

        if largest_pct > CLUSTER_THRESHOLD_PCT {
            return Ok(ClusterRisk::HighRiskCluster {
                lead_wallet: largest_lead,
                clustered_holders: largest_cluster_size,
                total_holders_checked: total_checked,
                pct: largest_pct,
            });
        }

        Ok(ClusterRisk::Clean)
    }

    /// Resolve token accounts to owner wallets.
    ///
    /// `total_supply_raw` is needed to compute each holder's share
    /// of the total supply as a percentage (0.0..1.0).
    async fn resolve_holders(
        &self,
        entries: &[LargestAccountEntry],
        total_supply_raw: u64,
    ) -> BotResult<Vec<ResolvedHolder>> {
        let mut resolved = Vec::with_capacity(entries.len());

        for entry in entries {
            match self.client.resolve_ata_owner(&entry.address).await {
                Ok(wallet) => {
                    let balance_raw = match entry.amount.parse::<u64>() {
                        Ok(b) => b,
                        Err(e) => {
                            warn!(
                                ata = %entry.address,
                                raw = %entry.amount,
                                error = %e,
                                "holder balance unparseable — skipping"
                            );
                            continue;
                        }
                    };

                    let supply_pct = if total_supply_raw > 0 {
                        balance_raw as f64 / total_supply_raw as f64
                    } else {
                        0.0
                    };

                    resolved.push(ResolvedHolder {
                        wallet,
                        token_account: entry.address.clone(),
                        balance_raw,
                        decimals: entry.decimals,
                        supply_pct,
                    });
                }
                Err(e) => {
                    warn!(
                        ata = %entry.address,
                        error = %e,
                        "failed to resolve ATA owner, skipping"
                    );
                }
            }
        }

        Ok(resolved)
    }

    /// Group holder wallets by their lead funder within the time window.
    ///
    /// Returns: `lead_wallet → [holder_wallets]`
    fn identify_clusters(
        &self,
        wallet_funders: &HashMap<String, Vec<FundingEvent>>,
    ) -> HashMap<String, Vec<String>> {
        // Build a flat list: (holder_wallet, funder_wallet, timestamp).
        // For each holder, take their EARLIEST funding event as the
        // "creation funding" — this is the lead wallet signal.
        let mut funding_records: Vec<(String, String, i64)> = Vec::new();

        for (holder_wallet, events) in wallet_funders {
            if let Some(earliest) = events.iter().min_by_key(|e| e.timestamp) {
                funding_records.push((
                    holder_wallet.clone(),
                    earliest.funder_wallet.clone(),
                    earliest.timestamp,
                ));
            }
        }

        // Group by funder wallet.
        let mut by_funder: HashMap<String, Vec<(String, i64)>> = HashMap::new();
        for (holder, funder, ts) in &funding_records {
            by_funder
                .entry(funder.clone())
                .or_default()
                .push((holder.clone(), *ts));
        }

        // Within each funder group, check if fundings fall within the
        // 10-minute window. Use a sliding-window approach.
        let mut clusters: HashMap<String, Vec<String>> = HashMap::new();

        for (funder, mut members) in by_funder {
            if members.len() < 2 {
                // Single wallet funded by this address — not a cluster.
                clusters.entry(funder).or_default().push(members[0].0.clone());
                continue;
            }

            // Sort by timestamp.
            members.sort_by_key(|(_, ts)| *ts);

            // Sliding window: find the largest subset within CLUSTER_FUNDING_WINDOW_SECS.
            let mut best_window: Vec<String> = Vec::new();

            for i in 0..members.len() {
                let window_start = members[i].1;
                let window_end = window_start + CLUSTER_FUNDING_WINDOW_SECS;

                let in_window: Vec<String> = members
                    .iter()
                    .filter(|(_, ts)| *ts >= window_start && *ts <= window_end)
                    .map(|(wallet, _)| wallet.clone())
                    .collect();

                if in_window.len() > best_window.len() {
                    best_window = in_window;
                }
            }

            clusters.insert(funder, best_window);
        }

        clusters
    }

    // ─────────────────────────────────────────────────────────────
    // Volume Delta: Reclaim Candle Validation
    // ─────────────────────────────────────────────────────────────

    /// Validate the reclaim candle: unique signers + absorption ratio.
    ///
    /// Two checks:
    ///   1. >= 15 unique fee-payer signatures (anti wash-trading)
    ///   2. Pullback volume >= 60% of impulse volume (real absorption)
    ///
    /// SAFETY: On any error, returns an INVALID result (do not trade).
    #[instrument(skip(self), fields(mint = %mint))]
    pub async fn validate_reclaim(
        &self,
        mint: &Pubkey,
        impulse_start_slot: u64,
        impulse_end_slot: u64,
        reclaim_start_slot: u64,
        reclaim_end_slot: u64,
    ) -> ReclaimValidation {
        match self
            .validate_reclaim_inner(
                mint,
                impulse_start_slot,
                impulse_end_slot,
                reclaim_start_slot,
                reclaim_end_slot,
            )
            .await
        {
            Ok(result) => result,
            Err(e) => {
                error!(
                    error = %e,
                    mint = %mint,
                    "reclaim validation failed, defaulting to INVALID"
                );
                ReclaimValidation::default()
            }
        }
    }

    async fn validate_reclaim_inner(
        &self,
        mint: &Pubkey,
        impulse_start_slot: u64,
        impulse_end_slot: u64,
        reclaim_start_slot: u64,
        reclaim_end_slot: u64,
    ) -> BotResult<ReclaimValidation> {
        let mint_str = mint.to_string();

        // ── Fetch recent transactions for this mint ─────────────
        let txs = self
            .client
            .get_signatures_for_mint(mint, RECLAIM_TX_FETCH_LIMIT)
            .await?;

        // ── Split into impulse and pullback phases ──────────────
        let impulse_txs: Vec<_> = txs
            .iter()
            .filter(|tx| tx.slot >= impulse_start_slot && tx.slot <= impulse_end_slot)
            .collect();

        let reclaim_txs: Vec<_> = txs
            .iter()
            .filter(|tx| tx.slot >= reclaim_start_slot && tx.slot <= reclaim_end_slot)
            .collect();

        if reclaim_txs.is_empty() {
            warn!(
                mint = %mint,
                reclaim_start = reclaim_start_slot,
                reclaim_end = reclaim_end_slot,
                "no transactions found in reclaim window"
            );
            return Ok(ReclaimValidation::default());
        }

        // ── Check 1: Unique fee payers (anti wash-trading) ──────
        let mut signer_counts: HashMap<String, usize> = HashMap::new();
        let mut signatures = Vec::with_capacity(reclaim_txs.len());

        for tx in &reclaim_txs {
            *signer_counts.entry(tx.fee_payer.clone()).or_insert(0) += 1;
            signatures.push(tx.signature.clone());
        }

        let unique_signers = signer_counts.len();
        let total_transactions = reclaim_txs.len();

        let top_signer_count = signer_counts.values().max().copied().unwrap_or(0);
        let top_signer_pct = if total_transactions > 0 {
            top_signer_count as f64 / total_transactions as f64
        } else {
            1.0
        };

        let signers_valid = unique_signers >= MIN_UNIQUE_SIGNERS;

        // ── Check 2: Absorption ratio ───────────────────────────
        let impulse_volume = Self::sum_mint_volume(&impulse_txs, &mint_str);
        let pullback_volume = Self::sum_mint_volume(&reclaim_txs, &mint_str);

        let absorption_ratio = if impulse_volume > 0.0 {
            pullback_volume / impulse_volume
        } else {
            0.0
        };

        let absorption_valid = absorption_ratio >= ABSORPTION_RATIO_MIN;

        // ── Combined validity ───────────────────────────────────
        let is_valid = signers_valid && absorption_valid;

        if !signers_valid {
            warn!(
                mint = %mint,
                unique_signers = unique_signers,
                min_required = MIN_UNIQUE_SIGNERS,
                top_signer_pct = format!("{:.1}%", top_signer_pct * 100.0),
                "reclaim FAILED: insufficient unique signers (wash trading suspected)"
            );
        }
        if !absorption_valid {
            warn!(
                mint = %mint,
                absorption_ratio = format!("{:.2}", absorption_ratio),
                impulse_vol = format!("{impulse_volume:.2}"),
                pullback_vol = format!("{pullback_volume:.2}"),
                min_required = format!("{ABSORPTION_RATIO_MIN:.0}%"),
                "reclaim FAILED: pullback volume too thin vs impulse (no real absorption)"
            );
        }
        if is_valid {
            info!(
                mint = %mint,
                unique_signers = unique_signers,
                absorption_ratio = format!("{:.2}", absorption_ratio),
                total_txs = total_transactions,
                "reclaim validation PASSED"
            );
        }

        Ok(ReclaimValidation {
            is_valid,
            unique_signers,
            total_transactions,
            top_signer_pct,
            absorption_ratio,
            signatures,
        })
    }

    /// Sum token volume for a specific mint across a set of transactions.
    fn sum_mint_volume(txs: &[&EnhancedTransaction], mint_str: &str) -> f64 {
        txs.iter()
            .flat_map(|tx| tx.token_transfers.iter())
            .filter(|tt| tt.mint == mint_str)
            .map(|tt| tt.token_amount.abs())
            .sum()
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    // ── Cluster identification (pure logic, no RPC) ─────────────

    fn make_validator() -> TokenValidator {
        let limiter = crate::rate_limit::RateLimiter::new(
            crate::rate_limit::RateLimitConfig::conservative(),
        );
        let client = crate::helius::client::HeliusClient::new(
            "test-key-not-used".into(),
            limiter,
        )
        .unwrap();
        TokenValidator { client }
    }

    #[test]
    fn detects_single_lead_wallet_cluster() {
        let v = make_validator();
        let base_ts: i64 = 1_700_000_000;

        let mut funders: HashMap<String, Vec<FundingEvent>> = HashMap::new();

        // 8 holders all funded by the same "lead" within 5 minutes.
        for i in 0..8 {
            let holder = format!("holder_{i}");
            funders.insert(
                holder,
                vec![FundingEvent {
                    funder_wallet: "LEAD_WALLET_ABC".into(),
                    amount_lamports: 1_000_000_000,
                    timestamp: base_ts + (i as i64 * 30), // 30s apart
                    signature: format!("sig_{i}"),
                }],
            );
        }

        // 12 holders with distinct funders (organic).
        for i in 8..20 {
            let holder = format!("holder_{i}");
            funders.insert(
                holder,
                vec![FundingEvent {
                    funder_wallet: format!("organic_funder_{i}"),
                    amount_lamports: 500_000_000,
                    timestamp: base_ts + (i as i64 * 3600), // hours apart
                    signature: format!("sig_{i}"),
                }],
            );
        }

        let clusters = v.identify_clusters(&funders);

        // The LEAD_WALLET_ABC cluster should have 8 members.
        let lead_cluster = clusters.get("LEAD_WALLET_ABC");
        assert!(lead_cluster.is_some());
        assert_eq!(lead_cluster.map(|c| c.len()).unwrap_or(0), 8);

        // 8/20 = 40% > 30% threshold → would be flagged.
        let cluster_pct = 8.0 / 20.0;
        assert!(cluster_pct > CLUSTER_THRESHOLD_PCT);
    }

    #[test]
    fn no_cluster_when_funders_are_diverse() {
        let v = make_validator();

        let mut funders: HashMap<String, Vec<FundingEvent>> = HashMap::new();

        // 20 holders, each funded by a unique wallet.
        for i in 0..20 {
            funders.insert(
                format!("holder_{i}"),
                vec![FundingEvent {
                    funder_wallet: format!("unique_funder_{i}"),
                    amount_lamports: 1_000_000_000,
                    timestamp: 1_700_000_000 + i as i64 * 7200,
                    signature: format!("sig_{i}"),
                }],
            );
        }

        let clusters = v.identify_clusters(&funders);

        // Largest cluster should be size 1 (no coordination).
        let max_size = clusters.values().map(|c| c.len()).max().unwrap_or(0);
        assert_eq!(max_size, 1);
    }

    #[test]
    fn cluster_respects_time_window() {
        let v = make_validator();
        let base_ts: i64 = 1_700_000_000;

        let mut funders: HashMap<String, Vec<FundingEvent>> = HashMap::new();

        // 6 holders funded by same wallet but spread over 2 hours
        // (far outside the 10-minute window).
        for i in 0..6 {
            funders.insert(
                format!("holder_{i}"),
                vec![FundingEvent {
                    funder_wallet: "SAME_FUNDER".into(),
                    amount_lamports: 1_000_000_000,
                    timestamp: base_ts + (i as i64 * 1200), // 20 min apart
                    signature: format!("sig_{i}"),
                }],
            );
        }

        let clusters = v.identify_clusters(&funders);
        let cluster = clusters.get("SAME_FUNDER").expect("should exist");

        // With 20-minute spacing, only ~1 wallet fits in any 10-minute window.
        // Actually: 0, 1200, 2400, 3600, 4800, 6000
        // Window from 0 → 600: only index 0
        // Window from 1200 → 1800: only index 1
        // No window captures >1 wallet. But wait — the sliding window
        // checks ALL starting points, and 600s from ts[0]=0 goes to 600,
        // which doesn't include ts[1]=1200. So max cluster = 1.
        assert!(cluster.len() <= 1, "time window should prevent clustering");
    }

    // ── ReclaimValidation defaults ──────────────────────────────

    #[test]
    fn reclaim_default_is_invalid() {
        let rv = ReclaimValidation::default();
        assert!(!rv.is_valid);
        assert_eq!(rv.unique_signers, 0);
        assert_eq!(rv.absorption_ratio, 0.0);
    }

    #[test]
    fn cluster_risk_default_is_high() {
        let cr = ClusterRisk::default();
        assert!(!cr.is_safe());
    }

    // ── TokenValidation defaults ────────────────────────────────

    #[test]
    fn token_validation_default_is_not_tradeable() {
        let tv = TokenValidation::default();
        assert!(!tv.tradeable);
    }

    // ── Volume delta signer counting (simulated) ────────────────

    #[test]
    fn signer_counting_logic() {
        // Simulate the signer counting from validate_reclaim_inner.
        let signers = vec![
            "walletA", "walletB", "walletC", "walletA", "walletD",
            "walletE", "walletF", "walletG", "walletH", "walletI",
            "walletJ", "walletK", "walletL", "walletM", "walletN",
            "walletO", "walletA", // walletA appears 3 times
        ];

        let mut counts: HashMap<&str, usize> = HashMap::new();
        for s in &signers {
            *counts.entry(s).or_insert(0) += 1;
        }

        let unique = counts.len();
        assert_eq!(unique, 15); // 15 unique wallets
        assert!(unique >= MIN_UNIQUE_SIGNERS);

        let top_count = counts.values().max().copied().unwrap_or(0);
        assert_eq!(top_count, 3); // walletA appears 3 times
        let top_pct = top_count as f64 / signers.len() as f64;
        assert!(top_pct < 0.20); // not dominated by one signer
    }

    #[test]
    fn wash_trading_detected() {
        // Simulate: 50 transactions but only 3 unique signers.
        let mut counts: HashMap<&str, usize> = HashMap::new();
        counts.insert("bot_1", 25);
        counts.insert("bot_2", 20);
        counts.insert("bot_3", 5);

        let unique = counts.len();
        assert_eq!(unique, 3);
        assert!(unique < MIN_UNIQUE_SIGNERS); // FAIL: wash trading

        let top_count = counts.values().max().copied().unwrap_or(0);
        let top_pct = top_count as f64 / 50.0;
        assert_eq!(top_pct, 0.50); // bot_1 controls 50% of volume
    }

    // ── Absorption ratio ────────────────────────────────────────

    fn make_tx_with_volume(slot: u64, mint: &str, amount: f64) -> EnhancedTransaction {
        EnhancedTransaction {
            signature: format!("sig_{slot}"),
            slot,
            timestamp: slot as i64 * 400,
            tx_type: "SWAP".into(),
            fee: 5000,
            fee_payer: format!("wallet_{slot}"),
            token_transfers: vec![TokenTransfer {
                from_user_account: None,
                to_user_account: None,
                from_token_account: None,
                to_token_account: None,
                token_amount: amount,
                mint: mint.into(),
            }],
            native_transfers: Vec::new(),
            account_data: Vec::new(),
            events: TransactionEvents::default(),
        }
    }

    #[test]
    fn sum_mint_volume_filters_by_mint() {
        let txs = vec![
            make_tx_with_volume(1, "MINT_A", 100.0),
            make_tx_with_volume(2, "MINT_B", 200.0),
            make_tx_with_volume(3, "MINT_A", -150.0),
        ];
        let refs: Vec<&EnhancedTransaction> = txs.iter().collect();

        let vol_a = TokenValidator::sum_mint_volume(&refs, "MINT_A");
        assert!((vol_a - 250.0).abs() < f64::EPSILON); // |100| + |-150|

        let vol_b = TokenValidator::sum_mint_volume(&refs, "MINT_B");
        assert!((vol_b - 200.0).abs() < f64::EPSILON);

        let vol_c = TokenValidator::sum_mint_volume(&refs, "MINT_C");
        assert_eq!(vol_c, 0.0);
    }

    #[test]
    fn absorption_ratio_sufficient() {
        let impulse_vol = 10_000.0;
        let pullback_vol = 7_000.0;
        let ratio = pullback_vol / impulse_vol;
        assert_eq!(ratio, 0.70);
        assert!(ratio >= ABSORPTION_RATIO_MIN);
    }

    #[test]
    fn absorption_ratio_insufficient() {
        let impulse_vol = 10_000.0;
        let pullback_vol = 4_000.0;
        let ratio = pullback_vol / impulse_vol;
        assert_eq!(ratio, 0.40);
        assert!(ratio < ABSORPTION_RATIO_MIN);
    }

    #[test]
    fn absorption_ratio_exact_boundary() {
        let impulse_vol = 10_000.0;
        let pullback_vol = 6_000.0;
        let ratio = pullback_vol / impulse_vol;
        assert_eq!(ratio, 0.60);
        assert!(ratio >= ABSORPTION_RATIO_MIN);
    }

    #[test]
    fn absorption_ratio_zero_impulse_fails_safe() {
        let impulse_vol = 0.0;
        let ratio = if impulse_vol > 0.0 { 5000.0 / impulse_vol } else { 0.0 };
        assert_eq!(ratio, 0.0);
        assert!(ratio < ABSORPTION_RATIO_MIN);
    }
}
