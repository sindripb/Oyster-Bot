// ─────────────────────────────────────────────────────────────────
// bot-core/src/helius/types.rs
// Typed Helius API response structs.
//
// These mirror the Helius Enhanced API / DAS responses we actually
// consume. Only the fields we use are deserialized — Helius returns
// much more, but serde(deny_unknown_fields) is NOT set so forward
// compat is maintained.
// ─────────────────────────────────────────────────────────────────

use serde::{Deserialize, Serialize};

// ═══════════════════════════════════════════════════════════════════
// Webhook: Mint transaction events
// ═══════════════════════════════════════════════════════════════════

/// Top-level webhook payload pushed by Helius on Mint-type events.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookMintEvent {
    /// On-chain signature of the transaction.
    pub signature: String,
    /// Slot this transaction was confirmed in.
    pub slot: u64,
    /// Unix timestamp (seconds).
    pub timestamp: i64,
    /// Parsed transaction type from Helius.
    #[serde(rename = "type")]
    pub event_type: String,
    /// Token transfers extracted by Helius parser.
    #[serde(default)]
    pub token_transfers: Vec<TokenTransfer>,
    /// Native SOL transfers.
    #[serde(default)]
    pub native_transfers: Vec<NativeTransfer>,
    /// Account keys involved.
    #[serde(default)]
    pub account_data: Vec<AccountEntry>,
    /// Fee paid in lamports.
    #[serde(default)]
    pub fee: u64,
    /// Description string from Helius parser.
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenTransfer {
    pub from_user_account: Option<String>,
    pub to_user_account: Option<String>,
    pub from_token_account: Option<String>,
    pub to_token_account: Option<String>,
    pub token_amount: f64,
    pub mint: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTransfer {
    pub from_user_account: String,
    pub to_user_account: String,
    pub amount: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountEntry {
    pub account: String,
    #[serde(default)]
    pub native_balance_change: i64,
    #[serde(default)]
    pub token_balance_changes: Vec<TokenBalanceChange>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenBalanceChange {
    pub mint: String,
    pub raw_token_amount: RawTokenAmount,
    pub user_account: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RawTokenAmount {
    pub token_amount: String,
    pub decimals: u8,
}

// ═══════════════════════════════════════════════════════════════════
// Enhanced Transaction History (getSignaturesForAddress + parsed)
// ═══════════════════════════════════════════════════════════════════

/// A single parsed transaction from Helius Enhanced Transaction API.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnhancedTransaction {
    pub signature: String,
    pub slot: u64,
    pub timestamp: i64,
    #[serde(rename = "type")]
    pub tx_type: String,
    pub fee: u64,
    pub fee_payer: String,
    #[serde(default)]
    pub token_transfers: Vec<TokenTransfer>,
    #[serde(default)]
    pub native_transfers: Vec<NativeTransfer>,
    #[serde(default)]
    pub account_data: Vec<AccountEntry>,
    /// Helius-specific: swap data if this was a DEX trade.
    #[serde(default)]
    pub events: TransactionEvents,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransactionEvents {
    #[serde(default)]
    pub swap: Option<SwapEvent>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SwapEvent {
    pub native_input: Option<SwapNativeLeg>,
    pub native_output: Option<SwapNativeLeg>,
    #[serde(default)]
    pub token_inputs: Vec<SwapTokenLeg>,
    #[serde(default)]
    pub token_outputs: Vec<SwapTokenLeg>,
    #[serde(default)]
    pub native_fees: Vec<SwapNativeLeg>,
    #[serde(default)]
    pub token_fees: Vec<SwapTokenLeg>,
    #[serde(default)]
    pub inner_swaps: Option<Vec<InnerSwap>>,
}

/// Native SOL leg of a swap (amount is a lamport string from Helius).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SwapNativeLeg {
    pub account: String,
    #[serde(deserialize_with = "deserialize_string_or_f64")]
    pub amount: f64,
}

/// Token leg of a swap (Helius Enhanced Transaction format).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SwapTokenLeg {
    pub user_account: String,
    pub token_account: String,
    pub raw_token_amount: RawTokenAmount,
    pub mint: String,
}

impl SwapTokenLeg {
    pub fn amount(&self) -> f64 {
        self.raw_token_amount
            .token_amount
            .parse::<f64>()
            .unwrap_or(0.0)
    }
}

/// Inner swap steps use a different token leg schema from the top-level
/// swap event — they follow the TokenTransfer format rather than the
/// SwapTokenLeg format. We deserialize as opaque JSON since this data
/// is not consumed by the regime filter or any other agent.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InnerSwap {
    #[serde(default)]
    pub program_id: String,
    #[serde(default)]
    pub token_inputs: Vec<serde_json::Value>,
    #[serde(default)]
    pub token_outputs: Vec<serde_json::Value>,
    #[serde(default)]
    pub native_input: Option<serde_json::Value>,
    #[serde(default)]
    pub native_output: Option<serde_json::Value>,
}

fn deserialize_string_or_f64<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de;

    struct StringOrF64;

    impl<'de> de::Visitor<'de> for StringOrF64 {
        type Value = f64;

        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a number or numeric string")
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<f64, E> {
            Ok(v)
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<f64, E> {
            Ok(v as f64)
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<f64, E> {
            Ok(v as f64)
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<f64, E> {
            v.parse::<f64>().map_err(de::Error::custom)
        }
    }

    deserializer.deserialize_any(StringOrF64)
}

// ═══════════════════════════════════════════════════════════════════
// DAS: getTokenLargestAccounts / holder analysis
// ═══════════════════════════════════════════════════════════════════

/// Response from `getTokenLargestAccounts` RPC method.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LargestAccountsResponse {
    pub value: Vec<LargestAccountEntry>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LargestAccountEntry {
    /// The token account address (ATA).
    pub address: String,
    /// Token balance as a string (raw amount).
    pub amount: String,
    /// Decimals for this mint.
    pub decimals: u8,
    /// Human-readable UI amount.
    pub ui_amount: Option<f64>,
    /// Same as ui_amount but as String.
    pub ui_amount_string: Option<String>,
}

/// Resolved holder info: wallet address + balance.
/// We derive this by resolving the ATA → owner wallet.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedHolder {
    /// The owner wallet (not the ATA).
    pub wallet: String,
    /// The ATA address.
    pub token_account: String,
    /// Raw balance.
    pub balance_raw: u64,
    pub decimals: u8,
    /// Percentage of total supply held.
    pub supply_pct: f64,
}

// ═══════════════════════════════════════════════════════════════════
// Funding analysis: SOL transfer history for a wallet
// ═══════════════════════════════════════════════════════════════════

/// Minimal struct for tracking how a wallet was initially funded.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingEvent {
    /// The wallet that sent SOL to this holder.
    pub funder_wallet: String,
    /// Amount in lamports.
    pub amount_lamports: u64,
    /// Unix timestamp of the funding transaction.
    pub timestamp: i64,
    /// Signature for audit trail.
    pub signature: String,
}

// ═══════════════════════════════════════════════════════════════════
// Price snapshot for impulse / reclaim calculation
// ═══════════════════════════════════════════════════════════════════

/// A price point extracted from a swap transaction.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct TxPricePoint {
    pub slot: u64,
    pub timestamp: i64,
    pub signature_hash: u64, // xxhash of signature for dedup
    /// Price in quote/base terms (e.g., SOL per token).
    pub price: f64,
    /// Volume in base token units.
    pub volume_base: f64,
    /// `true` = buy (token acquired), `false` = sell.
    pub is_buy: bool,
}

// ═══════════════════════════════════════════════════════════════════
// Parsed SPL Token Mint Info (for structural validation)
// ═══════════════════════════════════════════════════════════════════

/// Parsed mint account data returned by `getAccountInfo` with
/// `jsonParsed` encoding. Used by `StructuralValidator` to enforce
/// authority revocation and compute holder supply percentages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParsedMintInfo {
    /// Mint authority — `Some` means NOT revoked (can inflate supply).
    pub mint_authority: Option<String>,
    /// Freeze authority — `Some` means NOT revoked (can freeze accounts).
    pub freeze_authority: Option<String>,
    /// Total token supply in raw (non-decimal-adjusted) units.
    pub supply: u64,
    /// Number of decimals for this token.
    pub decimals: u8,
}
