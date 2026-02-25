// ─────────────────────────────────────────────────────────────────
// bot-core/src/helius/client.rs
// Rate-limited Helius API client.
//
// SAFETY INVARIANT: Every public method returns BotResult. On ANY
// Helius error (network, rate limit, parse), the caller receives
// Err(...) and the calling agent must default to the safe state
// (Cold / DoNotTrade). We NEVER silently swallow errors.
// ─────────────────────────────────────────────────────────────────

use std::sync::Arc;
use reqwest::Client;
use solana_sdk::pubkey::Pubkey;
use tokio::time::Duration;
use tracing::{debug, error, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::rate_limit::RateLimiter;

use super::types::{
    EnhancedTransaction, FundingEvent, LargestAccountEntry,
    LargestAccountsResponse, ParsedMintInfo, ResolvedHolder,
};

/// Maximum time we'll wait for a rate-limit token before aborting.
const RL_MAX_WAIT: Duration = Duration::from_secs(5);

/// Maximum time for a single HTTP request to Helius.
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

/// Helius API client with built-in rate limiting.
///
/// Clone-cheap: inner state is all `Arc`.
#[derive(Clone, Debug)]
pub struct HeliusClient {
    http: Client,
    rpc_url: String,
    api_base: String,
    api_key: String,
    redacted_key: String,
    limiter: RateLimiter,
}

impl HeliusClient {
    pub fn new(
        api_key: String,
        limiter: RateLimiter,
    ) -> BotResult<Self> {
        let http = Client::builder()
            .timeout(HTTP_TIMEOUT)
            .pool_max_idle_per_host(4)
            .build()
            .map_err(|e| BotError::Config(format!("http client build failed: {e}")))?;

        let rpc_url = format!("https://mainnet.helius-rpc.com/?api-key={api_key}");
        let api_base = "https://api.helius.xyz/v0".to_string();
        let redacted_key = if api_key.len() > 6 {
            format!("{}…{}", &api_key[..3], &api_key[api_key.len() - 3..])
        } else {
            "***".to_string()
        };

        Ok(Self {
            http,
            rpc_url,
            api_base,
            api_key,
            redacted_key,
            limiter,
        })
    }

    // ─────────────────────────────────────────────────────────────
    // Enhanced Transaction History
    // ─────────────────────────────────────────────────────────────

    /// Fetch the last `count` parsed transactions for a given address.
    ///
    /// Uses the Helius Enhanced Transactions API:
    ///   GET /v0/addresses/{address}/transactions?api-key=...&limit=N
    #[instrument(skip(self), fields(address = %address, count))]
    pub async fn get_parsed_transactions(
        &self,
        address: &Pubkey,
        count: usize,
    ) -> BotResult<Vec<EnhancedTransaction>> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let url = format!(
            "{}/addresses/{}/transactions?api-key={}&limit={}",
            self.api_base,
            address,
            self.api_key,
            count,
        );

        debug!(
            address = %address,
            count = count,
            key = %self.redacted_key,
            "helius: fetching parsed transactions"
        );

        let resp = self.http.get(&url).send().await.map_err(|e| {
            error!(error = %e, "helius: parsed tx request failed");
            BotError::HeliusDas(format!("parsed tx fetch failed: {e}"))
        })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp
                .text()
                .await
                .unwrap_or_else(|_| "<unreadable>".into());
            error!(status = %status, body = %body, "helius: parsed tx non-200");
            return Err(BotError::HeliusDas(format!(
                "parsed tx returned {status}: {body}"
            )));
        }

        let txs: Vec<EnhancedTransaction> = resp.json().await.map_err(|e| {
            error!(error = %e, "helius: parsed tx deserialize failed");
            BotError::Serialization(format!("parsed tx json: {e}"))
        })?;

        debug!(count = txs.len(), "helius: parsed transactions received");
        Ok(txs)
    }

    // ─────────────────────────────────────────────────────────────
    // Largest Token Holders
    // ─────────────────────────────────────────────────────────────

    /// Fetch the top `count` largest token accounts for a mint.
    ///
    /// Uses the standard RPC `getTokenLargestAccounts` via Helius.
    #[instrument(skip(self), fields(mint = %mint, count))]
    pub async fn get_largest_holders(
        &self,
        mint: &Pubkey,
        count: usize,
    ) -> BotResult<Vec<LargestAccountEntry>> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenLargestAccounts",
            "params": [mint.to_string()]
        });

        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "helius: largest holders request failed");
                BotError::RpcRequest(format!("getTokenLargestAccounts: {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body_text = resp
                .text()
                .await
                .unwrap_or_else(|_| "<unreadable>".into());
            return Err(BotError::RpcRequest(format!(
                "getTokenLargestAccounts {status}: {body_text}"
            )));
        }

        #[derive(Deserialize)]
        struct RpcResp {
            result: Option<LargestAccountsResponse>,
            error: Option<serde_json::Value>,
        }
        use serde::Deserialize;

        let rpc_resp: RpcResp = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("largest holders json: {e}"))
        })?;

        if let Some(err) = rpc_resp.error {
            return Err(BotError::RpcRequest(format!(
                "getTokenLargestAccounts RPC error: {err}"
            )));
        }

        let entries = rpc_resp
            .result
            .map(|r| r.value)
            .unwrap_or_default();

        // The RPC returns up to 20 by default; truncate if caller wants fewer.
        let truncated: Vec<_> = entries.into_iter().take(count).collect();

        debug!(holders = truncated.len(), "helius: largest holders received");
        Ok(truncated)
    }

    // ─────────────────────────────────────────────────────────────
    // ATA → Owner resolution
    // ─────────────────────────────────────────────────────────────

    /// Resolve a token account (ATA) to its owner wallet via `getAccountInfo`.
    #[instrument(skip(self), fields(token_account = %token_account))]
    pub async fn resolve_ata_owner(
        &self,
        token_account: &str,
    ) -> BotResult<String> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [
                token_account,
                { "encoding": "jsonParsed" }
            ]
        });

        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| BotError::RpcRequest(format!("getAccountInfo: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_else(|_| "<unreadable>".into());
            return Err(BotError::RpcRequest(format!(
                "getAccountInfo(ata) {status}: {body}"
            )));
        }

        let raw: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| BotError::Serialization(format!("ata owner json: {e}")))?;

        // Navigate: result.value.data.parsed.info.owner
        let owner = raw
            .get("result")
            .and_then(|r| r.get("value"))
            .and_then(|v| v.get("data"))
            .and_then(|d| d.get("parsed"))
            .and_then(|p| p.get("info"))
            .and_then(|i| i.get("owner"))
            .and_then(|o| o.as_str())
            .map(String::from)
            .ok_or_else(|| {
                BotError::AccountDeserialize {
                    pubkey: token_account.to_string(),
                    reason: "could not extract owner from jsonParsed".into(),
                }
            })?;

        Ok(owner)
    }

    // ─────────────────────────────────────────────────────────────
    // Wallet Funding History (for cluster detection)
    // ─────────────────────────────────────────────────────────────

    /// Get the earliest SOL transfers INTO a wallet to determine its funder.
    ///
    /// Fetches the first `limit` transactions for the wallet and extracts
    /// inbound native (SOL) transfers.
    #[instrument(skip(self), fields(wallet = %wallet))]
    pub async fn get_funding_history(
        &self,
        wallet: &str,
        limit: usize,
    ) -> BotResult<Vec<FundingEvent>> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let url = format!(
            "{}/addresses/{}/transactions?api-key={}&limit={}&sort-order=asc",
            self.api_base,
            wallet,
            self.api_key,
            limit,
        );

        debug!(
            wallet = %wallet,
            limit = limit,
            key = %self.redacted_key,
            "helius: fetching funding history"
        );

        let resp = self.http.get(&url).send().await.map_err(|e| {
            BotError::HeliusDas(format!("funding history fetch: {e}"))
        })?;

        if !resp.status().is_success() {
            let status = resp.status();
            return Err(BotError::HeliusDas(format!(
                "funding history {status}"
            )));
        }

        let txs: Vec<EnhancedTransaction> = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("funding history json: {e}"))
        })?;

        let mut events = Vec::new();
        for tx in &txs {
            for nt in &tx.native_transfers {
                // Only inbound SOL to this wallet.
                if nt.to_user_account == wallet && nt.amount > 0 {
                    events.push(FundingEvent {
                        funder_wallet: nt.from_user_account.clone(),
                        amount_lamports: nt.amount,
                        timestamp: tx.timestamp,
                        signature: tx.signature.clone(),
                    });
                }
            }
        }

        debug!(
            wallet = %wallet,
            funding_events = events.len(),
            "helius: funding history resolved"
        );
        Ok(events)
    }

    // ─────────────────────────────────────────────────────────────
    // Transaction signatures for a mint (for volume uniqueness)
    // ─────────────────────────────────────────────────────────────

    /// Fetch recent signatures for a mint address within a slot range.
    #[instrument(skip(self), fields(mint = %mint))]
    pub async fn get_signatures_for_mint(
        &self,
        mint: &Pubkey,
        limit: usize,
    ) -> BotResult<Vec<EnhancedTransaction>> {
        // Reuse parsed transactions — they include signatures + slot data.
        self.get_parsed_transactions(mint, limit).await
    }

    // ─────────────────────────────────────────────────────────────
    // Parsed Mint Info (for structural validation)
    // ─────────────────────────────────────────────────────────────

    /// Query the SPL Token program for a mint's parsed account data.
    ///
    /// Returns authority status, total supply, and decimals — the
    /// fields needed by `StructuralValidator` to enforce revocation
    /// and compute holder concentration.
    #[instrument(skip(self), fields(mint = %mint))]
    pub async fn get_mint_info(
        &self,
        mint: &Pubkey,
    ) -> BotResult<ParsedMintInfo> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [
                mint.to_string(),
                { "encoding": "jsonParsed" }
            ]
        });

        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "helius: mint info request failed");
                BotError::RpcRequest(format!("getAccountInfo(mint): {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_else(|_| "<unreadable>".into());
            return Err(BotError::RpcRequest(format!(
                "getAccountInfo(mint) {status}: {body}"
            )));
        }

        let raw: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("mint info json: {e}"))
        })?;

        let info = raw
            .get("result")
            .and_then(|r| r.get("value"))
            .and_then(|v| v.get("data"))
            .and_then(|d| d.get("parsed"))
            .and_then(|p| p.get("info"))
            .ok_or_else(|| BotError::AccountDeserialize {
                pubkey: mint.to_string(),
                reason: "could not extract parsed mint info from jsonParsed response".into(),
            })?;

        let mint_authority = info
            .get("mintAuthority")
            .and_then(|v| v.as_str())
            .map(String::from);

        let freeze_authority = info
            .get("freezeAuthority")
            .and_then(|v| v.as_str())
            .map(String::from);

        let supply = info
            .get("supply")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| BotError::AccountDeserialize {
                pubkey: mint.to_string(),
                reason: "supply field missing or unparseable in mint info".into(),
            })?;

        let decimals = info
            .get("decimals")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| BotError::AccountDeserialize {
                pubkey: mint.to_string(),
                reason: "decimals field missing in mint info".into(),
            })? as u8;

        debug!(
            mint = %mint,
            has_mint_auth = mint_authority.is_some(),
            has_freeze_auth = freeze_authority.is_some(),
            supply = supply,
            decimals = decimals,
            "helius: mint info resolved"
        );

        Ok(ParsedMintInfo {
            mint_authority,
            freeze_authority,
            supply,
            decimals,
        })
    }

    // ─────────────────────────────────────────────────────────────
    // Raw Account Data (for zero-copy deserialization)
    // ─────────────────────────────────────────────────────────────

    /// Fetch raw account data bytes for zero-copy deserialization
    /// via bytemuck. Returns the decoded binary payload from a
    /// `getAccountInfo` call with `base64` encoding.
    #[instrument(skip(self), fields(pubkey = %pubkey))]
    pub async fn get_account_data_raw(
        &self,
        pubkey: &Pubkey,
    ) -> BotResult<Vec<u8>> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [
                pubkey.to_string(),
                { "encoding": "base64" }
            ]
        });

        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "helius: raw account data request failed");
                BotError::RpcRequest(format!("getAccountInfo(raw): {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_else(|_| "<unreadable>".into());
            return Err(BotError::RpcRequest(format!(
                "getAccountInfo(raw) {status}: {body}"
            )));
        }

        let raw: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("account data json: {e}"))
        })?;

        let data_arr = raw
            .get("result")
            .and_then(|r| r.get("value"))
            .and_then(|v| v.get("data"))
            .and_then(|d| d.as_array())
            .ok_or_else(|| BotError::AccountDeserialize {
                pubkey: pubkey.to_string(),
                reason: "missing or null data array in getAccountInfo response".into(),
            })?;

        let b64_str = data_arr
            .first()
            .and_then(|v| v.as_str())
            .ok_or_else(|| BotError::AccountDeserialize {
                pubkey: pubkey.to_string(),
                reason: "data[0] is not a base64 string".into(),
            })?;

        use base64::Engine;
        base64::engine::general_purpose::STANDARD
            .decode(b64_str)
            .map_err(|e| BotError::AccountDeserialize {
                pubkey: pubkey.to_string(),
                reason: format!("base64 decode failed: {e}"),
            })
    }

    // ─────────────────────────────────────────────────────────────
    // Token Account Balance (for vault reserve queries)
    // ─────────────────────────────────────────────────────────────

    /// Fetch the raw token balance (in smallest units) for an SPL
    /// token account. Used to read Raydium vault reserves.
    #[instrument(skip(self), fields(account = %token_account))]
    pub async fn get_token_account_balance(
        &self,
        token_account: &Pubkey,
    ) -> BotResult<u64> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [token_account.to_string()]
        });

        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "helius: token account balance request failed");
                BotError::RpcRequest(format!("getTokenAccountBalance: {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body_text = resp.text().await.unwrap_or_else(|_| "<unreadable>".into());
            return Err(BotError::RpcRequest(format!(
                "getTokenAccountBalance {status}: {body_text}"
            )));
        }

        let raw: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("token balance json: {e}"))
        })?;

        let amount_str = raw
            .get("result")
            .and_then(|r| r.get("value"))
            .and_then(|v| v.get("amount"))
            .and_then(|a| a.as_str())
            .ok_or_else(|| BotError::AccountDeserialize {
                pubkey: token_account.to_string(),
                reason: "missing amount in getTokenAccountBalance response".into(),
            })?;

        amount_str.parse::<u64>().map_err(|e| BotError::AccountDeserialize {
            pubkey: token_account.to_string(),
            reason: format!("failed to parse token balance '{}': {}", amount_str, e),
        })
    }

    // ─────────────────────────────────────────────────────────────
    // Native SOL Balance (wallet pre-flight check)
    // ─────────────────────────────────────────────────────────────

    /// Fetch the native SOL balance (in lamports) for a wallet.
    /// Used by the execution agent to verify funds before trading.
    #[instrument(skip(self), fields(wallet = %wallet))]
    pub async fn get_sol_balance(
        &self,
        wallet: &Pubkey,
    ) -> BotResult<u64> {
        self.limiter.acquire(RL_MAX_WAIT).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getBalance",
            "params": [wallet.to_string()]
        });

        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "helius: getBalance request failed");
                BotError::RpcRequest(format!("getBalance: {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body_text = resp.text().await.unwrap_or_else(|_| "<unreadable>".into());
            return Err(BotError::RpcRequest(format!(
                "getBalance {status}: {body_text}"
            )));
        }

        let raw: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("balance json: {e}"))
        })?;

        raw.get("result")
            .and_then(|r| r.get("value"))
            .and_then(|v| v.as_u64())
            .ok_or_else(|| BotError::RpcRequest(
                "missing value in getBalance response".into(),
            ))
    }

    /// Public accessor for the RPC URL (needed by execution agent for
    /// transaction submission).
    pub fn rpc_url(&self) -> &str {
        &self.rpc_url
    }
}
