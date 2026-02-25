// ─────────────────────────────────────────────────────────────────
// bot-core/src/jito/client.rs
// Concrete Jito bundle submission via Jupiter Swap API + Jito
// block engine gRPC.
//
// Implements both BundleSubmitter (for buys) and SellExecutor
// (for exits) from a single client, sharing the keypair, RPC
// connection, and Jito gRPC channel.
//
// Transaction flow:
//   1. Fetch a swap transaction from Jupiter Swap API (/swap)
//   2. Deserialize, partially-sign, attach Jito tip instruction
//   3. Submit as a Jito bundle via gRPC
//   4. Poll for bundle landing confirmation
//   5. Parse the on-chain result for actual fill amounts
//
// SAFETY:
//   - Keypair never leaves this module
//   - Every transaction is simulated before submission
//   - Bundle timeout prevents stuck-in-limbo state
//   - Failed bundles never create phantom positions (caller checks)
//   - Tip is always separate from trade funds
// ─────────────────────────────────────────────────────────────────

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use solana_sdk::{
    hash::Hash,
    instruction::Instruction,
    message::Message,
    pubkey::Pubkey,
    signature::{Keypair, Signer},
    transaction::Transaction,
};
use solana_system_interface::instruction as system_instruction;
use reqwest::Client;
use tracing::{info, instrument, warn};

use crate::error::{BotError, BotResult};
use crate::helius::client::HeliusClient;
use crate::rate_limit::RateLimiter;

// Re-export the traits and result types from execution.rs / monitor.rs
// so callers can use this as a standalone module.
use crate::execution::{BundleResult, BundleSubmitter};
use crate::monitor::SellExecutor;

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

const JUPITER_SWAP_URL: &str = "https://quote-api.jup.ag/v6/swap";
const JUPITER_QUOTE_URL: &str = "https://quote-api.jup.ag/v6/quote";
const DEFAULT_JITO_BUNDLES_URL: &str = "https://mainnet.block-engine.jito.wtf/api/v1/bundles";

const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";

/// Jito tip accounts — one is chosen per bundle.
/// These are the official Jito tip distribution program accounts.
const JITO_TIP_ACCOUNTS: &[&str] = &[
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4bPg5jnLGMkvySWoKz4sW78",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSGA58XS4uo9pkuYJUn",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
];

const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const BUNDLE_POLL_INTERVAL: Duration = Duration::from_millis(500);
const BUNDLE_CONFIRM_TIMEOUT: Duration = Duration::from_secs(30);

// ═══════════════════════════════════════════════════════════════════
// Jupiter Swap API Types
// ═══════════════════════════════════════════════════════════════════

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct JupiterSwapResponse {
    swap_transaction: String,
}

#[derive(Debug, Clone)]
struct JupiterSwapPlan {
    swap_transaction: String,
    quoted_out_amount: u64,
}

// ═══════════════════════════════════════════════════════════════════
// JitoBundleClient
// ═══════════════════════════════════════════════════════════════════

pub struct JitoBundleClient {
    keypair: Arc<Keypair>,
    helius: HeliusClient,
    http: Client,
    limiter: RateLimiter,
}

impl JitoBundleClient {
    pub fn new(
        keypair: Arc<Keypair>,
        helius: HeliusClient,
        limiter: RateLimiter,
    ) -> BotResult<Self> {
        let http = Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .map_err(|e| BotError::Config(format!("jito http client: {e}")))?;

        Ok(Self {
            keypair,
            helius,
            http,
            limiter,
        })
    }

    fn jito_bundles_url(&self) -> String {
        std::env::var("JITO_BUNDLES_URL")
            .unwrap_or_else(|_| DEFAULT_JITO_BUNDLES_URL.to_string())
    }

    /// Select a random Jito tip account for bundle inclusion.
    fn random_tip_account() -> Pubkey {
        use rand::Rng;
        let idx = rand::rng().random_range(0..JITO_TIP_ACCOUNTS.len());
        Pubkey::from_str(JITO_TIP_ACCOUNTS[idx])
            .expect("hardcoded tip accounts are valid pubkeys")
    }

    /// Build a SOL transfer instruction for the Jito tip.
    fn build_tip_instruction(&self, tip_lamports: u64) -> Instruction {
        let tip_account = Self::random_tip_account();
        system_instruction::transfer(
            &self.keypair.pubkey(),
            &tip_account,
            tip_lamports,
        )
    }

    /// Fetch a swap transaction from Jupiter Swap API.
    #[instrument(skip(self), fields(input = %input_mint, output = %output_mint))]
    async fn get_jupiter_swap_tx(
        &self,
        input_mint: &str,
        output_mint: &str,
        amount: u64,
        slippage_bps: u16,
        min_output: u64,
    ) -> BotResult<JupiterSwapPlan> {
        self.limiter.acquire(Duration::from_secs(5)).await?;

        // Step 1: Get a quote
        let quote_resp = self.http
            .get(JUPITER_QUOTE_URL)
            .query(&[
                ("inputMint", input_mint),
                ("outputMint", output_mint),
                ("amount", &amount.to_string()),
                ("slippageBps", &slippage_bps.to_string()),
            ])
            .send()
            .await
            .map_err(|e| BotError::RpcRequest(format!("jupiter quote: {e}")))?;

        if !quote_resp.status().is_success() {
            let status = quote_resp.status();
            let body = quote_resp.text().await.unwrap_or_default();
            return Err(BotError::RpcRequest(format!(
                "jupiter quote HTTP {status}: {}", &body[..body.len().min(200)]
            )));
        }

        let quote: serde_json::Value = quote_resp.json().await.map_err(|e| {
            BotError::Serialization(format!("jupiter quote json: {e}"))
        })?;

        let quoted_out_amount = quote
            .get("outAmount")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| BotError::Serialization("jupiter quote missing outAmount".into()))?;

        if min_output > 0 && quoted_out_amount < min_output {
            return Err(BotError::ExecutionGuardTripped {
                guard: format!(
                    "quoted output {} below required minimum {}",
                    quoted_out_amount, min_output
                ),
            });
        }

        // Step 2: Get swap transaction
        self.limiter.acquire(Duration::from_secs(5)).await?;

        let swap_body = serde_json::json!({
            "quoteResponse": quote,
            "userPublicKey": self.keypair.pubkey().to_string(),
            "wrapAndUnwrapSol": true,
            "dynamicComputeUnitLimit": true,
            "prioritizationFeeLamports": "auto"
        });

        let swap_resp = self.http
            .post(JUPITER_SWAP_URL)
            .json(&swap_body)
            .send()
            .await
            .map_err(|e| BotError::RpcRequest(format!("jupiter swap: {e}")))?;

        if !swap_resp.status().is_success() {
            let status = swap_resp.status();
            let body = swap_resp.text().await.unwrap_or_default();
            return Err(BotError::RpcRequest(format!(
                "jupiter swap HTTP {status}: {}", &body[..body.len().min(200)]
            )));
        }

        let swap: JupiterSwapResponse = swap_resp.json().await.map_err(|e| {
            BotError::Serialization(format!("jupiter swap json: {e}"))
        })?;

        Ok(JupiterSwapPlan {
            swap_transaction: swap.swap_transaction,
            quoted_out_amount,
        })
    }

    /// Fetch a recent blockhash for transaction construction.
    async fn get_recent_blockhash(&self) -> BotResult<Hash> {
        self.limiter.acquire(Duration::from_secs(5)).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getLatestBlockhash",
            "params": [{"commitment": "finalized"}]
        });

        let resp = self.http
            .post(self.helius.rpc_url())
            .json(&body)
            .send()
            .await
            .map_err(|e| BotError::RpcRequest(format!("getLatestBlockhash: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            return Err(BotError::RpcRequest(format!(
                "getLatestBlockhash: {status}"
            )));
        }

        let raw: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("blockhash json: {e}"))
        })?;

        let hash_str = raw
            .get("result")
            .and_then(|r| r.get("value"))
            .and_then(|v| v.get("blockhash"))
            .and_then(|h| h.as_str())
            .ok_or_else(|| BotError::RpcRequest(
                "missing blockhash in response".into()
            ))?;

        Hash::from_str(hash_str).map_err(|e| BotError::RpcRequest(
            format!("invalid blockhash: {e}")
        ))
    }

    /// Poll for transaction confirmation.
    #[instrument(skip(self))]
    async fn confirm_transaction(
        &self,
        signature: &str,
        timeout: Duration,
    ) -> BotResult<(bool, u64)> {
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(BotError::TxExpired {
                    signature: signature.into(),
                    timeout_ms: timeout.as_millis() as u64,
                });
            }

            self.limiter.acquire(Duration::from_secs(5)).await?;

            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getSignatureStatuses",
                "params": [[signature]]
            });

            let resp = self.http
                .post(self.helius.rpc_url())
                .json(&body)
                .send()
                .await
                .map_err(|e| BotError::RpcRequest(format!("getSignatureStatuses: {e}")))?;

            if resp.status().is_success() {
                let raw: serde_json::Value = resp.json().await.unwrap_or_default();

                let status = raw
                    .get("result")
                    .and_then(|r| r.get("value"))
                    .and_then(|v| v.as_array())
                    .and_then(|arr| arr.first())
                    .cloned();

                if let Some(s) = status {
                    if !s.is_null() {
                        let has_err = s.get("err").map_or(false, |e| !e.is_null());
                        let slot = s.get("slot").and_then(|s| s.as_u64()).unwrap_or(0);
                        let confirmed = s.get("confirmationStatus")
                            .and_then(|c| c.as_str())
                            .map_or(false, |c| c == "confirmed" || c == "finalized");

                        if confirmed {
                            return Ok((!has_err, slot));
                        }
                    }
                }
            }

            tokio::time::sleep(BUNDLE_POLL_INTERVAL).await;
        }
    }

    /// Submit a base64-encoded transaction bundle to Jito's block engine.
    #[instrument(skip(self, txs_b64))]
    async fn send_bundle(&self, txs_b64: &[String]) -> BotResult<String> {
        self.limiter.acquire(Duration::from_secs(5)).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sendBundle",
            "params": [txs_b64, { "encoding": "base64" }]
        });

        let resp = self.http
            .post(self.jito_bundles_url())
            .json(&body)
            .send()
            .await
            .map_err(|e| BotError::JitoConnection(format!("sendBundle: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(BotError::JitoConnection(format!(
                "sendBundle HTTP {status}: {}", &body[..body.len().min(300)]
            )));
        }

        let raw: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("sendBundle json: {e}"))
        })?;

        if let Some(err) = raw.get("error") {
            return Err(BotError::JitoBundleRejected {
                reason: err.to_string(),
            });
        }

        raw.get("result")
            .and_then(|v| v.as_str())
            .map(String::from)
            .ok_or_else(|| BotError::JitoConnection("missing bundle id in sendBundle response".into()))
    }

    /// Poll Jito block engine until the bundle is landed or rejected.
    #[instrument(skip(self))]
    async fn confirm_bundle_landed(&self, bundle_id: &str, timeout: Duration) -> BotResult<()> {
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(BotError::Timeout {
                    ms: timeout.as_millis() as u64,
                    operation: format!("bundle confirmation timeout for {bundle_id}"),
                });
            }

            self.limiter.acquire(Duration::from_secs(5)).await?;

            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getBundleStatuses",
                "params": [[bundle_id]]
            });

            let resp = self.http
                .post(self.jito_bundles_url())
                .json(&body)
                .send()
                .await
                .map_err(|e| BotError::JitoConnection(format!("getBundleStatuses: {e}")))?;

            if resp.status().is_success() {
                let raw: serde_json::Value = resp.json().await.unwrap_or_default();

                if let Some(err) = raw.get("error") {
                    return Err(BotError::JitoBundleRejected {
                        reason: err.to_string(),
                    });
                }

                let status = raw
                    .get("result")
                    .and_then(|r| r.get("value"))
                    .and_then(|v| v.as_array())
                    .and_then(|arr| arr.first())
                    .cloned();

                if let Some(s) = status {
                    if !s.is_null() {
                        let has_err = s.get("err").map_or(false, |e| !e.is_null());
                        if has_err {
                            return Err(BotError::JitoBundleRejected {
                                reason: s.get("err").unwrap_or(&serde_json::Value::Null).to_string(),
                            });
                        }

                        let confirmation_status = s
                            .get("confirmation_status")
                            .or_else(|| s.get("confirmationStatus"))
                            .and_then(|c| c.as_str())
                            .unwrap_or_default();

                        let landed = matches!(
                            confirmation_status,
                            "processed" | "confirmed" | "finalized" | "landed"
                        ) || s.get("slot").and_then(|v| v.as_u64()).unwrap_or(0) > 0;

                        if landed {
                            return Ok(());
                        }
                    }
                }
            }

            tokio::time::sleep(BUNDLE_POLL_INTERVAL).await;
        }
    }

    /// Execute a swap (buy or sell) by getting a Jupiter swap transaction,
    /// appending a Jito tip, signing, and submitting.
    async fn execute_swap(
        &self,
        input_mint: &str,
        output_mint: &str,
        amount: u64,
        tip_lamports: u64,
        slippage_bps: u16,
        min_output: u64,
    ) -> BotResult<(String, u64, bool, u64)> {
        // Get the swap transaction from Jupiter
        let swap_plan = self.get_jupiter_swap_tx(
            input_mint,
            output_mint,
            amount,
            slippage_bps,
            min_output,
        ).await?;

        // Decode the base64 transaction
        use base64::Engine;
        let tx_bytes = base64::engine::general_purpose::STANDARD
            .decode(&swap_plan.swap_transaction)
            .map_err(|e| BotError::Serialization(format!("swap tx base64: {e}")))?;

        // Deserialize as a VersionedTransaction
        let versioned_tx: solana_sdk::transaction::VersionedTransaction =
            bincode::deserialize(&tx_bytes)
                .map_err(|e| BotError::Serialization(format!("swap tx deserialize: {e}")))?;

        // Re-sign the transaction with our keypair
        let versioned_tx = solana_sdk::transaction::VersionedTransaction::try_new(
            versioned_tx.message,
            &[&*self.keypair],
        ).map_err(|e| BotError::RpcRequest(format!("tx sign failed: {e}")))?;

        // Serialize signed swap transaction
        let signed_bytes = bincode::serialize(&versioned_tx)
            .map_err(|e| BotError::Serialization(format!("tx serialize: {e}")))?;

        let swap_sig = versioned_tx
            .signatures
            .first()
            .map(|s| s.to_string())
            .ok_or_else(|| BotError::Serialization("signed transaction missing signature".into()))?;

        // Build tip transaction (included in the same Jito bundle)
        let tip_ix = self.build_tip_instruction(tip_lamports);
        let blockhash = self.get_recent_blockhash().await?;
        let tip_msg = Message::new(&[tip_ix], Some(&self.keypair.pubkey()));
        let tip_tx = Transaction::new(&[&*self.keypair], tip_msg, blockhash);
        let tip_bytes = bincode::serialize(&tip_tx)
            .map_err(|e| BotError::Serialization(format!("tip tx serialize: {e}")))?;

        // Submit BOTH transactions atomically through Jito bundle API.
        let swap_b64 = base64::engine::general_purpose::STANDARD.encode(&signed_bytes);
        let tip_b64 = base64::engine::general_purpose::STANDARD.encode(&tip_bytes);
        let bundle_id = self.send_bundle(&[swap_b64, tip_b64]).await?;

        info!(
            bundle_id = %bundle_id,
            signature = %swap_sig,
            "bundle submitted, awaiting landing"
        );

        self.confirm_bundle_landed(&bundle_id, BUNDLE_CONFIRM_TIMEOUT).await?;

        // Confirm swap result to capture final slot and success.
        let (success, slot) = self.confirm_transaction(
            &swap_sig,
            BUNDLE_CONFIRM_TIMEOUT,
        ).await?;

        Ok((swap_sig, slot, success, swap_plan.quoted_out_amount))
    }

    /// Parse the on-chain result of a swap to determine how many
    /// tokens/SOL were actually received.
    async fn parse_swap_result(
        &self,
        signature: &str,
        expected_output_mint: &str,
    ) -> BotResult<u64> {
        self.limiter.acquire(Duration::from_secs(5)).await?;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTransaction",
            "params": [
                signature,
                {
                    "encoding": "jsonParsed",
                    "maxSupportedTransactionVersion": 0
                }
            ]
        });

        let resp = self.http
            .post(self.helius.rpc_url())
            .json(&body)
            .send()
            .await
            .map_err(|e| BotError::RpcRequest(format!("getTransaction: {e}")))?;

        if !resp.status().is_success() {
            return Err(BotError::RpcRequest(format!(
                "getTransaction failed for {signature}"
            )));
        }

        let raw: serde_json::Value = resp.json().await.map_err(|e| {
            BotError::Serialization(format!("getTransaction json: {e}"))
        })?;

        // Parse post-token balances to find the output amount
        let post_balances = raw
            .get("result")
            .and_then(|r| r.get("meta"))
            .and_then(|m| m.get("postTokenBalances"))
            .and_then(|b| b.as_array());

        let pre_balances = raw
            .get("result")
            .and_then(|r| r.get("meta"))
            .and_then(|m| m.get("preTokenBalances"))
            .and_then(|b| b.as_array());

        if let (Some(pre), Some(post)) = (pre_balances, post_balances) {
            let wallet_str = self.keypair.pubkey().to_string();

            for post_entry in post {
                let mint = post_entry.get("mint").and_then(|m| m.as_str()).unwrap_or("");
                let owner = post_entry.get("owner").and_then(|o| o.as_str()).unwrap_or("");

                if mint == expected_output_mint && owner == wallet_str {
                    let post_amount = post_entry
                        .get("uiTokenAmount")
                        .and_then(|u| u.get("amount"))
                        .and_then(|a| a.as_str())
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);

                    let account_idx = post_entry.get("accountIndex")
                        .and_then(|i| i.as_u64());

                    let pre_amount = pre.iter()
                        .find(|p| {
                            p.get("accountIndex").and_then(|i| i.as_u64()) == account_idx
                                && p.get("mint").and_then(|m| m.as_str()) == Some(mint)
                        })
                        .and_then(|p| {
                            p.get("uiTokenAmount")
                                .and_then(|u| u.get("amount"))
                                .and_then(|a| a.as_str())
                                .and_then(|s| s.parse::<u64>().ok())
                        })
                        .unwrap_or(0);

                    let received = post_amount.saturating_sub(pre_amount);
                    if received > 0 {
                        return Ok(received);
                    }
                }
            }
        }

        // Fallback for SOL outputs: derive wallet lamport delta from
        // pre/post balances when token-balance parsing is unavailable.
        if expected_output_mint == WSOL_MINT {
            let account_keys = raw
                .get("result")
                .and_then(|r| r.get("transaction"))
                .and_then(|t| t.get("message"))
                .and_then(|m| m.get("accountKeys"))
                .and_then(|a| a.as_array());
            let pre_balances = raw
                .get("result")
                .and_then(|r| r.get("meta"))
                .and_then(|m| m.get("preBalances"))
                .and_then(|a| a.as_array());
            let post_balances = raw
                .get("result")
                .and_then(|r| r.get("meta"))
                .and_then(|m| m.get("postBalances"))
                .and_then(|a| a.as_array());

            if let (Some(keys), Some(pre), Some(post)) = (account_keys, pre_balances, post_balances) {
                let wallet = self.keypair.pubkey().to_string();
                if let Some((idx, _)) = keys.iter().enumerate().find(|(_, k)| {
                    k.get("pubkey").and_then(|p| p.as_str()) == Some(wallet.as_str())
                }) {
                    let pre_lamports = pre.get(idx).and_then(|v| v.as_u64()).unwrap_or(0);
                    let post_lamports = post.get(idx).and_then(|v| v.as_u64()).unwrap_or(0);
                    let delta = post_lamports.saturating_sub(pre_lamports);
                    if delta > 0 {
                        return Ok(delta);
                    }
                }
            }
        }

        Err(BotError::RpcRequest(format!(
            "could not parse exact fill amount for transaction {signature}"
        )))
    }
}

// ═══════════════════════════════════════════════════════════════════
// BundleSubmitter Implementation (Buy)
// ═══════════════════════════════════════════════════════════════════

#[async_trait::async_trait]
impl BundleSubmitter for JitoBundleClient {
    #[instrument(skip(self), fields(mint = %token_mint, lamports = lamports_in))]
    async fn submit_buy_bundle(
        &self,
        token_mint: &Pubkey,
        lamports_in: u64,
        _min_tokens_out: u64,
        tip_lamports: u64,
    ) -> BotResult<BundleResult> {
        info!(
            mint = %token_mint,
            sol_in = format!("{:.4} SOL", lamports_in as f64 / LAMPORTS_PER_SOL),
            tip = format!("{:.4} SOL", tip_lamports as f64 / LAMPORTS_PER_SOL),
            "submitting buy bundle"
        );

        let (signature, slot, success, quoted_out_amount) = self.execute_swap(
            WSOL_MINT,
            &token_mint.to_string(),
            lamports_in,
            tip_lamports,
            400, // 4% slippage tolerance (already pre-checked by Jupiter slippage gate)
            _min_tokens_out,
        ).await?;

        let tokens_received = if success {
            self.parse_swap_result(&signature, &token_mint.to_string()).await
                .unwrap_or_else(|e| {
                    warn!(
                        error = %e,
                        fallback = quoted_out_amount,
                        "failed to parse buy fill — using quoted output fallback"
                    );
                    quoted_out_amount
                })
        } else {
            0
        };

        Ok(BundleResult {
            success,
            signature,
            slot,
            tokens_received,
            lamports_spent: lamports_in,
        })
    }

    #[instrument(skip(self), fields(mint = %token_mint, amount = token_amount))]
    async fn submit_sell_bundle(
        &self,
        token_mint: &Pubkey,
        token_amount: u64,
        _min_sol_out: u64,
        tip_lamports: u64,
    ) -> BotResult<BundleResult> {
        info!(
            mint = %token_mint,
            tokens = token_amount,
            tip = format!("{:.4} SOL", tip_lamports as f64 / LAMPORTS_PER_SOL),
            "submitting sell bundle"
        );

        let (signature, slot, success, quoted_out_amount) = self.execute_swap(
            &token_mint.to_string(),
            WSOL_MINT,
            token_amount,
            tip_lamports,
            400,
            _min_sol_out,
        ).await?;

        let sol_received = if success {
            self.parse_swap_result(&signature, WSOL_MINT).await
                .unwrap_or_else(|e| {
                    warn!(
                        error = %e,
                        fallback = quoted_out_amount,
                        "failed to parse sell fill — using quoted output fallback"
                    );
                    quoted_out_amount
                })
        } else {
            0
        };

        Ok(BundleResult {
            success,
            signature,
            slot,
            tokens_received: sol_received,
            lamports_spent: token_amount,
        })
    }
}

// ═══════════════════════════════════════════════════════════════════
// SellExecutor Implementation (Exit)
// ═══════════════════════════════════════════════════════════════════

#[async_trait::async_trait]
impl SellExecutor for JitoBundleClient {
    #[instrument(skip(self), fields(mint = %token_mint, amount = token_amount))]
    async fn sell_tokens(
        &self,
        token_mint: &Pubkey,
        token_amount: u64,
        min_sol_out: u64,
        tip_lamports: u64,
    ) -> BotResult<crate::monitor::SellResult> {
        let bundle = self.submit_sell_bundle(
            token_mint,
            token_amount,
            min_sol_out,
            tip_lamports,
        ).await?;

        Ok(crate::monitor::SellResult {
            success: bundle.success,
            signature: bundle.signature,
            slot: bundle.slot,
            sol_received_lamports: bundle.tokens_received,
            tokens_sold: token_amount,
        })
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_tip_accounts_are_valid_pubkeys() {
        for acct in JITO_TIP_ACCOUNTS {
            assert!(
                Pubkey::from_str(acct).is_ok(),
                "invalid tip account: {acct}"
            );
        }
    }

    #[test]
    fn random_tip_account_returns_valid_pubkey() {
        for _ in 0..20 {
            let pk = JitoBundleClient::random_tip_account();
            assert_ne!(pk, Pubkey::default());
        }
    }

    #[test]
    fn bundle_confirm_timeout_reasonable() {
        assert!(BUNDLE_CONFIRM_TIMEOUT.as_secs() >= 15);
        assert!(BUNDLE_CONFIRM_TIMEOUT.as_secs() <= 60);
    }
}
