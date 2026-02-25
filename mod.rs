// ─────────────────────────────────────────────────────────────────
// bot-core/src/helius/mod.rs
// Helius SDK integration layer
//
// Three ingestion paths:
//   1. Webhooks   — account change notifications (HTTP POST receiver)
//   2. Enhanced WS — real-time transaction streaming with parsed data
//   3. DAS API    — on-demand asset lookups + priority fee oracle
// ─────────────────────────────────────────────────────────────────

pub mod webhook_receiver;
pub mod enhanced_ws;
pub mod priority_fee_oracle;

use crate::error::{BotError, BotResult};

/// Helius webhook event types we subscribe to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookType {
    /// Raw account data change — triggers zero-copy deser via bytemuck
    AccountChange,
    /// Parsed transaction with inner instruction details
    TransactionParsed,
    /// NFT/token metadata change (DAS-powered)
    AssetChange,
}

/// Configuration for Helius connection.
#[derive(Debug, Clone)]
pub struct HeliusConfig {
    pub api_key: String,
    pub webhook_port: u16,
    pub ws_url: String,
    pub rpc_url: String,
    /// Accounts to monitor via webhook (e.g., pool state accounts)
    pub watched_accounts: Vec<String>,
    /// Programs to monitor via enhanced WS
    pub watched_programs: Vec<String>,
}

impl HeliusConfig {
    pub fn ws_endpoint(&self) -> String {
        format!("wss://atlas-mainnet.helius-rpc.com/?api-key={}", self.api_key)
    }

    pub fn rpc_endpoint(&self) -> String {
        format!("https://mainnet.helius-rpc.com/?api-key={}", self.api_key)
    }

    pub fn api_base(&self) -> &str {
        "https://api.helius.xyz/v0"
    }
}
