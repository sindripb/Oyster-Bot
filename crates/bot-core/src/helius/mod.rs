// ─────────────────────────────────────────────────────────────────
// bot-core/src/helius/mod.rs
// Helius SDK integration layer
// ─────────────────────────────────────────────────────────────────

pub mod client;
pub mod types;

/// Helius webhook event types we subscribe to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookType {
    AccountChange,
    TransactionParsed,
    AssetChange,
}

/// Configuration for Helius connection.
#[derive(Debug, Clone)]
pub struct HeliusConfig {
    pub api_key: String,
    pub webhook_port: u16,
    pub ws_url: String,
    pub rpc_url: String,
    pub watched_accounts: Vec<String>,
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
