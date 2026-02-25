// ─────────────────────────────────────────────────────────────────
// bot-engine/src/main.rs
// Oyster Bot — Main Entrypoint
//
// Wires together all agents, shared state, and channels, then
// spawns them as independent tokio tasks.
//
// Startup order (dependencies flow downward):
//   1. Load config + keypair
//   2. Initialize StateManager (crash recovery)
//   3. Initialize HeliusClient + RateLimiter
//   4. Initialize JitoBundleClient
//   5. Initialize JupiterClient
//   6. Start SolPriceOracle (background)
//   7. Create AgentBus channels
//   8. Start RiskGuard (background)
//   9. Start Monitor Agent (background)
//  10. Start Execution Agent (background)
//  11. Start Webhook Server (foreground, serves Helius events)
//
// Shutdown:
//   If any critical agent panics or returns Err, all other agents
//   are notified via channel closure and shut down gracefully.
// ─────────────────────────────────────────────────────────────────

mod server;

use std::path::PathBuf;
use std::sync::Arc;

use bot_core::channels::{Stamped, ScoredSignal, FillReport, RiskSnapshot};
use bot_core::helius::types::WebhookMintEvent;
use bot_core::monitor::SellExecutor;
use bot_core::persistence::state::{ActivePosition, StateManager};
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::{Keypair, Signer};
use tokio::sync::{broadcast, mpsc, Mutex};
use tracing::{error, info, warn};

// ═══════════════════════════════════════════════════════════════════
// Application Configuration
// ═══════════════════════════════════════════════════════════════════

/// Top-level bot configuration. In production, load from TOML/env.
#[derive(Debug, Clone)]
pub struct BotConfig {
    /// Helius API key for RPC + webhook authentication.
    pub helius_api_key: String,
    /// Webhook shared secret (Helius sends in Authorization header).
    pub webhook_secret: String,
    /// HTTP port for the webhook server.
    pub webhook_port: u16,
    /// Require HTTPS forwarding headers on webhook requests.
    pub require_webhook_https: bool,
    /// Directory for persisted state files.
    pub state_dir: PathBuf,
    /// Path to the wallet keypair JSON file.
    pub keypair_path: PathBuf,
    /// SOL amount per trade (default: 0.3 SOL).
    pub position_size_sol: f64,
}

impl BotConfig {
    /// Load configuration from environment variables.
    pub fn from_env() -> Result<Self, String> {
        let helius_api_key = std::env::var("HELIUS_API_KEY")
            .map_err(|_| "HELIUS_API_KEY not set")?;
        let webhook_secret = std::env::var("WEBHOOK_SECRET")
            .map_err(|_| "WEBHOOK_SECRET not set")?;
        let webhook_port = std::env::var("WEBHOOK_PORT")
            .unwrap_or_else(|_| "3000".into())
            .parse::<u16>()
            .map_err(|_| "WEBHOOK_PORT must be a valid port number")?;
        let require_webhook_https = std::env::var("REQUIRE_WEBHOOK_HTTPS")
            .unwrap_or_else(|_| "true".into())
            .parse::<bool>()
            .map_err(|_| "REQUIRE_WEBHOOK_HTTPS must be true/false")?;
        let state_dir = std::env::var("STATE_DIR")
            .unwrap_or_else(|_| "./bot_state".into());
        let keypair_path = std::env::var("KEYPAIR_PATH")
            .map_err(|_| "KEYPAIR_PATH not set")?;
        let position_size_sol = std::env::var("POSITION_SIZE_SOL")
            .unwrap_or_else(|_| "0.3".into())
            .parse::<f64>()
            .map_err(|_| "POSITION_SIZE_SOL must be a valid number")?;

        if position_size_sol <= 0.0 || position_size_sol > 0.5 {
            return Err(format!(
                "POSITION_SIZE_SOL must be 0.0 < x <= 0.5, got {position_size_sol}"
            ));
        }

        Ok(Self {
            helius_api_key,
            webhook_secret,
            webhook_port,
            require_webhook_https,
            state_dir: PathBuf::from(state_dir),
            keypair_path: PathBuf::from(keypair_path),
            position_size_sol,
        })
    }
}

/// Load a Solana keypair from a JSON file (standard format).
fn load_keypair(path: &std::path::Path) -> Result<Keypair, String> {
    let data = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read keypair file {}: {e}", path.display()))?;

    let bytes: Vec<u8> = serde_json::from_str(&data)
        .map_err(|e| format!("failed to parse keypair JSON: {e}"))?;

    Keypair::try_from(bytes.as_slice())
        .map_err(|e| format!("invalid keypair bytes: {e}"))
}

async fn liquidate_positions_on_shutdown(
    state_mgr: Arc<Mutex<StateManager>>,
    seller: Arc<bot_core::jito_client::JitoBundleClient>,
) {
    const SHUTDOWN_EXIT_TIP_LAMPORTS: u64 = 200_000;
    const SHUTDOWN_MIN_OUT_FLOOR_BPS: u64 = 100; // 1% of cost basis
    const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

    let positions: Vec<ActivePosition> = {
        let mgr = state_mgr.lock().await;
        mgr.active_positions().to_vec()
    };

    if positions.is_empty() {
        info!("shutdown: no open positions to liquidate");
        return;
    }

    warn!(count = positions.len(), "shutdown: attempting emergency liquidation");

    for pos in positions {
        let mint = match Pubkey::try_from(pos.mint.as_str()) {
            Ok(m) => m,
            Err(_) => {
                error!(mint = %pos.mint, "shutdown liquidation: invalid mint pubkey");
                continue;
            }
        };
        let token_amount = pos.quantity as u64;
        if token_amount == 0 {
            let mut mgr = state_mgr.lock().await;
            let _ = mgr.remove_position(&pos.mint);
            continue;
        }

        let basis_lamports = (pos.entry_price_sol * pos.quantity * LAMPORTS_PER_SOL).max(0.0) as u64;
        let min_sol_out = basis_lamports
            .saturating_mul(SHUTDOWN_MIN_OUT_FLOOR_BPS)
            / 10_000;

        match seller
            .sell_tokens(
                &mint,
                token_amount,
                min_sol_out.max(1),
                SHUTDOWN_EXIT_TIP_LAMPORTS,
            )
            .await
        {
            Ok(res) if res.success => {
                info!(
                    mint = %pos.mint,
                    signature = %res.signature,
                    "shutdown liquidation sell filled"
                );
                let mut mgr = state_mgr.lock().await;
                let _ = mgr.remove_position(&pos.mint);
            }
            Ok(res) => {
                warn!(
                    mint = %pos.mint,
                    signature = %res.signature,
                    "shutdown liquidation landed but unsuccessful"
                );
            }
            Err(e) => {
                error!(mint = %pos.mint, error = %e, "shutdown liquidation failed");
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// Main
// ═══════════════════════════════════════════════════════════════════

#[tokio::main]
async fn main() {
    // ── Logging ────────────────────────────────────────────────
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,bot_core=debug".into()),
        )
        .with_target(true)
        .with_thread_ids(true)
        .init();

    info!("╔══════════════════════════════════════════════╗");
    info!("║         OYSTER BOT — Starting Up             ║");
    info!("╚══════════════════════════════════════════════╝");

    // ── Config ─────────────────────────────────────────────────
    let config = match BotConfig::from_env() {
        Ok(c) => c,
        Err(e) => {
            error!(error = %e, "configuration error — cannot start");
            std::process::exit(1);
        }
    };

    info!(
        webhook_port = config.webhook_port,
        require_webhook_https = config.require_webhook_https,
        state_dir = %config.state_dir.display(),
        position_sol = config.position_size_sol,
        "configuration loaded"
    );
    if !config.require_webhook_https {
        warn!("REQUIRE_WEBHOOK_HTTPS=false — webhook transport may be insecure in production");
    }

    // ── Keypair ────────────────────────────────────────────────
    let keypair = match load_keypair(&config.keypair_path) {
        Ok(kp) => Arc::new(kp),
        Err(e) => {
            error!(error = %e, "failed to load wallet keypair");
            std::process::exit(1);
        }
    };

    let wallet_pubkey = keypair.pubkey();
    info!(wallet = %wallet_pubkey, "wallet loaded");

    // ── State Manager (crash recovery) ─────────────────────────
    let state_mgr = match bot_core::persistence::state::StateManager::new(&config.state_dir) {
        Ok(mgr) => {
            let positions = mgr.active_positions().len();
            let pnl = mgr.state().daily_pnl_usd;
            info!(
                positions = positions,
                daily_pnl = format!("${pnl:.4}"),
                consecutive_losses = mgr.state().consecutive_losses,
                "state restored"
            );
            Arc::new(Mutex::new(mgr))
        }
        Err(e) => {
            error!(error = %e, "failed to initialize state manager");
            std::process::exit(1);
        }
    };

    // ── Rate Limiter ───────────────────────────────────────────
    let rate_config = bot_core::rate_limit::RateLimitConfig::helius_free();
    let limiter = bot_core::rate_limit::RateLimiter::new(rate_config);

    // ── Helius Client ──────────────────────────────────────────
    let helius = match bot_core::helius::client::HeliusClient::new(
        config.helius_api_key.clone(),
        limiter.clone(),
    ) {
        Ok(h) => h,
        Err(e) => {
            error!(error = %e, "failed to initialize Helius client");
            std::process::exit(1);
        }
    };

    // ── Jito Bundle Client ─────────────────────────────────────
    let jito_client = match bot_core::jito_client::JitoBundleClient::new(
        keypair.clone(),
        helius.clone(),
        limiter.clone(),
    ) {
        Ok(j) => Arc::new(j),
        Err(e) => {
            error!(error = %e, "failed to initialize Jito client");
            std::process::exit(1);
        }
    };

    // ── Jupiter Client ─────────────────────────────────────────
    let jupiter = match bot_core::execution::jupiter::JupiterClient::new(limiter.clone()) {
        Ok(j) => j,
        Err(e) => {
            error!(error = %e, "failed to initialize Jupiter client");
            std::process::exit(1);
        }
    };

    // ── SOL Price Oracle ───────────────────────────────────────
    let sol_oracle = bot_core::price_oracle::SolPriceOracle::new();
    let oracle_handle = tokio::spawn({
        let oracle = sol_oracle.clone();
        async move {
            if let Err(e) = bot_core::price_oracle::run_price_oracle(oracle).await {
                error!(error = %e, "price oracle crashed");
            }
        }
    });

    // Wait briefly for initial price
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    match sol_oracle.price_usd() {
        Some(price) => info!(price = format!("${price:.2}"), "initial SOL/USD price acquired"),
        None => warn!("SOL price not yet available — monitor will wait for feed"),
    }

    // ── Channels (AgentBus) ────────────────────────────────────
    // Webhook → Pipeline (raw events)
    let (webhook_tx, webhook_rx) = mpsc::channel::<WebhookMintEvent>(256);

    // Pipeline → Execution (scored signals)
    let (signal_tx, signal_rx) = mpsc::channel::<Stamped<ScoredSignal>>(256);

    // Execution + Monitor → RiskGuard (fills)
    let (fill_tx, fill_rx) = mpsc::channel::<Stamped<FillReport>>(128);

    // RiskGuard → Execution + Monitor + Pipeline (risk snapshots)
    let (risk_tx, _) = broadcast::channel::<Stamped<RiskSnapshot>>(32);
    let risk_rx_exec = risk_tx.subscribe();
    let risk_rx_monitor = risk_tx.subscribe();
    let risk_rx_pipeline = risk_tx.subscribe();

    // ── Risk Guard ─────────────────────────────────────────────
    let risk_init = {
        let mgr = state_mgr.lock().await;
        let s = mgr.state();
        bot_core::monitor::risk_guard::RiskGuardInit {
            daily_pnl_usd: s.daily_pnl_usd,
            consecutive_losses: s.consecutive_losses,
            trades_today: s.trades_today,
            winning_trades: s.winning_trades,
            losing_trades: s.losing_trades,
            trading_day: Some(s.trading_day),
        }
    };

    let risk_guard = bot_core::monitor::risk_guard::RiskGuard::with_state(
        fill_rx,
        risk_tx.clone(),
        risk_init,
    );

    let mut risk_handle = tokio::spawn(async move {
        if let Err(e) = risk_guard.run().await {
            error!(error = %e, "risk guard terminated");
        }
    });

    // ── Monitor Agent ──────────────────────────────────────────
    let price_provider = match bot_core::monitor::JupiterPriceProvider::new() {
        Ok(p) => p,
        Err(e) => {
            error!(error = %e, "failed to initialize price provider");
            std::process::exit(1);
        }
    };

    let monitor_fill_tx = fill_tx.clone();

    let monitor = bot_core::monitor::MonitorAgent::new(
        monitor_fill_tx,
        risk_rx_monitor,
        Box::new(price_provider),
        match bot_core::execution::jupiter::JupiterClient::new(limiter.clone()) {
            Ok(j) => j,
            Err(e) => {
                error!(error = %e, "failed to initialize monitor slippage client");
                std::process::exit(1);
            }
        },
        Box::new(JitoSellAdapter(jito_client.clone())),
        state_mgr.clone(),
        sol_oracle.clone(),
    );

    let mut monitor_handle = tokio::spawn(async move {
        if let Err(e) = monitor.run().await {
            error!(error = %e, "monitor agent terminated");
        }
    });

    // ── Execution Agent ────────────────────────────────────────
    let exec_agent = bot_core::execution::ExecutionAgent::new(
        signal_rx,
        fill_tx,
        risk_rx_exec,
        helius.clone(),
        jupiter,
        Box::new(JitoBuyAdapter(jito_client.clone())),
        state_mgr.clone(),
        wallet_pubkey,
    ).with_position_sol(config.position_size_sol);

    let mut exec_handle = tokio::spawn(async move {
        if let Err(e) = exec_agent.run().await {
            error!(error = %e, "execution agent terminated");
        }
    });

    // ── Pipeline Agent (Webhook → Filters → ScoredSignal) ─────
    let pipeline = bot_core::pipeline::PipelineAgent::new(
        webhook_rx,
        signal_tx,
        risk_rx_pipeline,
        helius.clone(),
        sol_oracle.clone(),
    );

    let mut pipeline_handle = tokio::spawn(async move {
        if let Err(e) = pipeline.run().await {
            error!(error = %e, "pipeline agent terminated");
        }
    });

    // ── Webhook Server ─────────────────────────────────────────
    let webhook_config = crate::server::WebhookServerConfig {
        port: config.webhook_port,
        auth_secret: config.webhook_secret.clone(),
        require_https: config.require_webhook_https,
    };

    let webhook_server = crate::server::WebhookServer::new(webhook_config, webhook_tx);

    let mut server_handle = tokio::spawn(async move {
        if let Err(e) = webhook_server.run().await {
            error!(error = %e, "webhook server terminated");
        }
    });

    info!("╔══════════════════════════════════════════════╗");
    info!("║         OYSTER BOT — Running                 ║");
    info!("╚══════════════════════════════════════════════╝");

    // Wait for any agent to finish (they shouldn't under normal operation)
    let mut oracle_handle = oracle_handle;
    tokio::select! {
        _ = &mut risk_handle => error!("risk guard exited"),
        _ = &mut monitor_handle => error!("monitor agent exited"),
        _ = &mut exec_handle => error!("execution agent exited"),
        _ = &mut pipeline_handle => error!("pipeline agent exited"),
        _ = &mut server_handle => error!("webhook server exited"),
        _ = &mut oracle_handle => error!("price oracle exited"),
        _ = tokio::signal::ctrl_c() => {
            info!("received Ctrl+C — shutting down gracefully");
            risk_handle.abort();
            monitor_handle.abort();
            exec_handle.abort();
            pipeline_handle.abort();
            server_handle.abort();
            oracle_handle.abort();
            liquidate_positions_on_shutdown(state_mgr.clone(), jito_client.clone()).await;
        }
    }

    info!("Oyster Bot shutting down");
}

// ═══════════════════════════════════════════════════════════════════
// Adapter wrappers (connect JitoBundleClient to trait objects)
// ═══════════════════════════════════════════════════════════════════

/// Adapter to use JitoBundleClient as a BundleSubmitter.
struct JitoBuyAdapter(Arc<bot_core::jito_client::JitoBundleClient>);

#[async_trait::async_trait]
impl bot_core::execution::BundleSubmitter for JitoBuyAdapter {
    async fn submit_buy_bundle(
        &self,
        token_mint: &Pubkey,
        lamports_in: u64,
        min_tokens_out: u64,
        tip_lamports: u64,
    ) -> bot_core::BotResult<bot_core::execution::BundleResult> {
        self.0.submit_buy_bundle(token_mint, lamports_in, min_tokens_out, tip_lamports).await
    }

    async fn submit_sell_bundle(
        &self,
        token_mint: &Pubkey,
        token_amount: u64,
        min_sol_out: u64,
        tip_lamports: u64,
    ) -> bot_core::BotResult<bot_core::execution::BundleResult> {
        self.0.submit_sell_bundle(token_mint, token_amount, min_sol_out, tip_lamports).await
    }
}

/// Adapter to use JitoBundleClient as a SellExecutor.
struct JitoSellAdapter(Arc<bot_core::jito_client::JitoBundleClient>);

#[async_trait::async_trait]
impl bot_core::monitor::SellExecutor for JitoSellAdapter {
    async fn sell_tokens(
        &self,
        token_mint: &Pubkey,
        token_amount: u64,
        min_sol_out: u64,
        tip_lamports: u64,
    ) -> bot_core::BotResult<bot_core::monitor::SellResult> {
        self.0.sell_tokens(token_mint, token_amount, min_sol_out, tip_lamports).await
    }
}
