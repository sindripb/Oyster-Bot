// ─────────────────────────────────────────────────────────────────
// bot-core/src/lib.rs
// Root module map for the Oyster Bot core library.
// ─────────────────────────────────────────────────────────────────
//
// Architecture: Five autonomous agents coordinated via typed async channels.
//
//   ┌─────────┐    WebhookMintEvent    ┌──────────┐
//   │ WEBHOOK │ ─────────────────────► │ PIPELINE │
//   │ Server  │                        │  Agent   │
//   └─────────┘                        └────┬─────┘
//     (Axum)           Regime + Structural   │ ScoredSignal
//                      + Token filters       ▼
//   ┌──────────┐                       ┌──────────┐
//   │ MONITOR  │ ◄───────────────────  │EXECUTION │
//   │  Agent   │    fill reports        │  Agent   │
//   └─────┬────┘                       └──────────┘
//         │ FillReport          ▲
//         ▼                     │ RiskSnapshot
//   ┌──────────┐                │
//   │  RISK    │ ───────────────┘
//   │  GUARD   │ → Execution + Monitor + Pipeline
//   └──────────┘
//
//  Data flow:
//    Helius Webhook → Pipeline (Regime + Filter + Structural) → Execution (Jito) → Monitor
//    Monitor → RiskGuard → broadcast(Execution, Monitor, Pipeline)

// ── Sub-Agent Modules ───────────────────────────────────────────
pub mod regime;        // Market regime classification & state machine
pub mod filter;        // Signal filtering, scoring, and opportunity ranking
pub mod execution;     // Order routing, Jito bundle construction, tx submission
pub mod monitor;       // PnL tracking, drawdown enforcement, circuit breakers
pub mod pipeline;      // Signal pipeline: webhook → filters → scored signals

// ── Shared Infrastructure ───────────────────────────────────────
pub mod error;         // Unified BotError enum — every fn returns Result<T, BotError>
pub mod channels;      // Typed async channel definitions between agents
pub mod accounts;      // Zero-copy account deserialization (bytemuck)
pub mod helius;        // Helius webhook receiver + DAS helpers
pub mod jito;          // Jito bundle builder + searcher client wrapper
pub mod jito_client;   // Concrete Jito bundle submission (Jupiter + Helius RPC)
pub mod price_oracle;  // Lock-free SOL/USD price feed (Jupiter Price API)
pub mod persistence;   // Crash-recovery state persistence (JSON file)
pub mod rate_limit;    // RPC rate limiter

// Re-exports for ergonomic downstream usage
pub use error::{BotError, BotResult};
pub use helius::types;
