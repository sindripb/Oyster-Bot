// ─────────────────────────────────────────────────────────────────
// bot-core/src/channels.rs
// Typed channel bus wiring the five sub-agents together.
// Uses tokio::sync::mpsc for backpressure + broadcast for fan-out.
//
// This module is the SINGLE SOURCE OF TRUTH for all inter-agent
// payload types: Stamped, RegimeState, ScoredSignal, FillReport,
// CircuitState, RiskSnapshot. Other modules import from here.
// ─────────────────────────────────────────────────────────────────

use tokio::sync::{broadcast, mpsc};
use chrono::{NaiveDate, Utc};

// ═══════════════════════════════════════════════════════════════════
// Channel Payload Types
// ═══════════════════════════════════════════════════════════════════

/// Timestamped wrapper for channel payloads.
#[derive(Debug, Clone)]
pub struct Stamped<T> {
    pub data: T,
    pub ts_ns: u64,
}

impl<T> Stamped<T> {
    pub fn now(data: T) -> Self {
        Self {
            data,
            ts_ns: Utc::now()
                .timestamp_nanos_opt()
                .map(|n| n.max(0) as u64)
                .unwrap_or(0),
        }
    }
}

/// Regime classification broadcast from the Regime Agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegimeState {
    Hot,
    Cold,
}

impl Default for RegimeState {
    fn default() -> Self {
        RegimeState::Cold
    }
}

/// Qualified trade signal passed from Filter → Execution.
#[derive(Debug, Clone)]
pub struct ScoredSignal {
    pub mint: String,
    pub pool_address: String,
    pub score: f64,
    pub impulse_pct: f64,
    pub reclaim_pct: f64,
    pub absorption_ratio: f64,
    pub slot: u64,
}

/// Execution agent fill report for a closed position.
#[derive(Debug, Clone)]
pub enum FillEventKind {
    PositionOpened,
    PositionClosed,
}

/// Execution/monitor fill report. `PositionClosed` events carry realized PnL
/// used by RiskGuard limits, while `PositionOpened` events are informational.
#[derive(Debug, Clone)]
pub struct FillReport {
    pub event: FillEventKind,
    pub mint: String,
    pub realized_pnl_usd: f64,
    pub slot: u64,
    pub signature: String,
}

/// Circuit breaker states governing signal flow to execution.
#[derive(Debug, Clone)]
pub enum CircuitState {
    Closed,
    Open { reason: String },
    Cooldown {
        until: tokio::time::Instant,
        consecutive_losses: u32,
    },
}

impl CircuitState {
    pub fn is_closed(&self) -> bool {
        matches!(self, CircuitState::Closed)
    }

    pub fn allows_trading(&self) -> bool {
        match self {
            CircuitState::Closed => true,
            CircuitState::Open { .. } => false,
            CircuitState::Cooldown { until, .. } => tokio::time::Instant::now() >= *until,
        }
    }
}

impl Default for CircuitState {
    fn default() -> Self {
        CircuitState::Closed
    }
}

/// Risk snapshot broadcast from RiskGuard → Execution + Monitor.
#[derive(Debug, Clone)]
pub struct RiskSnapshot {
    pub state: CircuitState,
    pub daily_pnl_usd: f64,
    pub consecutive_losses: u32,
    pub trades_today: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub trading_day: NaiveDate,
}

impl RiskSnapshot {
    pub fn allows_trading(&self) -> bool {
        self.state.allows_trading()
    }
}

// ═══════════════════════════════════════════════════════════════════
// Channel Configuration
// ═══════════════════════════════════════════════════════════════════

/// Channel buffer sizes — tuned for burst absorption without heap churn.
const REGIME_BUS_CAP: usize = 64;
const SIGNAL_CHAN_CAP: usize = 256;
const FILL_CHAN_CAP: usize = 128;
const RISK_BUS_CAP: usize = 32;

/// All inter-agent channels, constructed once at startup.
///
/// Data flow:
///   Webhook → regime_tx → Regime Agent
///   Regime  → regime_rx_filter + regime_rx_monitor (broadcast)
///   Filter  → signal_tx/signal_rx → Execution Agent
///   Execution + Monitor → fill_tx/fill_rx → RiskGuard
///   RiskGuard → risk_tx → risk_rx_exec + risk_rx_monitor (broadcast)
pub struct AgentBus {
    // Regime → Filter + Monitor  (broadcast: multiple consumers)
    pub regime_tx: broadcast::Sender<Stamped<RegimeState>>,
    pub regime_rx_filter: broadcast::Receiver<Stamped<RegimeState>>,
    pub regime_rx_monitor: broadcast::Receiver<Stamped<RegimeState>>,

    // Filter → Execution  (mpsc: single consumer, backpressure)
    pub signal_tx: mpsc::Sender<Stamped<ScoredSignal>>,
    pub signal_rx: mpsc::Receiver<Stamped<ScoredSignal>>,

    // Execution + Monitor → RiskGuard  (mpsc: fills from both agents)
    pub fill_tx: mpsc::Sender<Stamped<FillReport>>,
    pub fill_rx: mpsc::Receiver<Stamped<FillReport>>,

    // RiskGuard → Execution + Monitor  (broadcast: kill-switch fan-out)
    pub risk_tx: broadcast::Sender<Stamped<RiskSnapshot>>,
    pub risk_rx_exec: broadcast::Receiver<Stamped<RiskSnapshot>>,
    pub risk_rx_monitor: broadcast::Receiver<Stamped<RiskSnapshot>>,
}

impl AgentBus {
    pub fn new() -> Self {
        let (regime_tx, regime_rx_filter) = broadcast::channel(REGIME_BUS_CAP);
        let regime_rx_monitor = regime_tx.subscribe();

        let (signal_tx, signal_rx) = mpsc::channel(SIGNAL_CHAN_CAP);
        let (fill_tx, fill_rx) = mpsc::channel(FILL_CHAN_CAP);

        let (risk_tx, risk_rx_exec) = broadcast::channel(RISK_BUS_CAP);
        let risk_rx_monitor = risk_tx.subscribe();

        Self {
            regime_tx,
            regime_rx_filter,
            regime_rx_monitor,
            signal_tx,
            signal_rx,
            fill_tx,
            fill_rx,
            risk_tx,
            risk_rx_exec,
            risk_rx_monitor,
        }
    }
}
