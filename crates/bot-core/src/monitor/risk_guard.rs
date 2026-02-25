// ─────────────────────────────────────────────────────────────────
// bot-core/src/monitor/risk_guard.rs
// RiskGuard: Runtime PnL enforcement and circuit breaker.
//
// Runs as a long-lived async task consuming FillReport messages
// from the execution agent via fill_rx. Enforces two hard limits:
//
//   1. Max Daily Loss
//      Cumulative realized PnL for the UTC trading day.
//      If it hits -$20.00 (or SOL equivalent), broadcast
//      CircuitState::Open to risk_tx — all new signals blocked
//      until the next UTC day rollover.
//
//   2. Consecutive Losses
//      If 3 trades in a row close at a loss, enter a 1-hour
//      cooldown (CircuitState::Cooldown). No new signals are
//      forwarded to execution until the cooldown expires.
//      A winning trade resets the consecutive counter.
//
// State transitions are broadcast to risk_tx so the execution
// agent and any downstream consumers halt immediately.
//
// SAFETY INVARIANT:
//   If fill_rx closes unexpectedly → trip Open (fail closed).
//   All PnL counters reset at UTC midnight.
// ─────────────────────────────────────────────────────────────────

use std::time::Duration;
use tokio::sync::{broadcast, mpsc};
use tokio::time::Instant;
use chrono::{NaiveDate, Utc};
use tracing::{debug, error, info, warn};

use crate::error::{BotError, BotResult};
use crate::channels::{
    CircuitState, FillEventKind, FillReport, RiskSnapshot, Stamped,
};

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

/// Maximum cumulative daily loss (USD) before the circuit opens.
const MAX_DAILY_LOSS_USD: f64 = -20.0;

/// Number of consecutive losing trades before cooldown triggers.
const MAX_CONSECUTIVE_LOSSES: u32 = 3;

/// Duration of the cooldown period after consecutive losses.
const COOLDOWN_DURATION: Duration = Duration::from_secs(3600);

// ═══════════════════════════════════════════════════════════════════
// RiskGuard
// ═══════════════════════════════════════════════════════════════════

/// Initial state for RiskGuard, typically restored from persisted BotState.
/// Using `Default` starts with a clean slate (fresh boot).
#[derive(Debug, Clone)]
pub struct RiskGuardInit {
    pub daily_pnl_usd: f64,
    pub consecutive_losses: u32,
    pub trades_today: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub trading_day: Option<NaiveDate>,
}

impl Default for RiskGuardInit {
    fn default() -> Self {
        Self {
            daily_pnl_usd: 0.0,
            consecutive_losses: 0,
            trades_today: 0,
            winning_trades: 0,
            losing_trades: 0,
            trading_day: None,
        }
    }
}

pub struct RiskGuard {
    fill_rx: mpsc::Receiver<Stamped<FillReport>>,
    risk_tx: broadcast::Sender<Stamped<RiskSnapshot>>,

    daily_pnl_usd: f64,
    consecutive_losses: u32,
    trades_today: u32,
    winning_trades: u32,
    losing_trades: u32,
    trading_day: NaiveDate,
    state: CircuitState,
}

impl RiskGuard {
    /// Create a fresh RiskGuard with no prior state.
    pub fn new(
        fill_rx: mpsc::Receiver<Stamped<FillReport>>,
        risk_tx: broadcast::Sender<Stamped<RiskSnapshot>>,
    ) -> Self {
        Self::with_state(fill_rx, risk_tx, RiskGuardInit::default())
    }

    /// Create a RiskGuard restored from persisted state.
    ///
    /// Use this on startup to ensure daily PnL limits and consecutive
    /// loss tracking survive crashes. If the persisted trading_day is
    /// stale (not today), counters are automatically rolled.
    pub fn with_state(
        fill_rx: mpsc::Receiver<Stamped<FillReport>>,
        risk_tx: broadcast::Sender<Stamped<RiskSnapshot>>,
        init: RiskGuardInit,
    ) -> Self {
        let today = Utc::now().date_naive();
        let trading_day = init.trading_day.unwrap_or(today);

        let (daily_pnl_usd, trades_today, winning_trades, losing_trades) =
            if trading_day == today {
                (init.daily_pnl_usd, init.trades_today, init.winning_trades, init.losing_trades)
            } else {
                info!(
                    persisted_day = %trading_day,
                    today = %today,
                    "restored state is from a previous day — resetting daily counters"
                );
                (0.0, 0, 0, 0)
            };

        let state = if daily_pnl_usd <= MAX_DAILY_LOSS_USD {
            warn!(
                daily_pnl = format!("${daily_pnl_usd:.4}"),
                "restored PnL already exceeds daily loss limit — starting in Open state"
            );
            CircuitState::Open {
                reason: format!("restored daily PnL ${daily_pnl_usd:.4} breaches limit"),
            }
        } else if init.consecutive_losses >= MAX_CONSECUTIVE_LOSSES {
            warn!(
                consecutive_losses = init.consecutive_losses,
                "restored consecutive losses hit limit — starting in Cooldown"
            );
            CircuitState::Cooldown {
                until: Instant::now() + COOLDOWN_DURATION,
                consecutive_losses: init.consecutive_losses,
            }
        } else {
            CircuitState::Closed
        };

        Self {
            fill_rx,
            risk_tx,
            daily_pnl_usd,
            consecutive_losses: init.consecutive_losses,
            trades_today,
            winning_trades,
            losing_trades,
            trading_day: today,
            state,
        }
    }

    /// Main event loop. Runs until the fill channel closes.
    ///
    /// Designed to be spawned via `tokio::spawn(guard.run())`.
    /// On channel closure, trips the circuit breaker and returns
    /// `Err(BotError::ChannelClosed)` to signal a graceful shutdown.
    pub async fn run(mut self) -> BotResult<()> {
        info!(
            trading_day = %self.trading_day,
            max_daily_loss = format!("${MAX_DAILY_LOSS_USD:.2}"),
            max_consecutive_losses = MAX_CONSECUTIVE_LOSSES,
            cooldown_secs = COOLDOWN_DURATION.as_secs(),
            "risk guard started"
        );

        // Broadcast initial risk snapshot so downstream agents have a
        // deterministic startup state before the first fill arrives.
        self.broadcast_snapshot();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    self.maybe_roll_day();
                    self.maybe_expire_cooldown();
                }
                fill = self.fill_rx.recv() => {
                    match fill {
                        Some(stamped_fill) => {
                            self.maybe_roll_day();
                            self.process_fill(&stamped_fill.data);
                        }
                        None => {
                            error!("fill_rx channel closed — tripping circuit breaker OPEN");
                            self.transition(CircuitState::Open {
                                reason: "fill_rx channel unexpectedly closed".into(),
                            });
                            return Err(BotError::ChannelClosed {
                                channel_name: "fill_rx".into(),
                            });
                        }
                    }
                }
            }
        }
    }

    // ─────────────────────────────────────────────────────────────
    // Fill Processing
    // ─────────────────────────────────────────────────────────────

    /// Process a single closed-position fill report.
    ///
    /// Updates running counters, then evaluates both risk limits
    /// in priority order (daily loss > consecutive losses).
    fn process_fill(&mut self, fill: &FillReport) {
        if matches!(fill.event, FillEventKind::PositionOpened) {
            debug!(
                mint = %fill.mint,
                slot = fill.slot,
                signature = %fill.signature,
                "received position-opened fill event"
            );
            self.broadcast_snapshot();
            return;
        }

        let pnl = fill.realized_pnl_usd;
        self.daily_pnl_usd += pnl;
        self.trades_today += 1;

        if pnl >= 0.0 {
            self.winning_trades += 1;
            self.consecutive_losses = 0;
        } else {
            self.losing_trades += 1;
            self.consecutive_losses += 1;
        }

        info!(
            trade_pnl = format!("${pnl:.4}"),
            daily_pnl = format!("${:.4}", self.daily_pnl_usd),
            consecutive_losses = self.consecutive_losses,
            trades_today = self.trades_today,
            mint = %fill.mint,
            "fill processed"
        );

        // ── Check 1: Max Daily Loss (highest priority) ──────────
        if self.daily_pnl_usd <= MAX_DAILY_LOSS_USD {
            if !matches!(&self.state, CircuitState::Open { .. }) {
                let reason = format!(
                    "daily PnL ${:.4} breached limit ${:.2}",
                    self.daily_pnl_usd, MAX_DAILY_LOSS_USD,
                );
                error!(
                    daily_pnl = format!("${:.4}", self.daily_pnl_usd),
                    limit = format!("${MAX_DAILY_LOSS_USD:.2}"),
                    "MAX DAILY LOSS HIT — circuit breaker OPEN"
                );
                self.transition(CircuitState::Open { reason });
                return;
            }
        }

        // ── Check 2: Consecutive Losses ─────────────────────────
        if self.consecutive_losses >= MAX_CONSECUTIVE_LOSSES
            && self.state.is_closed()
        {
            let until = Instant::now() + COOLDOWN_DURATION;
            warn!(
                consecutive_losses = self.consecutive_losses,
                cooldown_mins = COOLDOWN_DURATION.as_secs() / 60,
                "consecutive loss limit hit — entering 1-hour cooldown"
            );
            self.transition(CircuitState::Cooldown {
                until,
                consecutive_losses: self.consecutive_losses,
            });
            return;
        }

        self.broadcast_snapshot();
    }

    // ─────────────────────────────────────────────────────────────
    // State Management
    // ─────────────────────────────────────────────────────────────

    /// Transition to a new circuit state and broadcast the snapshot.
    fn transition(&mut self, new_state: CircuitState) {
        info!(
            from = ?self.state,
            to = ?new_state,
            "circuit state transition"
        );
        self.state = new_state;
        self.broadcast_snapshot();
    }

    /// Broadcast the current risk snapshot to all subscribers.
    fn broadcast_snapshot(&self) {
        let snapshot = RiskSnapshot {
            state: self.state.clone(),
            daily_pnl_usd: self.daily_pnl_usd,
            consecutive_losses: self.consecutive_losses,
            trades_today: self.trades_today,
            winning_trades: self.winning_trades,
            losing_trades: self.losing_trades,
            trading_day: self.trading_day,
        };

        if self.risk_tx.send(Stamped::now(snapshot)).is_err() {
            debug!("risk_tx broadcast had no active receivers");
        }
    }

    /// If we're in Cooldown and the deadline has passed, decide next state.
    ///
    /// If the consecutive loss streak is still >= MAX during cooldown
    /// (no winning fill arrived), extend with a fresh cooldown rather
    /// than blindly resuming and immediately entering a new losing trade.
    fn maybe_expire_cooldown(&mut self) {
        if let CircuitState::Cooldown { until, .. } = &self.state {
            if Instant::now() >= *until {
                if self.consecutive_losses >= MAX_CONSECUTIVE_LOSSES {
                    let new_until = Instant::now() + COOLDOWN_DURATION;
                    warn!(
                        consecutive_losses = self.consecutive_losses,
                        "cooldown expired but loss streak still active — extending cooldown"
                    );
                    self.transition(CircuitState::Cooldown {
                        until: new_until,
                        consecutive_losses: self.consecutive_losses,
                    });
                } else {
                    info!("cooldown period expired — resuming normal operation");
                    self.transition(CircuitState::Closed);
                }
            }
        }
    }

    /// Roll daily counters at UTC midnight. If the circuit was Open
    /// due to a daily loss limit, reset to Closed for the new day.
    fn maybe_roll_day(&mut self) {
        let today = Utc::now().date_naive();
        if today == self.trading_day {
            return;
        }

        info!(
            prev_day = %self.trading_day,
            new_day = %today,
            final_pnl = format!("${:.4}", self.daily_pnl_usd),
            trades = self.trades_today,
            wins = self.winning_trades,
            losses = self.losing_trades,
            "rolling to new trading day — resetting daily counters"
        );

        self.trading_day = today;
        self.daily_pnl_usd = 0.0;
        self.trades_today = 0;
        self.winning_trades = 0;
        self.losing_trades = 0;
        // Consecutive loss streak intentionally persists across days.

        if matches!(&self.state, CircuitState::Open { .. }) {
            self.transition(CircuitState::Closed);
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    fn make_fill(pnl: f64) -> FillReport {
        FillReport {
            event: FillEventKind::PositionClosed,
            mint: "TestMint111111111111111111111111111111111111".into(),
            realized_pnl_usd: pnl,
            slot: 280_000_000,
            signature: "test_sig".into(),
        }
    }

    fn make_guard() -> RiskGuard {
        let (_fill_tx, fill_rx) = mpsc::channel(16);
        let (risk_tx, _risk_rx) = broadcast::channel(16);
        RiskGuard::new(fill_rx, risk_tx)
    }

    // ── Daily Loss Tracking ─────────────────────────────────────

    #[test]
    fn pnl_accumulates_correctly() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-5.0));
        guard.process_fill(&make_fill(3.0));
        guard.process_fill(&make_fill(-2.0));

        let expected = -5.0 + 3.0 + -2.0;
        assert!((guard.daily_pnl_usd - expected).abs() < f64::EPSILON);
        assert_eq!(guard.trades_today, 3);
        assert_eq!(guard.winning_trades, 1);
        assert_eq!(guard.losing_trades, 2);
    }

    #[test]
    fn daily_loss_triggers_open_state() {
        let mut guard = make_guard();

        guard.process_fill(&make_fill(-15.0));
        assert!(guard.state.is_closed(), "should still be closed at -$15");

        guard.process_fill(&make_fill(-6.0));
        // Cumulative: -$21 breaches -$20 limit.
        assert!(
            matches!(guard.state, CircuitState::Open { .. }),
            "should be Open after -$21 cumulative loss"
        );
    }

    #[test]
    fn daily_loss_exact_boundary_triggers() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-20.0));
        // Exactly -$20.00 should trigger (<= check).
        assert!(matches!(guard.state, CircuitState::Open { .. }));
    }

    #[test]
    fn open_state_persists_across_additional_fills() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-25.0));
        assert!(matches!(guard.state, CircuitState::Open { .. }));

        // Additional fills should not change state from Open.
        guard.process_fill(&make_fill(10.0));
        assert!(
            matches!(guard.state, CircuitState::Open { .. }),
            "Open should persist even with a winning fill"
        );
    }

    // ── Consecutive Loss Tracking ───────────────────────────────

    #[test]
    fn three_consecutive_losses_trigger_cooldown() {
        let mut guard = make_guard();

        guard.process_fill(&make_fill(-1.0));
        assert!(guard.state.is_closed());

        guard.process_fill(&make_fill(-1.0));
        assert!(guard.state.is_closed());

        guard.process_fill(&make_fill(-1.0));
        assert!(
            matches!(guard.state, CircuitState::Cooldown { .. }),
            "3 consecutive losses should trigger cooldown"
        );
    }

    #[test]
    fn winning_trade_resets_consecutive_count() {
        let mut guard = make_guard();

        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        assert_eq!(guard.consecutive_losses, 2);

        // Win resets the streak.
        guard.process_fill(&make_fill(1.0));
        assert_eq!(guard.consecutive_losses, 0);
        assert!(guard.state.is_closed());
    }

    #[test]
    fn breakeven_resets_consecutive_count() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        assert_eq!(guard.consecutive_losses, 2);

        // $0.00 PnL counts as non-loss (pnl >= 0.0).
        guard.process_fill(&make_fill(0.0));
        assert_eq!(guard.consecutive_losses, 0);
    }

    #[test]
    fn cooldown_has_correct_duration() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));

        if let CircuitState::Cooldown { until, consecutive_losses } = &guard.state {
            assert_eq!(*consecutive_losses, 3);
            // `until` should be ~1 hour from now.
            let remaining = *until - Instant::now();
            assert!(remaining.as_secs() > 3500 && remaining.as_secs() <= 3600);
        } else {
            panic!("expected Cooldown state");
        }
    }

    #[test]
    fn cooldown_does_not_re_enter_on_more_losses() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        assert!(matches!(guard.state, CircuitState::Cooldown { .. }));

        // A 4th loss while already in Cooldown should NOT re-trigger
        // (is_closed() returns false).
        guard.process_fill(&make_fill(-1.0));
        assert!(matches!(guard.state, CircuitState::Cooldown { .. }));
        assert_eq!(guard.consecutive_losses, 4);
    }

    #[test]
    fn expired_cooldown_re_extends_if_streak_active() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        assert!(matches!(guard.state, CircuitState::Cooldown { .. }));

        // Simulate cooldown expiry by setting `until` to the past.
        guard.state = CircuitState::Cooldown {
            until: Instant::now() - Duration::from_secs(1),
            consecutive_losses: 3,
        };

        // Should NOT go to Closed — streak is still >= 3.
        guard.maybe_expire_cooldown();
        assert!(
            matches!(guard.state, CircuitState::Cooldown { .. }),
            "should re-extend cooldown when streak is still active"
        );
    }

    #[test]
    fn expired_cooldown_resumes_if_streak_broken() {
        let mut guard = make_guard();
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));

        // A winning fill during cooldown breaks the streak.
        guard.process_fill(&make_fill(1.0));
        assert_eq!(guard.consecutive_losses, 0);

        // Simulate cooldown expiry.
        guard.state = CircuitState::Cooldown {
            until: Instant::now() - Duration::from_secs(1),
            consecutive_losses: 3,
        };

        guard.maybe_expire_cooldown();
        assert!(
            guard.state.is_closed(),
            "should resume Closed when streak was broken by a win"
        );
    }

    // ── Priority: Daily Loss > Consecutive Losses ───────────────

    #[test]
    fn daily_loss_escalates_from_cooldown_to_open() {
        let mut guard = make_guard();

        // Enter cooldown with 3 small losses.
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        guard.process_fill(&make_fill(-1.0));
        assert!(matches!(guard.state, CircuitState::Cooldown { .. }));

        // A large loss should escalate from Cooldown → Open.
        guard.process_fill(&make_fill(-18.0));
        assert!(
            matches!(guard.state, CircuitState::Open { .. }),
            "daily loss should escalate Cooldown to Open"
        );
    }

    // ── Day Rollover ────────────────────────────────────────────

    #[test]
    fn day_rollover_resets_counters() {
        let mut guard = make_guard();
        guard.daily_pnl_usd = -10.0;
        guard.trades_today = 5;
        guard.winning_trades = 2;
        guard.losing_trades = 3;

        // Simulate previous day.
        guard.trading_day = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();
        guard.maybe_roll_day();

        assert_eq!(guard.daily_pnl_usd, 0.0);
        assert_eq!(guard.trades_today, 0);
        assert_eq!(guard.winning_trades, 0);
        assert_eq!(guard.losing_trades, 0);
    }

    #[test]
    fn day_rollover_resets_open_to_closed() {
        let mut guard = make_guard();
        guard.state = CircuitState::Open {
            reason: "daily loss".into(),
        };
        guard.trading_day = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();

        guard.maybe_roll_day();
        assert!(guard.state.is_closed());
    }

    #[test]
    fn day_rollover_preserves_consecutive_losses() {
        let mut guard = make_guard();
        guard.consecutive_losses = 2;
        guard.trading_day = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();

        guard.maybe_roll_day();
        assert_eq!(
            guard.consecutive_losses, 2,
            "consecutive loss streak should persist across days"
        );
    }

    // ── CircuitState behavior ───────────────────────────────────

    #[test]
    fn closed_allows_trading() {
        assert!(CircuitState::Closed.allows_trading());
    }

    #[test]
    fn open_blocks_trading() {
        let state = CircuitState::Open {
            reason: "test".into(),
        };
        assert!(!state.allows_trading());
    }

    #[test]
    fn active_cooldown_blocks_trading() {
        let state = CircuitState::Cooldown {
            until: Instant::now() + Duration::from_secs(3600),
            consecutive_losses: 3,
        };
        assert!(!state.allows_trading());
    }

    #[test]
    fn expired_cooldown_allows_trading() {
        let state = CircuitState::Cooldown {
            until: Instant::now() - Duration::from_secs(1),
            consecutive_losses: 3,
        };
        assert!(state.allows_trading());
    }

    #[test]
    fn default_state_is_closed() {
        assert!(CircuitState::default().is_closed());
    }
}
