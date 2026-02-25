// ─────────────────────────────────────────────────────────────────
// bot-core/src/persistence/state.rs
// Crash-recovery state persistence via atomic JSON file writes.
//
// Ensures the bot remembers active positions, daily PnL, and
// consecutive loss count across restarts. State is saved after
// every mutation via a write-to-tmp + rename pattern to prevent
// corruption if the process crashes mid-write.
//
// Load order on startup:
//   1. Try reading bot_state.json
//   2. If corrupted → rename to .corrupt backup, start fresh
//   3. If missing → start with defaults
//   4. If loaded → check trading_day vs today, roll if needed
//
// SAFETY:
//   - Atomic save: write temp file, then rename (POSIX guarantees).
//   - Corrupted state never blocks startup — backed up and reset.
//   - All f64 fields are finite in normal operation (no NaN/Inf).
// ─────────────────────────────────────────────────────────────────

use std::path::{Path, PathBuf};
use chrono::{NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use tracing::{debug, error, info, warn};

use crate::error::{BotError, BotResult};

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

const DEFAULT_STATE_FILE: &str = "bot_state.json";
const BACKUP_STATE_FILE_EXT: &str = "json.bak";

/// Hard ceiling on SOL risked in a single trade. Prevents a bug in
/// position sizing from draining the wallet in one shot.
const MAX_SOL_PER_TRADE: f64 = 0.5;

/// Maximum number of positions the bot may hold simultaneously.
/// Limits total capital at risk to MAX_CONCURRENT * MAX_SOL_PER_TRADE.
const MAX_CONCURRENT_POSITIONS: usize = 3;

/// Maximum trades the bot may execute in a single UTC day.
/// Prevents runaway loops from burning the wallet on gas fees.
const MAX_TRADES_PER_DAY: u32 = 30;

// ═══════════════════════════════════════════════════════════════════
// Position Tracking
// ═══════════════════════════════════════════════════════════════════

/// Lifecycle phase of an active position, matching the Monitor Agent's
/// exit management strategy.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum PositionPhase {
    /// Full position held, initial stop-loss at -12%.
    Initial,
    /// +19% gain hit: 50% sold, stop moved to breakeven.
    HouseMoney,
    /// Remaining 50%: 15% trailing stop ratcheting up.
    Trailing {
        /// Current trailing stop price in SOL.
        stop_price_sol: f64,
    },
}

/// A single open position tracked for crash recovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivePosition {
    /// Token mint address.
    pub mint: String,
    /// Entry price in SOL per token.
    pub entry_price_sol: f64,
    /// Token quantity held (current, after any partial sells).
    pub quantity: f64,
    /// Slot at which the entry was confirmed.
    pub entry_slot: u64,
    /// On-chain signature of the entry transaction.
    pub entry_signature: String,
    /// Current stop-loss as a percentage below entry (e.g. 0.12 = 12%).
    pub stop_loss_pct: f64,
    /// Current lifecycle phase.
    pub phase: PositionPhase,
}

// ═══════════════════════════════════════════════════════════════════
// Persisted State
// ═══════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotState {
    /// Currently open positions.
    pub active_positions: Vec<ActivePosition>,
    /// Cumulative realized PnL for the current UTC trading day.
    pub daily_pnl_usd: f64,
    /// Current consecutive loss streak (persists across days).
    pub consecutive_losses: u32,
    /// Total trades executed today.
    pub trades_today: u32,
    /// Winning trades today.
    pub winning_trades: u32,
    /// Losing trades today.
    pub losing_trades: u32,
    /// Current UTC trading day (for rollover detection).
    pub trading_day: NaiveDate,
    /// Lifetime trade counter (never resets).
    pub total_lifetime_trades: u64,
    /// Unix timestamp of the last successful save.
    pub last_save_timestamp: i64,
}

impl Default for BotState {
    fn default() -> Self {
        Self {
            active_positions: Vec::new(),
            daily_pnl_usd: 0.0,
            consecutive_losses: 0,
            trades_today: 0,
            winning_trades: 0,
            losing_trades: 0,
            trading_day: Utc::now().date_naive(),
            total_lifetime_trades: 0,
            last_save_timestamp: 0,
        }
    }
}

// ═══════════════════════════════════════════════════════════════════
// StateManager
// ═══════════════════════════════════════════════════════════════════

pub struct StateManager {
    path: PathBuf,
    state: BotState,
}

impl StateManager {
    /// Load state from disk (or create defaults). Handles corruption
    /// gracefully by backing up the bad file and starting fresh.
    pub fn new(state_dir: &Path) -> BotResult<Self> {
        std::fs::create_dir_all(state_dir)?;

        let path = state_dir.join(DEFAULT_STATE_FILE);
        let backup_path = path.with_extension(BACKUP_STATE_FILE_EXT);
        let state = if path.exists() {
            match Self::load_from_disk(&path) {
                Ok(s) => s,
                Err(e) => {
                    error!(
                        error = %e,
                        path = %path.display(),
                        "state file corrupted — backing up and starting fresh"
                    );
                    let backup = path.with_extension("json.corrupt");
                    if let Err(rename_err) = std::fs::rename(&path, &backup) {
                        warn!(error = %rename_err, "failed to rename corrupt state file");
                    }
                    BotState::default()
                }
            }
        } else if backup_path.exists() {
            warn!(
                path = %path.display(),
                backup = %backup_path.display(),
                "primary state missing — attempting recovery from backup"
            );
            match Self::load_from_disk(&backup_path) {
                Ok(s) => {
                    // Best-effort restore of primary state file name.
                    let _ = std::fs::rename(&backup_path, &path);
                    s
                }
                Err(e) => {
                    error!(
                        error = %e,
                        backup = %backup_path.display(),
                        "backup state corrupted — starting fresh"
                    );
                    BotState::default()
                }
            }
        } else {
            info!(path = %path.display(), "no state file found — starting fresh");
            BotState::default()
        };

        let mut mgr = Self { path, state };
        mgr.maybe_roll_day()?;
        Ok(mgr)
    }

    /// Immutable reference to the current state.
    pub fn state(&self) -> &BotState {
        &self.state
    }

    /// Mutable reference for direct state manipulation.
    /// Caller is responsible for calling `save()` after changes.
    pub fn state_mut(&mut self) -> &mut BotState {
        &mut self.state
    }

    // ─────────────────────────────────────────────────────────────
    // Persistence
    // ─────────────────────────────────────────────────────────────

    /// Atomically persist the current state to disk.
    ///
    /// Writes to a `.tmp` file first, then renames to the final path.
    /// If the process crashes between the write and the rename, the
    /// previous valid state file remains intact.
    pub fn save(&mut self) -> BotResult<()> {
        self.state.last_save_timestamp = Utc::now().timestamp();

        let json = serde_json::to_string_pretty(&self.state)
            .map_err(|e| BotError::Serialization(format!("state serialize: {e}")))?;

        let tmp_path = self.path.with_extension("json.tmp");
        std::fs::write(&tmp_path, json.as_bytes())?;

        // On Windows, rename fails if the target already exists.
        // Create a backup first and attempt rollback on failure.
        // On POSIX this branch is skipped because rename is atomic.
        if cfg!(windows) && self.path.exists() {
            let backup_path = self.path.with_extension(BACKUP_STATE_FILE_EXT);
            if let Err(e) = std::fs::copy(&self.path, &backup_path) {
                warn!(error = %e, "failed to create state backup before replace");
            }

            if let Err(e) = std::fs::remove_file(&self.path) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(BotError::Io(e));
            }

            if let Err(e) = std::fs::rename(&tmp_path, &self.path) {
                // Best-effort rollback from backup if replacement failed.
                if backup_path.exists() {
                    let _ = std::fs::rename(&backup_path, &self.path);
                }
                return Err(BotError::Io(e));
            }

            let _ = std::fs::remove_file(&backup_path);
        } else {
            std::fs::rename(&tmp_path, &self.path)?;
        }

        debug!(
            positions = self.state.active_positions.len(),
            daily_pnl = format!("${:.4}", self.state.daily_pnl_usd),
            trades_today = self.state.trades_today,
            "state persisted to disk"
        );

        Ok(())
    }

    fn load_from_disk(path: &Path) -> BotResult<BotState> {
        let contents = std::fs::read_to_string(path)?;
        let state: BotState = serde_json::from_str(&contents)?;

        Self::validate_state(&state)?;

        info!(
            positions = state.active_positions.len(),
            daily_pnl = format!("${:.4}", state.daily_pnl_usd),
            consecutive_losses = state.consecutive_losses,
            trading_day = %state.trading_day,
            lifetime_trades = state.total_lifetime_trades,
            "state restored from disk"
        );

        Ok(state)
    }

    /// Reject deserialized state that contains NaN or Inf in f64 fields.
    /// These values can silently propagate and corrupt downstream math
    /// (PnL calculations, stop-loss comparisons, etc.).
    fn validate_state(state: &BotState) -> BotResult<()> {
        if !state.daily_pnl_usd.is_finite() {
            return Err(BotError::Serialization(format!(
                "daily_pnl_usd is not finite: {}",
                state.daily_pnl_usd
            )));
        }

        for (i, pos) in state.active_positions.iter().enumerate() {
            if !pos.entry_price_sol.is_finite() {
                return Err(BotError::Serialization(format!(
                    "position[{}].entry_price_sol is not finite: {}",
                    i, pos.entry_price_sol
                )));
            }
            if !pos.quantity.is_finite() || pos.quantity < 0.0 {
                return Err(BotError::Serialization(format!(
                    "position[{}].quantity is invalid: {}",
                    i, pos.quantity
                )));
            }
            if !pos.stop_loss_pct.is_finite() {
                return Err(BotError::Serialization(format!(
                    "position[{}].stop_loss_pct is not finite: {}",
                    i, pos.stop_loss_pct
                )));
            }
            if let PositionPhase::Trailing { stop_price_sol } = pos.phase {
                if !stop_price_sol.is_finite() {
                    return Err(BotError::Serialization(format!(
                        "position[{}].trailing.stop_price_sol is not finite: {}",
                        i, stop_price_sol
                    )));
                }
            }
        }

        Ok(())
    }

    // ─────────────────────────────────────────────────────────────
    // Position Management
    // ─────────────────────────────────────────────────────────────

    /// Register a new active position and persist immediately.
    ///
    /// Enforces hard safety limits:
    ///   - Max SOL per trade (prevents wallet drain)
    ///   - Max concurrent positions (caps total exposure)
    ///   - No duplicate mints (prevents double-entry)
    ///   - Valid numeric fields (no NaN/Inf/negative)
    ///   - Daily trade cap (prevents runaway bot)
    pub fn add_position(&mut self, pos: ActivePosition) -> BotResult<()> {
        // ── Guard: daily trade cap ──────────────────────────────
        if self.state.trades_today >= MAX_TRADES_PER_DAY {
            warn!(
                trades_today = self.state.trades_today,
                limit = MAX_TRADES_PER_DAY,
                "BLOCKED: daily trade limit reached"
            );
            return Err(BotError::ExecutionGuardTripped {
                guard: format!(
                    "daily trade cap: {}/{} trades",
                    self.state.trades_today, MAX_TRADES_PER_DAY
                ),
            });
        }

        // ── Guard: concurrent position limit ────────────────────
        if self.state.active_positions.len() >= MAX_CONCURRENT_POSITIONS {
            warn!(
                current = self.state.active_positions.len(),
                max = MAX_CONCURRENT_POSITIONS,
                "BLOCKED: max concurrent positions reached"
            );
            return Err(BotError::PositionLimitReached {
                current: self.state.active_positions.len(),
                max: MAX_CONCURRENT_POSITIONS,
            });
        }

        // ── Guard: no duplicate mints ───────────────────────────
        if self.state.active_positions.iter().any(|p| p.mint == pos.mint) {
            warn!(
                mint = %pos.mint,
                "BLOCKED: position already exists for this mint"
            );
            return Err(BotError::ExecutionGuardTripped {
                guard: format!("duplicate position for mint {}", pos.mint),
            });
        }

        // ── Guard: validate numeric fields ──────────────────────
        if !pos.entry_price_sol.is_finite() || pos.entry_price_sol <= 0.0 {
            return Err(BotError::ExecutionGuardTripped {
                guard: format!(
                    "invalid entry_price_sol: {}",
                    pos.entry_price_sol
                ),
            });
        }
        if !pos.quantity.is_finite() || pos.quantity <= 0.0 {
            return Err(BotError::ExecutionGuardTripped {
                guard: format!("invalid quantity: {}", pos.quantity),
            });
        }
        if !pos.stop_loss_pct.is_finite()
            || pos.stop_loss_pct <= 0.0
            || pos.stop_loss_pct > 1.0
        {
            return Err(BotError::ExecutionGuardTripped {
                guard: format!(
                    "invalid stop_loss_pct: {} (must be 0.0 < x <= 1.0)",
                    pos.stop_loss_pct
                ),
            });
        }

        // ── Guard: max SOL per trade ────────────────────────────
        let trade_sol = pos.entry_price_sol * pos.quantity;
        if !trade_sol.is_finite() || trade_sol > MAX_SOL_PER_TRADE {
            error!(
                trade_sol = format!("{trade_sol:.6} SOL"),
                limit = format!("{MAX_SOL_PER_TRADE:.2} SOL"),
                mint = %pos.mint,
                "BLOCKED: trade exceeds max SOL per trade — WALLET PROTECTION"
            );
            return Err(BotError::ExecutionGuardTripped {
                guard: format!(
                    "trade size {trade_sol:.6} SOL exceeds limit {MAX_SOL_PER_TRADE:.2} SOL"
                ),
            });
        }

        info!(
            mint = %pos.mint,
            entry_price = format!("{:.8} SOL", pos.entry_price_sol),
            quantity = pos.quantity,
            trade_sol = format!("{trade_sol:.6} SOL"),
            "position opened — persisting"
        );
        self.state.active_positions.push(pos);
        self.save()
    }

    /// Remove and return a position by mint, persisting if found.
    pub fn remove_position(&mut self, mint: &str) -> BotResult<Option<ActivePosition>> {
        let idx = self
            .state
            .active_positions
            .iter()
            .position(|p| p.mint == mint);

        let removed = idx.map(|i| self.state.active_positions.remove(i));

        if let Some(ref pos) = removed {
            info!(mint = %pos.mint, "position closed — persisting");
            self.save()?;
        }

        Ok(removed)
    }

    /// Update the phase of an existing position (e.g. Initial → HouseMoney).
    pub fn update_position_phase(
        &mut self,
        mint: &str,
        new_phase: PositionPhase,
    ) -> BotResult<bool> {
        if let Some(pos) = self
            .state
            .active_positions
            .iter_mut()
            .find(|p| p.mint == mint)
        {
            debug!(
                mint = %mint,
                old_phase = ?pos.phase,
                new_phase = ?new_phase,
                "position phase transition"
            );
            pos.phase = new_phase;
            self.save()?;
            Ok(true)
        } else {
            warn!(mint = %mint, "update_position_phase: no active position found");
            Ok(false)
        }
    }

    /// Update the quantity for a position (after a partial sell).
    ///
    /// Validates that the new quantity is finite and non-negative.
    /// A quantity of 0.0 is allowed (position fully closed but not yet removed).
    pub fn update_position_quantity(
        &mut self,
        mint: &str,
        new_quantity: f64,
    ) -> BotResult<bool> {
        if !new_quantity.is_finite() || new_quantity < 0.0 {
            return Err(BotError::ExecutionGuardTripped {
                guard: format!(
                    "invalid new_quantity {new_quantity} for mint {mint}"
                ),
            });
        }

        if let Some(pos) = self
            .state
            .active_positions
            .iter_mut()
            .find(|p| p.mint == mint)
        {
            debug!(
                mint = %mint,
                old_qty = pos.quantity,
                new_qty = new_quantity,
                "position quantity updated"
            );
            pos.quantity = new_quantity;
            self.save()?;
            Ok(true)
        } else {
            warn!(mint = %mint, "update_position_quantity: no active position found");
            Ok(false)
        }
    }

    /// Get all active positions (immutable snapshot).
    pub fn active_positions(&self) -> &[ActivePosition] {
        &self.state.active_positions
    }

    // ─────────────────────────────────────────────────────────────
    // Trade Recording
    // ─────────────────────────────────────────────────────────────

    /// Record a completed trade's PnL. Updates daily counters,
    /// consecutive loss tracking, and lifetime stats.
    pub fn record_trade(&mut self, pnl_usd: f64) -> BotResult<()> {
        if !pnl_usd.is_finite() {
            return Err(BotError::ExecutionGuardTripped {
                guard: format!("invalid PnL value: {pnl_usd}"),
            });
        }
        self.state.daily_pnl_usd += pnl_usd;
        self.state.trades_today += 1;
        self.state.total_lifetime_trades += 1;

        if pnl_usd >= 0.0 {
            self.state.winning_trades += 1;
            self.state.consecutive_losses = 0;
        } else {
            self.state.losing_trades += 1;
            self.state.consecutive_losses += 1;
        }

        info!(
            pnl = format!("${pnl_usd:.4}"),
            daily_pnl = format!("${:.4}", self.state.daily_pnl_usd),
            consecutive_losses = self.state.consecutive_losses,
            trades_today = self.state.trades_today,
            "trade recorded — persisting"
        );

        self.save()
    }

    // ─────────────────────────────────────────────────────────────
    // Day Rollover
    // ─────────────────────────────────────────────────────────────

    /// Check if the UTC day has changed; if so, reset daily counters.
    /// Returns `Ok(true)` if a rollover occurred.
    pub fn maybe_roll_day(&mut self) -> BotResult<bool> {
        let today = Utc::now().date_naive();
        if today == self.state.trading_day {
            return Ok(false);
        }

        info!(
            prev_day = %self.state.trading_day,
            new_day = %today,
            final_pnl = format!("${:.4}", self.state.daily_pnl_usd),
            trades = self.state.trades_today,
            "day rollover — resetting daily counters"
        );

        self.state.trading_day = today;
        self.state.daily_pnl_usd = 0.0;
        self.state.trades_today = 0;
        self.state.winning_trades = 0;
        self.state.losing_trades = 0;
        // consecutive_losses intentionally persists across days.

        self.save()?;
        Ok(true)
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn temp_state_dir() -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir()
            .join("oyster_bot_test")
            .join(format!("state_{}_{}", std::process::id(), nanos));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn sample_position(mint: &str) -> ActivePosition {
        ActivePosition {
            mint: mint.into(),
            entry_price_sol: 0.00042,
            quantity: 1_000.0, // 0.42 SOL total — under MAX_SOL_PER_TRADE
            entry_slot: 280_000_000,
            entry_signature: "sig_test".into(),
            stop_loss_pct: 0.12,
            phase: PositionPhase::Initial,
        }
    }

    // ── Lifecycle ───────────────────────────────────────────────

    #[test]
    fn creates_fresh_state_when_no_file() {
        let dir = temp_state_dir();
        let mgr = StateManager::new(&dir).unwrap();

        assert!(mgr.state().active_positions.is_empty());
        assert_eq!(mgr.state().daily_pnl_usd, 0.0);
        assert_eq!(mgr.state().consecutive_losses, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn save_and_reload_round_trip() {
        let dir = temp_state_dir();

        {
            let mut mgr = StateManager::new(&dir).unwrap();
            mgr.add_position(sample_position("MintA")).unwrap();
            mgr.record_trade(-5.0).unwrap();
            mgr.record_trade(-3.0).unwrap();
        }

        {
            let mgr = StateManager::new(&dir).unwrap();
            assert_eq!(mgr.state().active_positions.len(), 1);
            assert_eq!(mgr.state().active_positions[0].mint, "MintA");
            assert!((mgr.state().daily_pnl_usd - (-8.0)).abs() < f64::EPSILON);
            assert_eq!(mgr.state().consecutive_losses, 2);
            assert_eq!(mgr.state().total_lifetime_trades, 2);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn handles_corrupt_state_gracefully() {
        let dir = temp_state_dir();
        std::fs::create_dir_all(&dir).unwrap();

        let path = dir.join(DEFAULT_STATE_FILE);
        std::fs::write(&path, "{ this is not valid json }}}").unwrap();

        let mgr = StateManager::new(&dir).unwrap();
        assert!(mgr.state().active_positions.is_empty());

        let corrupt_backup = dir.join("bot_state.json.corrupt");
        assert!(corrupt_backup.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Position Management ─────────────────────────────────────

    #[test]
    fn add_and_remove_positions() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.add_position(sample_position("Mint1")).unwrap();
        mgr.add_position(sample_position("Mint2")).unwrap();
        assert_eq!(mgr.active_positions().len(), 2);

        let removed = mgr.remove_position("Mint1").unwrap();
        assert!(removed.is_some());
        assert_eq!(removed.unwrap().mint, "Mint1");
        assert_eq!(mgr.active_positions().len(), 1);

        let not_found = mgr.remove_position("NonExistent").unwrap();
        assert!(not_found.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn update_position_phase() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.add_position(sample_position("Mint1")).unwrap();
        assert_eq!(mgr.active_positions()[0].phase, PositionPhase::Initial);

        let updated = mgr
            .update_position_phase("Mint1", PositionPhase::HouseMoney)
            .unwrap();
        assert!(updated);
        assert_eq!(mgr.active_positions()[0].phase, PositionPhase::HouseMoney);

        let trailing = PositionPhase::Trailing {
            stop_price_sol: 0.00055,
        };
        mgr.update_position_phase("Mint1", trailing).unwrap();
        assert!(matches!(
            mgr.active_positions()[0].phase,
            PositionPhase::Trailing { .. }
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn update_nonexistent_position_returns_false() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        let updated = mgr
            .update_position_phase("NoSuchMint", PositionPhase::HouseMoney)
            .unwrap();
        assert!(!updated);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Trade Recording ─────────────────────────────────────────

    #[test]
    fn pnl_accumulates() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.record_trade(-5.0).unwrap();
        mgr.record_trade(3.0).unwrap();
        mgr.record_trade(-2.5).unwrap();

        let s = mgr.state();
        assert!((s.daily_pnl_usd - (-4.5)).abs() < f64::EPSILON);
        assert_eq!(s.trades_today, 3);
        assert_eq!(s.winning_trades, 1);
        assert_eq!(s.losing_trades, 2);
        assert_eq!(s.total_lifetime_trades, 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn consecutive_losses_track_correctly() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.record_trade(-1.0).unwrap();
        mgr.record_trade(-1.0).unwrap();
        assert_eq!(mgr.state().consecutive_losses, 2);

        mgr.record_trade(1.0).unwrap();
        assert_eq!(mgr.state().consecutive_losses, 0);

        mgr.record_trade(-1.0).unwrap();
        assert_eq!(mgr.state().consecutive_losses, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn breakeven_resets_consecutive() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.record_trade(-1.0).unwrap();
        mgr.record_trade(-1.0).unwrap();
        mgr.record_trade(0.0).unwrap();
        assert_eq!(mgr.state().consecutive_losses, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Day Rollover ────────────────────────────────────────────

    #[test]
    fn day_rollover_resets_daily_counters() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.record_trade(-10.0).unwrap();
        mgr.record_trade(5.0).unwrap();

        mgr.state_mut().trading_day = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();
        let rolled = mgr.maybe_roll_day().unwrap();
        assert!(rolled);

        let s = mgr.state();
        assert_eq!(s.daily_pnl_usd, 0.0);
        assert_eq!(s.trades_today, 0);
        assert_eq!(s.winning_trades, 0);
        assert_eq!(s.losing_trades, 0);
        assert_eq!(s.total_lifetime_trades, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn day_rollover_preserves_consecutive_losses() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.record_trade(-1.0).unwrap();
        mgr.record_trade(-1.0).unwrap();
        mgr.state_mut().trading_day = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();

        mgr.maybe_roll_day().unwrap();
        assert_eq!(
            mgr.state().consecutive_losses, 2,
            "consecutive losses must persist across days"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn no_rollover_same_day() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.record_trade(-5.0).unwrap();
        let rolled = mgr.maybe_roll_day().unwrap();
        assert!(!rolled);
        assert!((mgr.state().daily_pnl_usd - (-5.0)).abs() < f64::EPSILON);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Serialization ───────────────────────────────────────────

    #[test]
    fn position_phase_serializes_correctly() {
        let initial = PositionPhase::Initial;
        let json = serde_json::to_string(&initial).unwrap();
        let deserialized: PositionPhase = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized, PositionPhase::Initial);

        let trailing = PositionPhase::Trailing {
            stop_price_sol: 0.00055,
        };
        let json = serde_json::to_string(&trailing).unwrap();
        let deserialized: PositionPhase = serde_json::from_str(&json).unwrap();
        if let PositionPhase::Trailing { stop_price_sol } = deserialized {
            assert!((stop_price_sol - 0.00055).abs() < f64::EPSILON);
        } else {
            panic!("expected Trailing variant");
        }
    }

    #[test]
    fn full_state_round_trip_via_json() {
        let state = BotState {
            active_positions: vec![ActivePosition {
                mint: "TestMint".into(),
                entry_price_sol: 0.001,
                quantity: 500_000.0,
                entry_slot: 100,
                entry_signature: "sig".into(),
                stop_loss_pct: 0.12,
                phase: PositionPhase::HouseMoney,
            }],
            daily_pnl_usd: -12.5,
            consecutive_losses: 2,
            trades_today: 5,
            winning_trades: 3,
            losing_trades: 2,
            trading_day: NaiveDate::from_ymd_opt(2026, 2, 24).unwrap(),
            total_lifetime_trades: 42,
            last_save_timestamp: 1700000000,
        };

        let json = serde_json::to_string_pretty(&state).unwrap();
        let restored: BotState = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.active_positions.len(), 1);
        assert_eq!(restored.active_positions[0].mint, "TestMint");
        assert!((restored.daily_pnl_usd - (-12.5)).abs() < f64::EPSILON);
        assert_eq!(restored.consecutive_losses, 2);
        assert_eq!(restored.total_lifetime_trades, 42);
    }

    // ── Safety Guardrail Tests ───────────────────────────────────

    #[test]
    fn rejects_oversized_trade() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        let oversized = ActivePosition {
            mint: "BigMint".into(),
            entry_price_sol: 1.0,
            quantity: 1_000_000.0, // 1M SOL — way over limit
            entry_slot: 100,
            entry_signature: "sig".into(),
            stop_loss_pct: 0.12,
            phase: PositionPhase::Initial,
        };

        let result = mgr.add_position(oversized);
        assert!(result.is_err(), "should reject trade exceeding MAX_SOL_PER_TRADE");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_duplicate_mint() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.add_position(sample_position("DupMint")).unwrap();
        let result = mgr.add_position(sample_position("DupMint"));
        assert!(result.is_err(), "should reject duplicate mint entry");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_invalid_entry_price() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        let mut pos = sample_position("BadPrice");
        pos.entry_price_sol = -0.001;
        assert!(mgr.add_position(pos).is_err());

        let mut pos2 = sample_position("NanPrice");
        pos2.entry_price_sol = f64::NAN;
        assert!(mgr.add_position(pos2).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_invalid_stop_loss() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        let mut pos = sample_position("NoSL");
        pos.stop_loss_pct = 0.0; // No stop loss = wallet drain risk
        assert!(mgr.add_position(pos).is_err());

        let mut pos2 = sample_position("HugeSL");
        pos2.stop_loss_pct = 1.5; // 150% makes no sense
        assert!(mgr.add_position(pos2).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_concurrent_position_overflow() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        for i in 0..MAX_CONCURRENT_POSITIONS {
            mgr.add_position(sample_position(&format!("Mint{i}"))).unwrap();
        }

        let result = mgr.add_position(sample_position("MintExtra"));
        assert!(result.is_err(), "should reject beyond MAX_CONCURRENT_POSITIONS");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_nan_pnl() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        let result = mgr.record_trade(f64::NAN);
        assert!(result.is_err(), "should reject NaN PnL");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_invalid_quantity_update() {
        let dir = temp_state_dir();
        let mut mgr = StateManager::new(&dir).unwrap();

        mgr.add_position(sample_position("Mint1")).unwrap();

        assert!(mgr.update_position_quantity("Mint1", -100.0).is_err());
        assert!(mgr.update_position_quantity("Mint1", f64::NAN).is_err());
        assert!(mgr.update_position_quantity("Mint1", f64::INFINITY).is_err());

        // Valid update should work
        assert!(mgr.update_position_quantity("Mint1", 500.0).unwrap());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
