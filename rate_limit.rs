// ─────────────────────────────────────────────────────────────────
// bot-core/src/rate_limit.rs
// Token-bucket rate limiter for Helius / RPC call protection.
//
// Design:
//   - Shared via Arc<RateLimiter> across all agent tasks
//   - Async-aware: callers `acquire().await` before every RPC call
//   - If the bucket is drained, callers sleep until refill — never 429
//   - Configurable burst capacity and sustained rate
// ─────────────────────────────────────────────────────────────────

use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{Duration, Instant};
use tracing::{debug, warn};

use crate::error::{BotError, BotResult};

/// Configuration for a token-bucket rate limiter.
#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    /// Maximum tokens in the bucket (burst capacity).
    pub burst: u32,
    /// Tokens added per second (sustained throughput).
    pub refill_per_sec: f64,
    /// Human-readable label for logging.
    pub label: String,
}

impl RateLimitConfig {
    /// Helius free tier: 10 RPS sustained, 30 burst.
    pub fn helius_free() -> Self {
        Self {
            burst: 30,
            refill_per_sec: 10.0,
            label: "helius-free".into(),
        }
    }

    /// Helius developer tier: 50 RPS sustained, 100 burst.
    pub fn helius_developer() -> Self {
        Self {
            burst: 100,
            refill_per_sec: 50.0,
            label: "helius-dev".into(),
        }
    }

    /// Helius business tier: 200 RPS sustained, 500 burst.
    pub fn helius_business() -> Self {
        Self {
            burst: 500,
            refill_per_sec: 200.0,
            label: "helius-biz".into(),
        }
    }

    /// Conservative fallback — used when we don't know the tier.
    pub fn conservative() -> Self {
        Self {
            burst: 10,
            refill_per_sec: 5.0,
            label: "conservative".into(),
        }
    }
}

/// Internal mutable state behind the Mutex.
struct BucketState {
    tokens: f64,
    last_refill: Instant,
}

/// A token-bucket rate limiter safe for concurrent async use.
///
/// Clone-cheap: inner state is `Arc<Mutex<...>>`.
#[derive(Clone)]
pub struct RateLimiter {
    config: RateLimitConfig,
    state: Arc<Mutex<BucketState>>,
}

impl RateLimiter {
    pub fn new(config: RateLimitConfig) -> Self {
        let state = BucketState {
            tokens: config.burst as f64,
            last_refill: Instant::now(),
        };
        Self {
            config,
            state: Arc::new(Mutex::new(state)),
        }
    }

    /// Acquire one token. Sleeps if the bucket is empty.
    ///
    /// Returns `Ok(wait_duration)` — zero if no wait was needed.
    /// Returns `Err(BotError::Timeout)` if wait would exceed `max_wait`.
    pub async fn acquire(&self, max_wait: Duration) -> BotResult<Duration> {
        self.acquire_n(1, max_wait).await
    }

    /// Acquire `n` tokens (for batch RPC calls).
    pub async fn acquire_n(&self, n: u32, max_wait: Duration) -> BotResult<Duration> {
        let needed = n as f64;
        let mut total_waited = Duration::ZERO;

        loop {
            let sleep_dur = {
                let mut state = self.state.lock().await;
                self.refill(&mut state);

                if state.tokens >= needed {
                    state.tokens -= needed;
                    debug!(
                        limiter = %self.config.label,
                        tokens_remaining = state.tokens as u32,
                        acquired = n,
                        waited_ms = total_waited.as_millis(),
                        "rate limiter: acquired"
                    );
                    return Ok(total_waited);
                }

                // Calculate how long until enough tokens are available.
                let deficit = needed - state.tokens;
                let wait_secs = deficit / self.config.refill_per_sec;
                Duration::from_secs_f64(wait_secs)
            };
            // Lock released here — other tasks can proceed.

            if total_waited + sleep_dur > max_wait {
                warn!(
                    limiter = %self.config.label,
                    deficit_tokens = n,
                    max_wait_ms = max_wait.as_millis(),
                    "rate limiter: would exceed max_wait, aborting"
                );
                return Err(BotError::Timeout {
                    ms: max_wait.as_millis() as u64,
                    operation: format!(
                        "rate_limit/{}: acquire {} tokens",
                        self.config.label, n
                    ),
                });
            }

            debug!(
                limiter = %self.config.label,
                sleep_ms = sleep_dur.as_millis(),
                "rate limiter: bucket empty, sleeping"
            );
            tokio::time::sleep(sleep_dur).await;
            total_waited += sleep_dur;
        }
    }

    /// Try to acquire without sleeping. Returns `true` if acquired.
    pub async fn try_acquire(&self) -> bool {
        let mut state = self.state.lock().await;
        self.refill(&mut state);
        if state.tokens >= 1.0 {
            state.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Current number of available tokens (for metrics/logging).
    pub async fn available(&self) -> u32 {
        let mut state = self.state.lock().await;
        self.refill(&mut state);
        state.tokens as u32
    }

    /// Refill tokens based on elapsed time since last refill.
    fn refill(&self, state: &mut BucketState) {
        let now = Instant::now();
        let elapsed = now.duration_since(state.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            let added = elapsed * self.config.refill_per_sec;
            state.tokens = (state.tokens + added).min(self.config.burst as f64);
            state.last_refill = now;
        }
    }
}

impl std::fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RateLimiter")
            .field("label", &self.config.label)
            .field("burst", &self.config.burst)
            .field("refill_per_sec", &self.config.refill_per_sec)
            .finish()
    }
}

// ── Tests ───────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn acquire_within_burst() {
        let rl = RateLimiter::new(RateLimitConfig {
            burst: 5,
            refill_per_sec: 10.0,
            label: "test".into(),
        });
        // Should succeed 5 times without waiting.
        for _ in 0..5 {
            let waited = rl.acquire(Duration::from_secs(1)).await;
            assert!(waited.is_ok());
            assert!(waited.as_ref().ok().map_or(false, |d| d.is_zero()));
        }
    }

    #[tokio::test]
    async fn acquire_blocks_when_empty() {
        let rl = RateLimiter::new(RateLimitConfig {
            burst: 1,
            refill_per_sec: 100.0, // fast refill for test speed
            label: "test".into(),
        });
        // Drain the bucket.
        let _ = rl.acquire(Duration::from_secs(1)).await;
        // Next acquire must wait.
        let waited = rl.acquire(Duration::from_secs(1)).await;
        assert!(waited.is_ok());
        // Should have waited > 0ms.
        assert!(waited.as_ref().ok().map_or(true, |d| !d.is_zero()));
    }

    #[tokio::test]
    async fn timeout_when_max_wait_exceeded() {
        let rl = RateLimiter::new(RateLimitConfig {
            burst: 1,
            refill_per_sec: 0.1, // very slow — 1 token per 10 seconds
            label: "test".into(),
        });
        let _ = rl.acquire(Duration::from_secs(30)).await;
        // Ask for 10 tokens with only 50ms patience.
        let result = rl.acquire_n(10, Duration::from_millis(50)).await;
        assert!(result.is_err());
    }
}
