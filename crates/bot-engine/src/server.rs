// ─────────────────────────────────────────────────────────────────
// bot-engine/src/server.rs
// Axum HTTP server receiving Helius Webhook POST requests.
//
// Helius pushes mint events via webhooks. This server:
//   1. Authenticates the Authorization header against a shared secret.
//   2. Parses the body into Vec<WebhookMintEvent> (batched or single).
//   3. Forwards each event to the regime pipeline via webhook_tx.
//
// The Regime Agent consumes webhook_tx, runs classification, and
// broadcasts RegimeState to regime_tx on the AgentBus.
//
// SAFETY:
//   - Non-200 responses trigger Helius retry (at-least-once delivery).
//   - try_send is used to avoid blocking the HTTP thread; if the
//     channel is full, 503 is returned so Helius retries later.
//   - Unknown/malformed payloads return 400, not 500, to prevent
//     infinite retry loops on permanently bad data.
//
// DEPENDENCY: axum = "0.8" (add to bot-engine/Cargo.toml)
// ─────────────────────────────────────────────────────────────────

use std::sync::Arc;
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use bot_core::error::{BotError, BotResult};
use bot_core::helius::types::WebhookMintEvent;

// ═══════════════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════════════

/// Webhook channel depth — absorbs bursts while the Regime Agent
/// processes events sequentially. 256 events ≈ a few seconds of
/// back-to-back launches without dropping.
const _WEBHOOK_CHANNEL_CAP: usize = 256;

#[derive(Debug, Clone)]
pub struct WebhookServerConfig {
    /// TCP port for the Axum listener.
    pub port: u16,
    /// Shared secret Helius sends in the Authorization header.
    /// Must match the value configured in the Helius dashboard.
    pub auth_secret: String,
    /// If true, require forwarded HTTPS indicators from a TLS terminator.
    pub require_https: bool,
}

// ═══════════════════════════════════════════════════════════════════
// Server
// ═══════════════════════════════════════════════════════════════════

/// Shared state injected into every Axum handler via `State<Arc<...>>`.
struct AppState {
    auth_secret: String,
    require_https: bool,
    webhook_tx: mpsc::Sender<WebhookMintEvent>,
}

pub struct WebhookServer {
    config: WebhookServerConfig,
    webhook_tx: mpsc::Sender<WebhookMintEvent>,
}

/// Create a webhook channel pair. The sender goes to the server,
/// the receiver goes to the Regime Agent.
pub fn _webhook_channel() -> (mpsc::Sender<WebhookMintEvent>, mpsc::Receiver<WebhookMintEvent>) {
    mpsc::channel(_WEBHOOK_CHANNEL_CAP)
}

impl WebhookServer {
    pub fn new(
        config: WebhookServerConfig,
        webhook_tx: mpsc::Sender<WebhookMintEvent>,
    ) -> Self {
        Self { config, webhook_tx }
    }

    /// Start listening. Blocks until the server shuts down.
    /// Intended to be spawned via `tokio::spawn(server.run())`.
    pub async fn run(self) -> BotResult<()> {
        let state = Arc::new(AppState {
            auth_secret: self.config.auth_secret,
            require_https: self.config.require_https,
            webhook_tx: self.webhook_tx,
        });

        let app = Router::new()
            .route("/webhook", post(handle_webhook))
            .route("/health", get(handle_health))
            .with_state(state);

        let addr = format!("0.0.0.0:{}", self.config.port);
        let listener = tokio::net::TcpListener::bind(&addr)
            .await
            .map_err(|e| BotError::Config(format!("failed to bind {addr}: {e}")))?;

        info!(port = self.config.port, "webhook server listening");

        axum::serve(listener, app)
            .await
            .map_err(|e| BotError::Config(format!("axum serve error: {e}")))?;

        Ok(())
    }
}

// ═══════════════════════════════════════════════════════════════════
// Handlers
// ═══════════════════════════════════════════════════════════════════

/// POST /webhook — Helius pushes mint events here.
///
/// Payload may be a single `WebhookMintEvent` or a JSON array of them
/// (Helius batches events when delivery falls behind).
async fn handle_webhook(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<serde_json::Value>,
) -> impl IntoResponse {
    // ── Step 0: Transport security gate ───────────────────────
    if state.require_https && !is_forwarded_https(&headers) {
        warn!("webhook: rejected insecure transport (HTTPS required)");
        return StatusCode::UPGRADE_REQUIRED;
    }

    // ── Step 1: Authenticate ────────────────────────────────
    if !authenticate(&headers, &state.auth_secret) {
        warn!("webhook: rejected — invalid or missing Authorization header");
        return StatusCode::UNAUTHORIZED;
    }

    // ── Step 2: Parse payload ───────────────────────────────
    let events: Vec<WebhookMintEvent> = if payload.is_array() {
        match serde_json::from_value(payload) {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "webhook: malformed event array");
                return StatusCode::BAD_REQUEST;
            }
        }
    } else {
        match serde_json::from_value(payload) {
            Ok(evt) => vec![evt],
            Err(e) => {
                warn!(error = %e, "webhook: malformed single event");
                return StatusCode::BAD_REQUEST;
            }
        }
    };

    if events.is_empty() {
        return StatusCode::OK;
    }

    // ── Step 3: Check capacity before sending ────────────────
    // Reserve capacity for the whole batch atomically. If we can't
    // fit all events, reject with 503 so Helius retries the entire
    // batch — avoiding partial delivery that causes duplicates.
    let count = events.len();
    let available = state.webhook_tx.capacity();
    if available < count {
        warn!(
            batch_size = count,
            channel_capacity = available,
            "webhook: channel has insufficient capacity — returning 503 for retry"
        );
        return StatusCode::SERVICE_UNAVAILABLE;
    }

    // ── Step 4: Forward to Regime Agent ─────────────────────
    for event in events {
        debug!(
            signature = %event.signature,
            slot = event.slot,
            event_type = %event.event_type,
            transfers = event.token_transfers.len(),
            "webhook: ingested mint event"
        );

        if let Err(e) = state.webhook_tx.try_send(event) {
            error!(
                error = %e,
                "webhook: unexpected send failure after capacity check"
            );
            return StatusCode::SERVICE_UNAVAILABLE;
        }
    }

    debug!(events = count, "webhook: batch forwarded to regime pipeline");
    StatusCode::OK
}

/// GET /health — liveness probe for container orchestration.
async fn handle_health() -> &'static str {
    "OK"
}

// ═══════════════════════════════════════════════════════════════════
// Auth
// ═══════════════════════════════════════════════════════════════════

/// Compare the Authorization header against the expected secret.
///
/// Helius sends the webhook secret as a Bearer token:
///   `Authorization: Bearer <secret>`
///
/// Also accepts the raw secret without the "Bearer " prefix for
/// flexibility in Helius dashboard configuration.
///
/// Uses constant-time comparison that does NOT leak the expected
/// secret's length via timing. Both strings are hashed with a
/// fixed-output function before comparison.
fn authenticate(headers: &HeaderMap, expected: &str) -> bool {
    let provided = match headers.get("authorization").and_then(|v| v.to_str().ok()) {
        Some(v) => v,
        None => return false,
    };

    let token = provided
        .strip_prefix("Bearer ")
        .or_else(|| provided.strip_prefix("bearer "))
        .unwrap_or(provided);

    // Hash both values to a fixed-length digest so the comparison
    // takes constant time regardless of input lengths.
    let token_hash = hash_secret(token);
    let expected_hash = hash_secret(expected);

    token_hash
        .iter()
        .zip(expected_hash.iter())
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

fn is_forwarded_https(headers: &HeaderMap) -> bool {
    if let Some(proto) = headers.get("x-forwarded-proto").and_then(|v| v.to_str().ok()) {
        if proto.eq_ignore_ascii_case("https") {
            return true;
        }
    }
    // Some proxies (IIS/Azure) signal TLS via this header.
    if headers.get("x-arr-ssl").is_some() {
        return true;
    }
    false
}

/// Simple FNV-1a hash producing 16 bytes of fixed-size output.
/// NOT cryptographic — sufficient for constant-time comparison of
/// webhook secrets over TLS.
fn hash_secret(s: &str) -> [u8; 16] {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    let h2: u64 = h.wrapping_mul(0x517cc1b727220a95);
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&h.to_le_bytes());
    out[8..].copy_from_slice(&h2.to_le_bytes());
    out
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    // ── Authentication ──────────────────────────────────────────

    fn make_headers(auth: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(val) = auth {
            h.insert("authorization", val.parse().unwrap());
        }
        h
    }

    #[test]
    fn auth_passes_with_correct_secret() {
        let h = make_headers(Some("my-secret-key"));
        assert!(authenticate(&h, "my-secret-key"));
    }

    #[test]
    fn auth_passes_with_bearer_prefix() {
        let h = make_headers(Some("Bearer my-secret-key"));
        assert!(authenticate(&h, "my-secret-key"));
    }

    #[test]
    fn auth_rejects_wrong_secret() {
        let h = make_headers(Some("wrong-key"));
        assert!(!authenticate(&h, "my-secret-key"));
    }

    #[test]
    fn auth_rejects_missing_header() {
        let h = make_headers(None);
        assert!(!authenticate(&h, "my-secret-key"));
    }

    #[test]
    fn auth_rejects_different_length() {
        let h = make_headers(Some("short"));
        assert!(!authenticate(&h, "much-longer-secret"));
    }

    #[test]
    fn auth_rejects_similar_length_wrong_value() {
        let h = make_headers(Some("abcdefgh"));
        assert!(!authenticate(&h, "12345678"));
    }

    // ── Payload parsing ─────────────────────────────────────────

    #[test]
    fn parses_single_event() {
        let json = serde_json::json!({
            "signature": "5abc123",
            "slot": 280000000,
            "timestamp": 1700000000,
            "type": "MINT",
            "fee": 5000,
            "description": "test"
        });

        let event: Result<WebhookMintEvent, _> = serde_json::from_value(json);
        assert!(event.is_ok());
        let e = event.unwrap();
        assert_eq!(e.signature, "5abc123");
        assert_eq!(e.slot, 280000000);
    }

    #[test]
    fn parses_event_array() {
        let json = serde_json::json!([
            {
                "signature": "sig1",
                "slot": 100,
                "timestamp": 1700000000,
                "type": "MINT",
                "fee": 5000,
                "description": ""
            },
            {
                "signature": "sig2",
                "slot": 101,
                "timestamp": 1700000001,
                "type": "MINT",
                "fee": 5000,
                "description": ""
            }
        ]);

        let events: Result<Vec<WebhookMintEvent>, _> = serde_json::from_value(json);
        assert!(events.is_ok());
        assert_eq!(events.unwrap().len(), 2);
    }

    #[test]
    fn missing_optional_fields_default() {
        let json = serde_json::json!({
            "signature": "sig",
            "slot": 1,
            "timestamp": 0,
            "type": "MINT"
        });

        let event: WebhookMintEvent = serde_json::from_value(json).unwrap();
        assert!(event.token_transfers.is_empty());
        assert!(event.native_transfers.is_empty());
        assert_eq!(event.fee, 0);
    }

    // ── Channel forwarding ──────────────────────────────────────

    #[tokio::test]
    async fn webhook_channel_delivers() {
        let (tx, mut rx) = _webhook_channel();

        let event = WebhookMintEvent {
            signature: "test_sig".into(),
            slot: 42,
            timestamp: 1700000000,
            event_type: "MINT".into(),
            token_transfers: Vec::new(),
            native_transfers: Vec::new(),
            account_data: Vec::new(),
            fee: 5000,
            description: String::new(),
        };

        tx.send(event).await.unwrap();
        let received = rx.recv().await.unwrap();
        assert_eq!(received.signature, "test_sig");
        assert_eq!(received.slot, 42);
    }

    #[tokio::test]
    async fn channel_try_send_fails_when_full() {
        let (tx, _rx) = mpsc::channel::<WebhookMintEvent>(1);

        let event = || WebhookMintEvent {
            signature: "s".into(),
            slot: 1,
            timestamp: 0,
            event_type: "MINT".into(),
            token_transfers: Vec::new(),
            native_transfers: Vec::new(),
            account_data: Vec::new(),
            fee: 0,
            description: String::new(),
        };

        // Fill the channel (capacity 1).
        tx.try_send(event()).unwrap();
        // Second send should fail.
        assert!(tx.try_send(event()).is_err());
    }
}
