# AGENTS.md

## Cursor Cloud specific instructions

### Project overview

Oyster Bot is a Solana HFT trading bot written in Rust (edition 2024, minimum rust-version 1.85). It is a Cargo workspace with two crates:

- `bot-core` — core library (agents, filters, clients, persistence)
- `bot-engine` — binary crate (`oyster-bot`) with the Axum webhook server and main entrypoint

### Build / Lint / Test / Run

| Task | Command |
|------|---------|
| Build | `cargo build` |
| Lint | `cargo clippy --all-targets --all-features` |
| Format check | `cargo fmt --check` |
| Test (bot-engine) | `cargo test -p bot-engine` |
| Run | `cargo run --bin oyster-bot` (requires env vars below) |

### Known issues

- `cargo test -p bot-core` fails to compile due to missing imports (`TokenTransfer`, `TransactionEvents`) in `crates/bot-core/src/filter/token_validator.rs` test module. Use `cargo test -p bot-engine` to run the compilable tests (11 tests).
- `cargo clippy` exits with code 101 due to pre-existing warnings (not errors). The code compiles and runs fine.
- `cargo fmt --check` reports pre-existing formatting diffs.

### Running the bot locally

The bot requires these environment variables (see `.env.example`):

| Variable | Required | Notes |
|----------|----------|-------|
| `HELIUS_API_KEY` | Yes | Helius RPC/Webhook API key |
| `WEBHOOK_SECRET` | Yes | Shared secret for webhook auth |
| `KEYPAIR_PATH` | Yes | Path to Solana wallet keypair JSON |
| `WEBHOOK_PORT` | No | Default: 3000 |
| `STATE_DIR` | No | Default: `./state` |
| `POSITION_SIZE_SOL` | No | Default: 0.3 (must be 0 < x <= 0.5) |
| `REQUIRE_WEBHOOK_HTTPS` | No | Default: true; set to false for local dev |
| `RUST_LOG` | No | Logging filter |

For local dev/testing without real API keys:

```sh
# Generate a test keypair
python3 -c "
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import json
pk = Ed25519PrivateKey.generate()
with open('/tmp/test-keypair.json', 'w') as f:
    json.dump(list(pk.private_bytes_raw() + pk.public_key().public_bytes_raw()), f)
"

mkdir -p /tmp/oyster-state

HELIUS_API_KEY=test-key \
WEBHOOK_SECRET=test-secret \
KEYPAIR_PATH=/tmp/test-keypair.json \
STATE_DIR=/tmp/oyster-state \
POSITION_SIZE_SOL=0.1 \
REQUIRE_WEBHOOK_HTTPS=false \
RUST_LOG=info \
cargo run --bin oyster-bot
```

The bot starts all 5 agents and the webhook server on port 3000. The price oracle will fetch live SOL/USD prices from Jupiter API. Without a real Helius API key, webhook events won't trigger real trades but the server will accept and process test payloads.

### Testing the webhook server

```sh
# Should return 200 with correct auth:
curl -X POST http://localhost:3000/webhook \
  -H "Content-Type: application/json" \
  -H "Authorization: test-secret" \
  -d '[{"type":"TOKEN_MINT","signature":"test","timestamp":0,"slot":0,"fee":0,"feePayer":"test","nativeTransfers":[],"tokenTransfers":[]}]'
```

### External dependencies

All external services (Helius, Jupiter, Jito) are accessed over HTTPS. No databases or Docker containers are needed. State is persisted to a local JSON file.
