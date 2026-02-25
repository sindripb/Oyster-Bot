// ─────────────────────────────────────────────────────────────────
// bot-core/src/accounts.rs
// Zero-copy account data deserialization via bytemuck + offset parsing.
// ─────────────────────────────────────────────────────────────────

use bytemuck::{Pod, try_from_bytes};
use solana_sdk::pubkey::Pubkey;
use crate::error::{BotError, BotResult};

/// Deserialize account data into a Pod type with zero allocation.
///
/// # Errors
/// Returns `BotError::AccountDeserialize` if the data length or alignment
/// doesn't match the target type.
pub fn cast_account<'a, T: Pod>(pubkey: &str, data: &'a [u8]) -> BotResult<&'a T> {
    try_from_bytes(data).map_err(|e| BotError::AccountDeserialize {
        pubkey: pubkey.to_string(),
        reason: format!("bytemuck cast failed: {e}"),
    })
}

// ═══════════════════════════════════════════════════════════════════
// Raydium AMM v4 pool layout (offset-based)
//
// Source of truth: raydium-amm/program/src/state.rs (AmmInfo struct)
// Total account size: 752 bytes, repr(C, packed)
//
// Layout summary:
//   [  0..128] 16 × u64 config fields (status, nonce, decimals, …)
//   [128..192] Fees        (8 × u64 = 64 bytes)
//   [192..336] StateData   (mixed u64/u128 = 144 bytes)
//   [336..624] 9 × Pubkey  (vaults, mints, market accounts)
//   [624..688] padding1    ([u64; 8] = 64 bytes)
//   [688..720] amm_owner   (Pubkey)
//   [720..752] lp_amount + client_order_id + recent_epoch + padding2
// ═══════════════════════════════════════════════════════════════════

const OFF_STATUS: usize = 0;
const OFF_COIN_VAULT: usize = 336;
const OFF_PC_VAULT: usize = 368;
const OFF_COIN_MINT: usize = 400;   // coin_vault_mint in Raydium source
const OFF_PC_MINT: usize = 432;     // pc_vault_mint in Raydium source
const OFF_LP_MINT: usize = 464;

/// Expected minimum account size for a Raydium AMM v4 pool.
pub const RAYDIUM_AMM_ACCOUNT_SIZE: usize = 752;

/// Parsed fields from a Raydium AMM v4 pool account.
///
/// Uses offset-based extraction rather than a full `#[repr(C)]` struct
/// to avoid layout mismatches — we only read the fields we actually need.
#[derive(Debug, Clone)]
pub struct RaydiumPoolInfo {
    pub status: u64,
    pub coin_vault: Pubkey,
    pub pc_vault: Pubkey,
    pub coin_mint: Pubkey,
    pub pc_mint: Pubkey,
    pub lp_mint: Pubkey,
}

impl RaydiumPoolInfo {
    /// Parse a raw Raydium AMM v4 account into the fields we need.
    pub fn parse(pubkey: &str, data: &[u8]) -> BotResult<Self> {
        if data.len() < RAYDIUM_AMM_ACCOUNT_SIZE {
            return Err(BotError::AccountDeserialize {
                pubkey: pubkey.to_string(),
                reason: format!(
                    "data too short for Raydium AMM v4: {} bytes, need {}",
                    data.len(),
                    RAYDIUM_AMM_ACCOUNT_SIZE,
                ),
            });
        }

        Ok(Self {
            status: read_u64_le(data, OFF_STATUS),
            coin_vault: read_pubkey(data, OFF_COIN_VAULT),
            pc_vault: read_pubkey(data, OFF_PC_VAULT),
            coin_mint: read_pubkey(data, OFF_COIN_MINT),
            pc_mint: read_pubkey(data, OFF_PC_MINT),
            lp_mint: read_pubkey(data, OFF_LP_MINT),
        })
    }

    /// Whether swaps are permitted in this pool's current status.
    ///
    /// Matches the official `swap_permission()` from raydium-amm:
    ///   1 = Initialized, 6 = SwapOnly, 7 = WaitingTrade
    pub fn is_swappable(&self) -> bool {
        matches!(self.status, 1 | 6 | 7)
    }
}

// ── Offset helpers (all bounds are guaranteed by the size check in parse) ──

fn read_u64_le(data: &[u8], offset: usize) -> u64 {
    let bytes: [u8; 8] = data[offset..offset + 8]
        .try_into()
        .expect("bounds validated by parse()");
    u64::from_le_bytes(bytes)
}

fn read_pubkey(data: &[u8], offset: usize) -> Pubkey {
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&data[offset..offset + 32]);
    Pubkey::from(bytes)
}

// ═══════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    fn make_pool_bytes(
        status: u64,
        coin_vault: &Pubkey,
        pc_vault: &Pubkey,
        coin_mint: &Pubkey,
        pc_mint: &Pubkey,
    ) -> Vec<u8> {
        let mut data = vec![0u8; RAYDIUM_AMM_ACCOUNT_SIZE];

        data[OFF_STATUS..OFF_STATUS + 8].copy_from_slice(&status.to_le_bytes());
        data[OFF_COIN_VAULT..OFF_COIN_VAULT + 32].copy_from_slice(&coin_vault.to_bytes());
        data[OFF_PC_VAULT..OFF_PC_VAULT + 32].copy_from_slice(&pc_vault.to_bytes());
        data[OFF_COIN_MINT..OFF_COIN_MINT + 32].copy_from_slice(&coin_mint.to_bytes());
        data[OFF_PC_MINT..OFF_PC_MINT + 32].copy_from_slice(&pc_mint.to_bytes());

        data
    }

    #[test]
    fn parses_valid_pool() {
        let cv = Pubkey::new_unique();
        let pv = Pubkey::new_unique();
        let cm = Pubkey::new_unique();
        let pm = Pubkey::new_unique();
        let data = make_pool_bytes(1, &cv, &pv, &cm, &pm);

        let info = RaydiumPoolInfo::parse("test", &data).unwrap();
        assert_eq!(info.status, 1);
        assert_eq!(info.coin_vault, cv);
        assert_eq!(info.pc_vault, pv);
        assert_eq!(info.coin_mint, cm);
        assert_eq!(info.pc_mint, pm);
    }

    #[test]
    fn rejects_short_data() {
        let data = vec![0u8; 100];
        assert!(RaydiumPoolInfo::parse("test", &data).is_err());
    }

    #[test]
    fn is_swappable_for_valid_statuses() {
        for status in [1u64, 6, 7] {
            let data = make_pool_bytes(
                status,
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
            );
            let info = RaydiumPoolInfo::parse("test", &data).unwrap();
            assert!(info.is_swappable(), "status {status} should be swappable");
        }
    }

    #[test]
    fn not_swappable_for_invalid_statuses() {
        for status in [0u64, 2, 3, 4, 5] {
            let data = make_pool_bytes(
                status,
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
            );
            let info = RaydiumPoolInfo::parse("test", &data).unwrap();
            assert!(!info.is_swappable(), "status {status} should NOT be swappable");
        }
    }
}
