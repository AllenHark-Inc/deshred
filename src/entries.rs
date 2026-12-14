//! Resilient decoder for ShredStream `Vec<Entry>` batches (feature `decode`).
//!
//! A deshredded entry batch (from [`crate::Deshredder`], or the `entries`
//! bytes of a Jito ShredStream `Entry`) is one serialized `Vec<Entry>`.
//! Decoding it whole with `bincode::deserialize::<Vec<Entry>>` has two failure
//! modes:
//!
//! * since SIMD-0385 (transaction v1, live on mainnet from epoch 1035) a
//!   single v1 transaction (`0x81` prefix, signatures at the end) anywhere in
//!   the batch makes a solana 2.x decoder reject the **whole batch**;
//! * any one transaction the decoder dislikes does the same.
//!
//! This module walks the wire format byte by byte instead:
//!
//! ```text
//! Vec<Entry>   = u64 count, Entry*
//! Entry        = u64 num_hashes, [u8; 32] hash, u64 tx_count, Transaction*
//! Transaction  = legacy | v0      : short_vec<sig>, message (legacy or 0x80 | v0)
//!              | v1 (SIMD-0385)   : 0x81 message, [sig; num_required_signatures]
//! ```
//!
//! Each transaction is located by its own length, then decoded on its own, so
//! a transaction that cannot be decoded is counted and skipped and never costs
//! the rest of the batch. (Only a transaction whose *length* cannot be found —
//! an unknown version byte or truncated bytes — ends the walk; everything
//! decoded before it is still returned.)
//!
//! Each located transaction is decoded with **wincode** into the official
//! solana-transaction 4.x `VersionedTransaction` (legacy, v0 and native
//! `VersionedMessage::V1`), the same decoder `solana-entry` 4.3 uses for a
//! whole `Vec<Entry>`. The original format is reported in
//! [`DecodedTx::format`] and the v1 inline compute budget in
//! [`DecodedTx::v1_config`].

use solana_message::VersionedMessage;
use solana_transaction::versioned::VersionedTransaction;

/// `0x80`: top bit of the first message byte marks a versioned message.
pub const MESSAGE_VERSION_PREFIX: u8 = 0x80;
/// First byte of a v1 (SIMD-0385) transaction.
pub const V1_PREFIX: u8 = 0x81;
/// SIMD-0385 limits.
pub const V1_MAX_ADDRESSES: u8 = 64;
pub const V1_MAX_INSTRUCTIONS: u8 = 64;
pub const V1_MAX_SIGNATURES: u8 = 12;

/// Wire format of a transaction found in an entry batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WireFormat {
    Legacy,
    V0,
    V1,
}

impl WireFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            WireFormat::Legacy => "legacy",
            WireFormat::V0 => "v0",
            WireFormat::V1 => "v1",
        }
    }
}

/// The inline compute-budget values of a v1 transaction (SIMD-0385 config
/// mask). `None` means the field was absent from the mask.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct V1Config {
    /// Total priority fee in lamports (not micro-lamports per CU).
    pub priority_fee_lamports: Option<u64>,
    pub compute_unit_limit: Option<u32>,
    pub loaded_accounts_data_size_limit: Option<u32>,
    pub heap_size: Option<u32>,
}

/// One decoded transaction from an entry batch.
#[derive(Debug, Clone)]
pub struct DecodedTx {
    /// Index of the entry the transaction came from.
    pub entry_index: usize,
    pub format: WireFormat,
    pub tx: VersionedTransaction,
    /// v1 only.
    pub v1_config: Option<V1Config>,
}

/// Result of decoding one batch.
#[derive(Debug, Default)]
pub struct DecodedBatch {
    pub txs: Vec<DecodedTx>,
    /// Entries walked (including ticks with no transactions).
    pub entries: usize,
    /// Transactions located but not decodable; they were skipped.
    pub skipped: usize,
    /// The walk stopped early (unknown version byte, truncated or garbage
    /// bytes); the transactions decoded before that point are in `txs`.
    pub truncated: bool,
    /// Bytes walked: the whole `Vec<Entry>` when every entry was found
    /// (trailing bytes after it are not counted).
    pub consumed: usize,
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

/// Decode a serialized `Vec<Entry>` batch, skipping (and counting in
/// [`DecodedBatch::skipped`]) any transaction that cannot be decoded.
pub fn decode_entries(data: &[u8]) -> DecodedBatch {
    let mut out = DecodedBatch::default();
    let mut r = Reader::new(data);

    let Some(n_entries) = r.u64() else {
        out.truncated = true;
        return out;
    };
    for entry_index in 0..n_entries {
        // num_hashes + hash
        if r.skip(8 + 32).is_none() {
            out.truncated = true;
            return out;
        }
        let Some(n_txs) = r.u64() else {
            out.truncated = true;
            return out;
        };
        out.entries += 1;
        for _ in 0..n_txs {
            let start = r.pos;
            match tx_len(&data[start..]) {
                Some(len) => {
                    let bytes = &data[start..start + len];
                    r.pos += len;
                    match decode_tx(bytes) {
                        Some((format, tx, v1_config)) => out.txs.push(DecodedTx {
                            entry_index: entry_index as usize,
                            format,
                            tx,
                            v1_config,
                        }),
                        None => out.skipped += 1,
                    }
                }
                None => {
                    // Cannot find where this transaction ends, so nothing after
                    // it can be located either.
                    out.skipped += 1;
                    out.truncated = true;
                    return out;
                }
            }
        }
    }
    out.consumed = r.pos;
    // Trailing bytes: the batch claimed fewer entries than it carried.
    // Zeros are padding (some leaders pad the last data shreds of a batch,
    // and Agave's bincode decode ignores them), not a short batch.
    if data[r.pos..].iter().any(|b| *b != 0) {
        out.truncated = true;
    }
    out
}

/// Decode one transaction given exactly its wire bytes (wincode, all formats).
pub fn decode_tx(bytes: &[u8]) -> Option<(WireFormat, VersionedTransaction, Option<V1Config>)> {
    let tx: VersionedTransaction = wincode::deserialize(bytes).ok()?;
    let (format, cfg) = match &tx.message {
        VersionedMessage::Legacy(_) => (WireFormat::Legacy, None),
        VersionedMessage::V0(_) => (WireFormat::V0, None),
        VersionedMessage::V1(m) => {
            // SIMD-0385 structural limits the leader enforces; anything else
            // cannot have been in a block, so treat it as undecodable.
            if m.header.num_required_signatures == 0
                || m.header.num_required_signatures > V1_MAX_SIGNATURES
                || m.header.num_required_signatures as usize > m.account_keys.len()
                || m.account_keys.len() > V1_MAX_ADDRESSES as usize
                || m.instructions.len() > V1_MAX_INSTRUCTIONS as usize
            {
                return None;
            }
            let c = m.config;
            (
                WireFormat::V1,
                Some(V1Config {
                    priority_fee_lamports: c.priority_fee,
                    compute_unit_limit: c.compute_unit_limit,
                    loaded_accounts_data_size_limit: c.loaded_accounts_data_size_limit,
                    heap_size: c.heap_size,
                }),
            )
        }
    };
    Some((format, tx, cfg))
}

/// Length in bytes of the transaction at the start of `b`, from its structure
/// alone (no semantic checks beyond what is needed to walk it).
pub fn tx_len(b: &[u8]) -> Option<usize> {
    let mut r = Reader::new(b);
    let first = r.peek()?;
    if first == V1_PREFIX {
        let n_sigs = walk_v1_message(&mut r)?;
        r.skip(64 * n_sigs as usize)?;
        return Some(r.pos);
    }
    if first & MESSAGE_VERSION_PREFIX != 0 {
        return None;
    }
    let n_sigs = r.short_vec_len()?;
    r.skip(64usize.checked_mul(n_sigs)?)?;
    // Message: optional version prefix.
    let m0 = r.peek()?;
    let is_v0 = if m0 & MESSAGE_VERSION_PREFIX != 0 {
        if m0 != MESSAGE_VERSION_PREFIX {
            return None; // only v0 is defined behind a signature short_vec
        }
        r.skip(1)?;
        true
    } else {
        false
    };
    r.skip(3)?; // header
    let n_keys = r.short_vec_len()?;
    r.skip(32usize.checked_mul(n_keys)?)?;
    r.skip(32)?; // blockhash
    let n_ix = r.short_vec_len()?;
    for _ in 0..n_ix {
        r.skip(1)?; // program_id_index
        let n_acc = r.short_vec_len()?;
        r.skip(n_acc)?;
        let n_data = r.short_vec_len()?;
        r.skip(n_data)?;
    }
    if is_v0 {
        let n_lookups = r.short_vec_len()?;
        for _ in 0..n_lookups {
            r.skip(32)?;
            let w = r.short_vec_len()?;
            r.skip(w)?;
            let ro = r.short_vec_len()?;
            r.skip(ro)?;
        }
    }
    Some(r.pos)
}

/// Walk a v1 message (starting at the 0x81 byte), leave `r` just past it and
/// return `num_required_signatures` (the number of trailing signatures).
fn walk_v1_message(r: &mut Reader<'_>) -> Option<u8> {
    if r.u8()? != V1_PREFIX {
        return None;
    }
    let num_required_signatures = r.u8()?;
    r.skip(2)?; // readonly signed / unsigned counts
    let mask = r.u32()?;
    // Bits 0-1 (priority fee, u64) must be both set or both clear; bits above
    // 4 are undefined, so their values' sizes are unknown.
    if mask & !0b1_1111 != 0 || (mask & 0b01 != 0) != (mask & 0b10 != 0) {
        return None;
    }
    r.skip(32)?; // lifetime specifier (blockhash)
    let n_ix = r.u8()? as usize;
    let n_keys = r.u8()? as usize;
    r.skip(32 * n_keys)?;
    // Config values: u64 priority fee, then one u32 per remaining set bit.
    let config_len = if mask & 0b11 != 0 { 8 } else { 0 } + 4 * (mask >> 2).count_ones() as usize;
    r.skip(config_len)?;
    let mut payload_len = 0usize;
    for _ in 0..n_ix {
        r.skip(1)?; // program_id_index
        let n_acc = r.u8()? as usize;
        let data_len = r.u16()? as usize;
        payload_len += n_acc + data_len;
    }
    r.skip(payload_len)?;
    Some(num_required_signatures)
}

/// Bounds-checked little-endian cursor.
struct Reader<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let s = self.b.get(self.pos..end)?;
        self.pos = end;
        Some(s)
    }
    fn skip(&mut self, n: usize) -> Option<()> {
        self.take(n).map(|_| ())
    }
    fn peek(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|s| s[0])
    }
    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|s| u16::from_le_bytes([s[0], s[1]]))
    }
    fn u32(&mut self) -> Option<u32> {
        self.take(4)
            .map(|s| u32::from_le_bytes(s.try_into().unwrap()))
    }
    fn u64(&mut self) -> Option<u64> {
        self.take(8)
            .map(|s| u64::from_le_bytes(s.try_into().unwrap()))
    }
    /// Solana `short_vec` (compact-u16) length, canonical encodings only.
    fn short_vec_len(&mut self) -> Option<usize> {
        let mut value: usize = 0;
        for i in 0..3 {
            let byte = self.u8()?;
            let elem = (byte & 0x7f) as usize;
            if i == 2 && byte > 0x03 {
                return None; // overflows u16
            }
            if byte == 0 && i > 0 {
                return None; // non-canonical (trailing zero byte)
            }
            value |= elem << (7 * i);
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }
}

/// Test fixtures produced by `tools/v1-fixture-gen` with the official
/// solana-entry 4.3 / solana-message 4.x / wincode encoders.
#[cfg(test)]
mod fixtures {
    /// A `Vec<Entry>` mixing legacy, v0 and v1 transactions.
    pub const MIXED_ENTRIES: &[u8] = include_bytes!("../fixtures/mixed_entries.bin");
    /// `index format kind first_signature mint creator` per transaction.
    pub const MIXED_ENTRIES_MANIFEST: &str = include_str!("../fixtures/mixed_entries.manifest");

    /// One manifest line.
    #[derive(Debug, Clone)]
    pub struct ManifestTx {
        pub index: usize,
        pub format: String,
        pub kind: String,
        pub signature: String,
    }

    pub fn manifest() -> Vec<ManifestTx> {
        MIXED_ENTRIES_MANIFEST
            .lines()
            .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
            .map(|l| {
                let f: Vec<&str> = l.split_whitespace().collect();
                ManifestTx {
                    index: f[0].parse().unwrap(),
                    format: f[1].to_string(),
                    kind: f[2].to_string(),
                    signature: f[3].to_string(),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::*;
    use super::*;
    use solana_entry::entry::Entry;
    use solana_sdk::{
        hash::Hash,
        instruction::{AccountMeta, Instruction},
        pubkey::Pubkey,
        signature::{Keypair, Signature, Signer},
        transaction::Transaction,
    };

    #[test]
    fn matches_the_official_entry_decoder_on_a_mixed_batch() {
        // solana-entry 4.3 decodes the fixture whole (it has no bad tx)...
        let official: Vec<Entry> = wincode::deserialize(MIXED_ENTRIES).unwrap();
        let official_txs: Vec<VersionedTransaction> =
            official.into_iter().flat_map(|e| e.transactions).collect();

        // ...and the per-transaction walker returns exactly the same txs.
        let batch = decode_entries(MIXED_ENTRIES);
        let m = manifest();
        assert!(!batch.truncated);
        assert_eq!(batch.skipped, 0);
        assert_eq!(batch.entries, 4);
        assert_eq!(batch.txs.len(), m.len());
        assert_eq!(
            batch.txs.iter().map(|d| d.tx.clone()).collect::<Vec<_>>(),
            official_txs
        );
        for (d, want) in batch.txs.iter().zip(&m) {
            assert_eq!(d.format.as_str(), want.format, "tx {}", want.index);
            assert_eq!(
                d.tx.signatures[0].to_string(),
                want.signature,
                "tx {}",
                want.index
            );
            assert!(
                d.tx.verify_with_results().iter().all(|ok| *ok),
                "tx {} sigs",
                want.index
            );
        }
        let count = |f| batch.txs.iter().filter(|t| t.format == f).count();
        assert_eq!(count(WireFormat::Legacy), 2);
        assert_eq!(count(WireFormat::V0), 2);
        assert_eq!(count(WireFormat::V1), 3);
    }

    #[test]
    fn zero_padding_after_the_batch_is_not_a_short_batch() {
        let mut padded = MIXED_ENTRIES.to_vec();
        padded.extend_from_slice(&[0u8; 376]);
        let batch = decode_entries(&padded);
        assert!(!batch.truncated);
        assert_eq!(batch.consumed, MIXED_ENTRIES.len());
        assert_eq!(batch.txs.len(), manifest().len());
        padded.push(7);
        let batch = decode_entries(&padded);
        assert!(batch.truncated);
        assert_eq!(batch.txs.len(), manifest().len());
    }

    #[test]
    fn v1_config_and_large_tx_are_decoded() {
        let batch = decode_entries(MIXED_ENTRIES);
        let m = manifest();
        let by_kind = |k: &str| {
            let i = m.iter().position(|t| t.kind == k).unwrap();
            &batch.txs[i]
        };
        // The first pump.fun create in the fixture is the v1 one.
        let v1_create = by_kind("pump_create");
        assert_eq!(v1_create.format, WireFormat::V1);
        assert_eq!(
            v1_create.v1_config,
            Some(V1Config {
                priority_fee_lamports: Some(30_000),
                compute_unit_limit: Some(150_000),
                loaded_accounts_data_size_limit: Some(256 * 1024),
                heap_size: None,
            })
        );
        let big = by_kind("big_memo");
        assert_eq!(big.format, WireFormat::V1);
        assert_eq!(big.tx.message.instructions()[0].data.len(), 3000);
        let full = by_kind("full_config");
        assert_eq!(
            full.v1_config,
            Some(V1Config {
                priority_fee_lamports: Some(1),
                compute_unit_limit: Some(1_400_000),
                loaded_accounts_data_size_limit: Some(1),
                heap_size: Some(64 * 1024),
            })
        );
        assert_eq!(full.tx.signatures.len(), 2);
    }

    /// Hand-assemble a batch: `Vec<Entry>` with one entry of the given raw txs.
    fn batch_of(txs: &[Vec<u8>]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&1u64.to_le_bytes());
        b.extend_from_slice(&1u64.to_le_bytes());
        b.extend_from_slice(&[9u8; 32]);
        b.extend_from_slice(&(txs.len() as u64).to_le_bytes());
        for t in txs {
            b.extend_from_slice(t);
        }
        b
    }

    fn legacy_memo_bytes(seed: u8) -> (Vec<u8>, Signature) {
        let kp = Keypair::new_from_array([seed; 32]);
        let ix = Instruction::new_with_bytes(
            Pubkey::new_from_array([0x4d; 32]),
            b"memo",
            vec![AccountMeta::new(kp.pubkey(), true)],
        );
        let tx =
            Transaction::new_signed_with_payer(&[ix], Some(&kp.pubkey()), &[&kp], Hash::default());
        let sig = tx.signatures[0];
        let vtx = VersionedTransaction::from(tx);
        (wincode::serialize(&vtx).unwrap(), sig)
    }

    #[test]
    fn undecodable_tx_is_skipped_not_the_batch() {
        let (a, sig_a) = legacy_memo_bytes(1);
        let (c, sig_c) = legacy_memo_bytes(3);
        // Walkable v1 txs that break SIMD-0385 limits the leader enforces, so
        // they cannot come from a real block: 0 signers, and more signers than
        // addresses. Skipped, the walk continues.
        let v1_with = |n_sigs: u8, n_keys: u8| {
            let mut t = vec![V1_PREFIX, n_sigs, 0, 0];
            t.extend_from_slice(&0u32.to_le_bytes());
            t.extend_from_slice(&[0u8; 32]);
            t.extend_from_slice(&[0u8, n_keys]);
            for k in 0..n_keys {
                t.extend_from_slice(&[k + 1; 32]);
            }
            t.extend(std::iter::repeat_n(7u8, 64 * n_sigs as usize));
            t
        };
        let zero_signers = v1_with(0, 1);
        let bad = v1_with(2, 1);
        for t in [&zero_signers, &bad] {
            assert_eq!(tx_len(t), Some(t.len()));
            assert!(decode_tx(t).is_none());
        }
        let data = batch_of(&[a, bad, zero_signers, c]);
        // Only the bad ones are lost.
        let batch = decode_entries(&data);
        assert!(!batch.truncated);
        assert_eq!(batch.skipped, 2);
        let sigs: Vec<_> = batch.txs.iter().map(|t| t.tx.signatures[0]).collect();
        assert_eq!(sigs, vec![sig_a, sig_c]);
    }

    #[test]
    fn unknown_version_keeps_what_came_before() {
        let (a, sig_a) = legacy_memo_bytes(1);
        let (c, _) = legacy_memo_bytes(3);
        let unknown = vec![0x82, 1, 0, 0, 0, 0, 0, 0];
        let data = batch_of(&[a, unknown, c]);
        assert!(wincode::deserialize::<Vec<Entry>>(&data).is_err());
        let batch = decode_entries(&data);
        assert!(batch.truncated);
        assert_eq!(batch.skipped, 1);
        assert_eq!(batch.txs.len(), 1);
        assert_eq!(batch.txs[0].tx.signatures[0], sig_a);
    }

    #[test]
    fn truncated_batch_keeps_complete_transactions() {
        let cut = MIXED_ENTRIES.len() - 10;
        let batch = decode_entries(&MIXED_ENTRIES[..cut]);
        assert!(batch.truncated);
        assert_eq!(batch.txs.len(), manifest().len() - 1);
    }

    #[test]
    fn garbage_never_panics() {
        // Deterministic mutation pass over the fixture.
        let mut x: u32 = 0x1234_5678;
        for _ in 0..4000 {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            let mut d = MIXED_ENTRIES.to_vec();
            let pos = (x as usize) % d.len();
            d[pos] = (x >> 8) as u8;
            if x.is_multiple_of(7) {
                d.truncate(pos);
            }
            let _ = decode_entries(&d);
        }
        for len in 0..64 {
            let _ = decode_entries(&MIXED_ENTRIES[..len]);
        }
    }

    #[test]
    fn walker_lengths_match_wincode_for_every_format() {
        let batch = decode_entries(MIXED_ENTRIES);
        for d in &batch.txs {
            let bytes = wincode::serialize(&d.tx).unwrap();
            assert_eq!(tx_len(&bytes), Some(bytes.len()), "{:?}", d.format);
        }
    }

    #[test]
    fn short_vec_rejects_non_canonical() {
        assert_eq!(Reader::new(&[0x05]).short_vec_len(), Some(5));
        assert_eq!(Reader::new(&[0x80, 0x01]).short_vec_len(), Some(128));
        assert_eq!(
            Reader::new(&[0xff, 0xff, 0x03]).short_vec_len(),
            Some(0xffff)
        );
        assert_eq!(Reader::new(&[0x80, 0x00]).short_vec_len(), None);
        assert_eq!(Reader::new(&[0xff, 0xff, 0x04]).short_vec_len(), None);
    }

    /// A real mainnet v1 transaction (a pump.fun `create_v2` with its
    /// creator's buy, slot 452,758,080), the base64 wire bytes from a
    /// read-only `getTransaction` on the public RPC.
    #[test]
    fn a_mainnet_v1_transaction_decodes() {
        use base64::Engine as _;
        let b64 = include_str!("../fixtures/mainnet_v1_tx.b64").trim();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap();
        assert_eq!(bytes[0], MESSAGE_VERSION_PREFIX | 1);
        let (format, tx, cfg) = decode_tx(&bytes).expect("v1 decodes");
        assert_eq!(format, WireFormat::V1);
        assert_eq!(
            bs58::encode(tx.signatures[0]).into_string(),
            "2SpHwsrhH4s16Tn3KVJKbnV8gKdwvkQzs1tBeN9i62LtE42XutKrfFcnAj61Te1j5RxnEiRvxWeNGEoRp13ocXyG"
        );
        assert_eq!(tx.message.header().num_required_signatures, 2);
        assert_eq!(tx.message.static_account_keys().len(), 35);
        let cfg = cfg.expect("v1 config");
        assert_eq!(cfg.compute_unit_limit, Some(600_000));
        assert_eq!(cfg.loaded_accounts_data_size_limit, Some(64 * 1024 * 1024));
    }
}
