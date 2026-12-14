//! Fixture generator for the entry walker's SIMD-0385 (transaction v1) tests.
//!
//! Every byte is produced by the OFFICIAL encoders: messages are
//! `solana_message` 4.x types, signed transactions are `solana_transaction` 4.x
//! `VersionedTransaction`s, entry batches are `solana_entry` 4.3 `Vec<Entry>`,
//! and the wire bytes come from `wincode::serialize` — the format Agave 4.x
//! leaders and shred streams emit. (bincode/serde output is NOT the v1 wire
//! format and is never used here.)
//!
//! Output files (in the directory given as the first argument):
//!
//! * `mixed_entries.bin`  — a wincode `Vec<Entry>` mixing legacy, v0 and v1
//!   transactions, including pump.fun creates in each format and a > 1232-byte
//!   v1 transaction.
//! * `mixed_entries.manifest` — one line per transaction, in batch order:
//!   `<index> <format> <kind> <first-signature> <mint-or-dash> <creator-or-dash>`
//!   (base58), so tests assert against what was encoded instead of hard-coding
//!   keys.

use ed25519_dalek::{Signer as _, SigningKey};
use solana_entry::entry::Entry;
use solana_hash::Hash;
use solana_message::{
    compiled_instruction::CompiledInstruction, v0, v1, Address, MessageHeader, VersionedMessage,
};
use solana_transaction::{versioned::VersionedTransaction, Signature};
use std::{fmt::Write as _, fs, path::PathBuf};

const PUMP_PROGRAM: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
const MEMO_PROGRAM: &str = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr";

/// pump.fun `create` and legacy `buy` discriminators (from the public pump.fun IDL).
const CREATE_DISC: [u8; 8] = [24, 30, 200, 40, 5, 28, 7, 119];
const BUY_DISC: [u8; 8] = [102, 6, 61, 18, 1, 218, 235, 234];

fn signer(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn addr_of(k: &SigningKey) -> Address {
    Address::new_from_array(k.verifying_key().to_bytes())
}

fn addr_b58(s: &str) -> Address {
    let v = bs58::decode(s).into_vec().unwrap();
    Address::new_from_array(v.try_into().unwrap())
}

/// A non-signer address; byte 0 keeps it clear of everything else.
fn plain(tag: u8, seed: u8) -> Address {
    let mut a = [seed; 32];
    a[0] = tag;
    Address::new_from_array(a)
}

fn system_program() -> Address {
    Address::new_from_array([0u8; 32])
}

fn b58(a: &Address) -> String {
    bs58::encode(a.to_bytes()).into_string()
}

fn ix(program_id_index: u8, accounts: Vec<u8>, data: Vec<u8>) -> CompiledInstruction {
    CompiledInstruction { program_id_index, accounts, data }
}

fn transfer_data(lamports: u64) -> Vec<u8> {
    let mut d = vec![2, 0, 0, 0];
    d.extend_from_slice(&lamports.to_le_bytes());
    d
}

fn borsh_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn create_data(name: &str, symbol: &str, uri: &str, creator: &Address) -> Vec<u8> {
    let mut d = CREATE_DISC.to_vec();
    borsh_str(&mut d, name);
    borsh_str(&mut d, symbol);
    borsh_str(&mut d, uri);
    d.extend_from_slice(&creator.to_bytes());
    d
}

fn buy_data(amount: u64, max_sol_cost: u64) -> Vec<u8> {
    let mut d = BUY_DISC.to_vec();
    d.extend_from_slice(&amount.to_le_bytes());
    d.extend_from_slice(&max_sol_cost.to_le_bytes());
    d.push(0); // track_volume: None
    d
}

/// Sign and wincode-serialize; checks signatures and (for v1) that the signed
/// bytes are the wire prefix.
fn sign(message: VersionedMessage, keys: &[&SigningKey]) -> VersionedTransaction {
    let msg_bytes = message.serialize();
    let signatures: Vec<Signature> = keys
        .iter()
        .map(|k| Signature::from(k.sign(&msg_bytes).to_bytes()))
        .collect();
    let vtx = VersionedTransaction { signatures, message };
    assert!(vtx.verify_with_results().iter().all(|ok| *ok), "signatures must verify");
    let bytes = wincode::serialize(&vtx).expect("wincode serialize");
    let back: VersionedTransaction = wincode::deserialize(&bytes).expect("wincode round trip");
    assert_eq!(back, vtx);
    if let VersionedMessage::V1(_) = vtx.message {
        assert_eq!(&bytes[..msg_bytes.len()], &msg_bytes[..]);
        assert!(bytes.len() <= v1::MAX_TRANSACTION_SIZE);
    }
    vtx
}

/// A pump.fun create (14 accounts, mint at 0, user/creator at 7) followed by a
/// legacy buy (16 accounts, mint at 2), all accounts static. Returns the
/// account keys and the two compiled instructions; `payer` and `mint` sign.
fn pump_create_and_buy(
    payer: &SigningKey,
    mint: &SigningKey,
    salt: u8,
    name: &str,
    extra_tail: &[Address],
) -> (MessageHeader, Vec<Address>, Vec<CompiledInstruction>) {
    let p = addr_of(payer);
    let m = addr_of(mint);
    // Writable non-signers first, then read-only non-signers.
    let bonding_curve = plain(0xC0, salt);
    let assoc_bc = plain(0xC1, salt);
    let metadata = plain(0xC2, salt);
    let assoc_user = plain(0xC3, salt);
    let fee_recipient = plain(0xC4, salt);
    let creator_vault = plain(0xC5, salt);
    let global_vol = plain(0xC6, salt);
    let user_vol = plain(0xC7, salt);
    let mint_authority = plain(0xD0, salt);
    let global = plain(0xD1, salt);
    let mpl = plain(0xD2, salt);
    let token_program = plain(0xD3, salt);
    let ata_program = plain(0xD4, salt);
    let rent = plain(0xD5, salt);
    let event_authority = plain(0xD6, salt);
    let fee_config = plain(0xD7, salt);
    let fee_program = plain(0xD8, salt);
    let pump = addr_b58(PUMP_PROGRAM);

    let mut keys = vec![
        p, m, // signers (writable)
        bonding_curve, assoc_bc, metadata, assoc_user, fee_recipient, creator_vault,
        global_vol, user_vol, // writable non-signers
    ];
    keys.extend_from_slice(extra_tail);
    let ro_start = keys.len();
    keys.extend_from_slice(&[
        mint_authority, global, mpl, system_program(), token_program, ata_program, rent,
        event_authority, fee_config, fee_program, pump,
    ]);
    let num_ro = (keys.len() - ro_start) as u8;
    let idx = |a: &Address| keys.iter().position(|k| k == a).unwrap() as u8;

    let create_accts = vec![
        idx(&m), idx(&mint_authority), idx(&bonding_curve), idx(&assoc_bc), idx(&global),
        idx(&mpl), idx(&metadata), idx(&p), idx(&system_program()), idx(&token_program),
        idx(&ata_program), idx(&rent), idx(&event_authority), idx(&pump),
    ];
    let buy_accts = vec![
        idx(&global), idx(&fee_recipient), idx(&m), idx(&bonding_curve), idx(&assoc_bc),
        idx(&assoc_user), idx(&p), idx(&system_program()), idx(&token_program),
        idx(&creator_vault), idx(&event_authority), idx(&pump), idx(&global_vol),
        idx(&user_vol), idx(&fee_config), idx(&fee_program),
    ];
    let pump_idx = idx(&pump);
    let ixs = vec![
        ix(pump_idx, create_accts, create_data(name, &name[..3], "https://example.invalid/meta.json", &p)),
        ix(pump_idx, buy_accts, buy_data(35_000_000_000_000, 1_500_000_000)),
    ];
    let header = MessageHeader {
        num_required_signatures: 2,
        num_readonly_signed_accounts: 0,
        num_readonly_unsigned_accounts: num_ro,
    };
    (header, keys, ixs)
}

struct Line {
    format: &'static str,
    kind: &'static str,
    mint: Option<Address>,
    creator: Option<Address>,
}

fn main() {
    let out_dir = PathBuf::from(std::env::args().nth(1).expect("usage: v1-fixture-gen <out-dir>"));
    fs::create_dir_all(&out_dir).unwrap();

    let blockhash = Hash::new_from_array([7u8; 32]);
    let memo = addr_b58(MEMO_PROGRAM);
    let mut lines: Vec<(VersionedTransaction, Line)> = Vec::new();

    // --- Entry 0: legacy transfer, v0 with an address-lookup table ---------
    let a = signer(1);
    let legacy_transfer = sign(
        VersionedMessage::Legacy(solana_message::legacy::Message {
            header: MessageHeader { num_required_signatures: 1, num_readonly_signed_accounts: 0, num_readonly_unsigned_accounts: 1 },
            account_keys: vec![addr_of(&a), plain(0xA0, 1), system_program()],
            recent_blockhash: blockhash,
            instructions: vec![ix(2, vec![0, 1], transfer_data(1_000_000))],
        }),
        &[&a],
    );
    lines.push((legacy_transfer, Line { format: "legacy", kind: "transfer", mint: None, creator: None }));

    let b = signer(2);
    let v0_alt = sign(
        VersionedMessage::V0(v0::Message {
            header: MessageHeader { num_required_signatures: 1, num_readonly_signed_accounts: 0, num_readonly_unsigned_accounts: 1 },
            account_keys: vec![addr_of(&b), memo],
            recent_blockhash: blockhash,
            // Index 2 and 3 come from the lookup table.
            instructions: vec![ix(1, vec![0, 2, 3], b"v0 with ALT".to_vec())],
            address_table_lookups: vec![v0::MessageAddressTableLookup {
                account_key: plain(0xA1, 2),
                writable_indexes: vec![0],
                readonly_indexes: vec![5],
            }],
        }),
        &[&b],
    );
    lines.push((v0_alt, Line { format: "v0", kind: "alt", mint: None, creator: None }));
    let entry0_len = lines.len();

    // --- Entry 1: v1 pump.fun create+buy, legacy pump.fun create+buy -------
    let (p1, m1) = (signer(11), signer(12));
    let (h, keys, ixs) = pump_create_and_buy(&p1, &m1, 1, "VoneCoin", &[]);
    let v1_create = sign(
        VersionedMessage::V1(v1::Message {
            header: h,
            config: v1::TransactionConfig::empty()
                .with_priority_fee(30_000)
                .with_compute_unit_limit(150_000)
                .with_loaded_accounts_data_size_limit(256 * 1024),
            lifetime_specifier: blockhash,
            account_keys: keys,
            instructions: ixs,
        }),
        &[&p1, &m1],
    );
    lines.push((v1_create, Line { format: "v1", kind: "pump_create", mint: Some(addr_of(&m1)), creator: Some(addr_of(&p1)) }));

    let (p2, m2) = (signer(21), signer(22));
    let (h, keys, ixs) = pump_create_and_buy(&p2, &m2, 2, "LegacyCoin", &[]);
    let legacy_create = sign(
        VersionedMessage::Legacy(solana_message::legacy::Message { header: h, account_keys: keys, recent_blockhash: blockhash, instructions: ixs }),
        &[&p2, &m2],
    );
    lines.push((legacy_create, Line { format: "legacy", kind: "pump_create", mint: Some(addr_of(&m2)), creator: Some(addr_of(&p2)) }));
    let entry1_len = lines.len();

    // --- Entry 2: a 3 KB v1 memo (> 1232 B), v0 pump.fun create+buy, a v1
    //     with every config field and two signers ------------------------
    let c = signer(31);
    let big_v1 = sign(
        VersionedMessage::V1(v1::Message {
            header: MessageHeader { num_required_signatures: 1, num_readonly_signed_accounts: 0, num_readonly_unsigned_accounts: 1 },
            config: v1::TransactionConfig::empty().with_compute_unit_limit(20_000).with_loaded_accounts_data_size_limit(64 * 1024),
            lifetime_specifier: blockhash,
            account_keys: vec![addr_of(&c), memo],
            instructions: vec![ix(1, vec![], vec![b'm'; 3000])],
        }),
        &[&c],
    );
    lines.push((big_v1, Line { format: "v1", kind: "big_memo", mint: None, creator: None }));

    let (p3, m3) = (signer(41), signer(42));
    let (h, keys, ixs) = pump_create_and_buy(&p3, &m3, 3, "VzeroCoin", &[]);
    let v0_create = sign(
        VersionedMessage::V0(v0::Message { header: h, account_keys: keys, recent_blockhash: blockhash, instructions: ixs, address_table_lookups: vec![] }),
        &[&p3, &m3],
    );
    lines.push((v0_create, Line { format: "v0", kind: "pump_create", mint: Some(addr_of(&m3)), creator: Some(addr_of(&p3)) }));

    let (d1, d2) = (signer(51), signer(52));
    let v1_full = sign(
        VersionedMessage::V1(v1::Message {
            header: MessageHeader { num_required_signatures: 2, num_readonly_signed_accounts: 1, num_readonly_unsigned_accounts: 1 },
            config: v1::TransactionConfig::empty()
                .with_priority_fee(1)
                .with_compute_unit_limit(1_400_000)
                .with_loaded_accounts_data_size_limit(1)
                .with_heap_size(64 * 1024),
            lifetime_specifier: blockhash,
            account_keys: vec![addr_of(&d1), addr_of(&d2), plain(0xA2, 5), system_program()],
            instructions: vec![ix(3, vec![0, 2], transfer_data(5)), ix(3, vec![1, 2], transfer_data(6))],
        }),
        &[&d1, &d2],
    );
    lines.push((v1_full, Line { format: "v1", kind: "full_config", mint: None, creator: None }));

    // --- Assemble with the official Entry type -----------------------------
    let txs: Vec<VersionedTransaction> = lines.iter().map(|(t, _)| t.clone()).collect();
    let entries = vec![
        Entry { num_hashes: 3, hash: Hash::new_from_array([1u8; 32]), transactions: txs[..entry0_len].to_vec() },
        Entry { num_hashes: 5, hash: Hash::new_from_array([2u8; 32]), transactions: txs[entry0_len..entry1_len].to_vec() },
        Entry { num_hashes: 0, hash: Hash::new_from_array([3u8; 32]), transactions: vec![] }, // tick
        Entry { num_hashes: 9, hash: Hash::new_from_array([4u8; 32]), transactions: txs[entry1_len..].to_vec() },
    ];
    let bytes = wincode::serialize(&entries).expect("serialize entries");
    let back: Vec<Entry> = wincode::deserialize(&bytes).expect("entries round trip");
    assert_eq!(back, entries);
    fs::write(out_dir.join("mixed_entries.bin"), &bytes).unwrap();

    let mut manifest = String::from(
        "# Generated by tools/v1-fixture-gen (solana-entry 4.3 + wincode). Do not edit.\n\
         # index format kind first_signature mint creator\n",
    );
    for (i, (tx, l)) in lines.iter().enumerate() {
        writeln!(
            manifest,
            "{i} {} {} {} {} {}",
            l.format,
            l.kind,
            bs58::encode(tx.signatures[0].as_ref()).into_string(),
            l.mint.as_ref().map(b58).unwrap_or_else(|| "-".into()),
            l.creator.as_ref().map(b58).unwrap_or_else(|| "-".into()),
        )
        .unwrap();
    }
    fs::write(out_dir.join("mixed_entries.manifest"), manifest).unwrap();

    eprintln!("wrote fixtures to {}", out_dir.display());
}
