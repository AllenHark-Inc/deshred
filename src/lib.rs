//! # deshred
//!
//! Turn raw Solana shreds (Turbine / ShredStream UDP packets) into completed
//! entry batches: the serialized `Vec<Entry>` bytes a Jito ShredStream proxy
//! serves as `Entry { slot, entries }`.
//!
//! ```no_run
//! let mut deshredder = deshred::Deshredder::default();
//! # let packet: &[u8] = &[];
//! for batch in deshredder.push(packet) {
//!     println!("slot {} batch {}..={} ({} bytes)", batch.slot,
//!         batch.start_index, batch.end_index, batch.bytes.len());
//! }
//! ```
//!
//! With the `decode` feature, [`entries::decode_entries`] walks a batch one
//! transaction at a time (legacy, v0 and SIMD-0385 v1) and skips any it
//! cannot decode instead of failing the whole batch.

pub mod shreds;

#[cfg(feature = "decode")]
pub mod entries;

pub use shreds::{parse, DeshredStats, Deshredder, EntryBatch, Shred, ShredError, ShredKind};
