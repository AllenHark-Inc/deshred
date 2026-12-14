# deshred

[![crates.io](https://img.shields.io/crates/v/allenhark-deshred.svg)](https://crates.io/crates/allenhark-deshred)
[![docs.rs](https://docs.rs/allenhark-deshred/badge.svg)](https://docs.rs/allenhark-deshred)

Turn raw Solana shreds into entry batches, in the same shape a
[Jito ShredStream](https://github.com/jito-labs/shredstream-proxy) proxy
serves them.

`deshred` listens for raw shreds on UDP and does the following:

- parses each Merkle shred;
- collects shreds per slot and per FEC set;
- rebuilds lost data shreds from the coding shreds (Reed-Solomon);
- hands back each entry batch as soon as all of its shreds are present.

The batches go out as:

- **gRPC** `shredstream.ShredstreamProxy/SubscribeEntries`. This is wire-compatible
  with Jito's proxy, so an existing ShredStream client connects unchanged.
  Each message is `Entry { slot, entries }`, and `entries` is the serialized
  `Vec<solana_entry::entry::Entry>`.
- **JSON lines** on stdout, with `--jsonl`: one object per batch. With the
  default `decode` feature, each object also lists the signature and format of
  every transaction in the batch.

It is also a Rust library (`deshred`). The library has no Solana SDK dependency
unless you enable `decode`.

## Install

```sh
cargo install allenhark-deshred
# or the latest main:
cargo install --git https://github.com/AllenHark-Inc/deshred allenhark-deshred
```

This installs a binary called `deshred`. No `protoc` is needed: the gRPC code is
generated ahead of time and lives in `src/generated/`.

## Run

```sh
# Receive shreds on UDP :20000 and serve gRPC on 127.0.0.1:9999 (the defaults).
deshred

# Serve gRPC on every interface and print batches as JSON lines.
deshred --udp 0.0.0.0:20000 --grpc 0.0.0.0:9999 --jsonl

# JSON lines only, no gRPC.
deshred --no-grpc --jsonl | jq -c '{slot, txs: (.txs | length)}'
```

| Flag | Default | |
|---|---|---|
| `--udp <addr>` (`DESHRED_UDP`) | `0.0.0.0:20000` | where raw shreds arrive |
| `--grpc <addr>` (`DESHRED_GRPC`) | `127.0.0.1:9999` | the `SubscribeEntries` server |
| `--no-grpc` | | do not start the gRPC server |
| `--jsonl` | | print batches on stdout |
| `--keep-slots <n>` | `32` | slots kept behind the highest one seen |
| `--recv-buffer <bytes>` | 128 MiB | UDP receive buffer to request |
| `--channel <n>` | `4096` | batches buffered per subscriber before a slow one skips |
| `--stats-secs <n>` | `30` | interval between stats lines on stderr (`0` = never) |

The kernel caps the receive buffer. A full shred feed is several thousand
packets a second, so on Linux raise the cap before you start:

```sh
sudo sysctl -w net.core.rmem_max=134217728
```

`deshred` logs the buffer size it asked for and the size it got. Use
`RUST_LOG=debug` for more detail.

### Where shreds come from

Point any raw-shred source at the UDP port. Examples:
- your validator's or RPC node's shred retransmit or forwarding;
- a shred relay service;
- a ShredStream proxy's raw-shred forwarding.

Each UDP datagram must hold one shred. Any trailing bytes after the shred, such
as a repair nonce, are ignored.

### Consume it

The `subscribe` example is a complete client:

```sh
cargo run --release --example subscribe -- http://127.0.0.1:9999
# slot 1000 bytes 7184 txs 7
```

Any client generated from Jito's `shredstream.proto` works the same way.

## Library

```rust
let mut deshredder = deshred::Deshredder::default();
for batch in deshredder.push(packet) {
    // batch.slot, batch.start_index..=batch.end_index, batch.bytes (Vec<Entry>)
    let decoded = deshred::entries::decode_entries(&batch.bytes); // feature "decode"
    for tx in decoded.txs {
        println!("{} {}", tx.format.as_str(), tx.tx.signatures[0]);
    }
}
```

| Item | |
|---|---|
| `parse(packet)` | parse one shred's headers; borrows the packet |
| `Deshredder::new(keep_slots)` / `push(packet)` | feed packets; returns the batches each packet completed |
| `Deshredder::stats` | running counters: shreds, bad, duplicate, late, recovered, recovery failures, batches, incomplete slots |
| `entries::decode_entries(bytes)` | walk a `Vec<Entry>` one transaction at a time (`decode` feature) |

Cargo features:

| Feature | Default | Adds |
|---|---|---|
| `cli` | yes | the `deshred` binary (tokio, tonic, clap) |
| `decode` | yes | `entries::decode_entries` (solana-transaction 4.x, wincode) |

For the library alone, use `default-features = false` (optionally with
`features = ["decode"]`).

## How it works

**Shreds.** Only Merkle shreds are accepted (variants `0x6_` and `0x7_` for
coding, `0x9_` and `0xb_` for data, including resigned ones). Legacy shreds
were retired from mainnet and are rejected. The header offsets and sizes follow
Agave's `ledger/src/shred.rs`. A data payload is 1,203 bytes and a coding
payload is 1,228.

**Recovery.** When an FEC set has received enough shards (at least `num_data`
of its data and coding shards together), the missing data shreds are rebuilt
with Reed-Solomon over GF(2^8), using the same erasure code Agave uses. A
recovered shred's slot, index and FEC set are checked before its data is used.

**Batches.** An entry batch starts at index 0, or at the index after a shred
flagged `DATA_COMPLETE`. It runs up to the next shred flagged
`DATA_COMPLETE`, and its bytes are the data of those shreds concatenated (as in
Agave's `Shredder::deshred`). A batch is handed back as soon as its shreds are
all present, out of order if need be. It does not wait for the rest of its
FEC set or slot.

**Decoding** (`decode`). Decoding a batch whole with bincode fails if a
single transaction in it is unsupported. That includes every SIMD-0385 v1
transaction (prefix `0x81`, signatures at the end) for decoders older than
solana 4.x. `decode_entries` finds each transaction's length from its structure,
then decodes each one separately with wincode into a solana-transaction 4.x
`VersionedTransaction` (legacy, v0 or v1). A transaction that won't decode is
counted and skipped; the rest of the batch is kept.

## Limits

- **No signature or Merkle-proof checks.** Feed it shreds from a source you
  trust. A malformed shred is counted and dropped, never a panic, but a
  forged shred with valid structure is accepted.
- Memory is bounded by `--keep-slots`: older slots are dropped, and those with
  unfinished batches are counted as `incomplete_slots`.
- A gRPC subscriber that falls more than `--channel` batches behind skips
  batches (and a warning is logged); it is never disconnected.

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --no-default-features -- -D warnings
cargo test
```

To regenerate the fixtures and the gRPC code:

```sh
cargo run --manifest-path tools/v1-fixture-gen/Cargo.toml -- fixtures
cargo run --manifest-path tools/gen-proto/Cargo.toml   # needs protoc
```

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
