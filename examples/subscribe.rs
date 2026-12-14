//! Minimal ShredStream client: subscribes to `SubscribeEntries` on a
//! `deshred` (or any Jito ShredStream proxy) and prints one line per batch.
//!
//! ```text
//! cargo run --example subscribe -- http://127.0.0.1:9999
//! ```

#[allow(clippy::all, clippy::pedantic)]
mod proto {
    include!("../src/generated/shredstream.rs");
}

use proto::{shredstream_proxy_client::ShredstreamProxyClient, SubscribeEntriesRequest};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:9999".to_string());
    let mut client = ShredstreamProxyClient::connect(url)
        .await?
        .max_decoding_message_size(64 * 1024 * 1024);
    let mut stream = client
        .subscribe_entries(SubscribeEntriesRequest {})
        .await?
        .into_inner();
    while let Some(entry) = stream.message().await? {
        let txs = deshred::entries::decode_entries(&entry.entries).txs.len();
        println!(
            "slot {} bytes {} txs {}",
            entry.slot,
            entry.entries.len(),
            txs
        );
    }
    Ok(())
}
