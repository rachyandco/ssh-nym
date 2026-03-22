/// ssh-nym client
///
/// Used as an SSH `ProxyCommand`.  Reads raw SSH bytes from stdin and writes
/// them to stdout, tunnelling everything through the Nym mixnet to the server.
///
/// Usage in ~/.ssh/config:
///
///   Host my-private-server
///       ProxyCommand ssh-nym connect <SERVER_NYM_ADDRESS>
///
/// Or directly:
///
///   ssh -o ProxyCommand="ssh-nym connect <ADDR>" user@localhost

use std::collections::BTreeMap;

use anyhow::Context;
use futures::StreamExt;
use nym_sdk::mixnet::{MixnetClientBuilder, MixnetMessageSender, Recipient};
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};
use tracing::{error, info, warn};

use crate::protocol::{decode, encode, Msg, MAX_CHUNK};

pub async fn run(server_addr: &str) -> anyhow::Result<()> {
    // ── Parse server address ───────────────────────────────────────────────
    let server_recipient = Recipient::try_from_base58_string(server_addr)
        .map_err(|e| anyhow::anyhow!("Invalid server Nym address: {e}"))?;

    // ── Connect with an ephemeral identity ────────────────────────────────
    info!("Connecting to Nym mixnet (this may take 10-30 s) …");
    let mut client = MixnetClientBuilder::new_ephemeral()
        .build()
        .context("Failed to build Nym client")?
        .connect_to_mixnet()
        .await
        .context("Failed to connect to Nym mixnet")?;

    let our_addr = client.nym_address().to_string();
    let nym_sender = client.split_sender();

    // ── Send Connect ───────────────────────────────────────────────────────
    let session_id: u64 = rand::random();
    nym_sender
        .send_plain_message(
            server_recipient.clone(),
            encode(&Msg::Connect {
                session_id,
                client_addr: our_addr,
            })?,
        )
        .await
        .context("Failed to send Connect message")?;

    // ── Wait for Connected ─────────────────────────────────────────────────
    info!("Waiting for server to acknowledge connection …");
    loop {
        let raw = client
            .next()
            .await
            .context("Nym stream ended before Connected")?;
        match decode(&raw.message) {
            Ok(Msg::Connected { session_id: sid }) if sid == session_id => break,
            Ok(Msg::Error { reason, .. }) => {
                anyhow::bail!("Server error: {reason}");
            }
            Ok(_) => continue,
            Err(e) => warn!("Decode error while waiting for Connected: {e}"),
        }
    }
    info!("Tunnel established (session {session_id})");

    // ── Set up stdin/stdout ───────────────────────────────────────────────
    let stdin = io::stdin();
    let stdout = io::stdout();

    // ── Spawn stdin→Nym task ──────────────────────────────────────────────
    let (close_tx, mut close_rx) = tokio::sync::oneshot::channel::<()>();

    let nym_sender_clone = nym_sender.clone();
    let server_recipient_clone = server_recipient.clone();
    tokio::spawn(async move {
        let mut reader = stdin;
        let mut seq: u64 = 0;
        let mut buf = vec![0u8; MAX_CHUNK];
        loop {
            let n = match reader.read(&mut buf).await {
                Ok(0) | Err(_) => {
                    let _ = nym_sender_clone
                        .send_plain_message(
                            server_recipient_clone.clone(),
                            encode(&Msg::Close { session_id }).unwrap(),
                        )
                        .await;
                    break;
                }
                Ok(n) => n,
            };

            let msg = Msg::Data {
                session_id,
                seq,
                payload: buf[..n].to_vec(),
            };
            seq += 1;
            if nym_sender_clone
                .send_plain_message(
                    server_recipient_clone.clone(),
                    encode(&msg).unwrap(),
                )
                .await
                .is_err()
            {
                break;
            }
        }
        let _ = close_tx.send(());
    });

    // ── Nym→stdout loop (main task) ───────────────────────────────────────
    let mut stdout_writer = stdout;
    let mut next_expected: u64 = 0;
    let mut buffer: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let mut since_ack: u64 = 0;

    loop {
        // Check if the stdin task has signalled EOF.
        if close_rx.try_recv().is_ok() {
            break;
        }

        let raw = tokio::time::timeout(std::time::Duration::from_secs(300), client.next())
            .await
            .context("Timeout waiting for server data")?
            .context("Nym stream ended")?;

        let msg = match decode(&raw.message) {
            Ok(m) => m,
            Err(e) => {
                warn!("Decode error: {e}");
                continue;
            }
        };

        match msg {
            Msg::Data { session_id: sid, seq, payload } if sid == session_id => {
                if seq < next_expected {
                    // Duplicate — discard.
                    continue;
                }
                buffer.insert(seq, payload);

                // Flush in-order entries to stdout.
                while let Some(payload) = buffer.remove(&next_expected) {
                    if stdout_writer.write_all(&payload).await.is_err() {
                        break;
                    }
                    // Must flush — stdout is buffered; SSH blocks until it sees data.
                    if stdout_writer.flush().await.is_err() {
                        break;
                    }
                    next_expected += 1;
                    since_ack += 1;
                    if since_ack >= 8 {
                        let _ = nym_sender
                            .send_plain_message(
                                server_recipient.clone(),
                                encode(&Msg::Ack {
                                    session_id,
                                    next_seq: next_expected,
                                })?,
                            )
                            .await;
                        since_ack = 0;
                    }
                }

                // Gap → request retransmit.
                if !buffer.is_empty() {
                    let _ = nym_sender
                        .send_plain_message(
                            server_recipient.clone(),
                            encode(&Msg::Retransmit {
                                session_id,
                                from_seq: next_expected,
                            })?,
                        )
                        .await;
                }
            }

            Msg::Close { session_id: sid } if sid == session_id => {
                info!("Server closed session {session_id}");
                break;
            }

            Msg::Error { session_id: sid, reason } if sid == session_id => {
                error!("Server error for session {session_id}: {reason}");
                anyhow::bail!("Server error: {reason}");
            }

            _ => {} // messages for other sessions or unexpected types
        }
    }

    client.disconnect().await;
    Ok(())
}
