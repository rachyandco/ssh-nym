/// ssh-nym server
///
/// Binds a persistent Nym mixnet identity, prints its address, then relays
/// each incoming SSH-over-Nym session to the local sshd (default 127.0.0.1:22).
///
/// Multiple concurrent sessions are supported via session IDs.

use std::collections::HashMap;
use std::path::PathBuf;

use anyhow::Context;
use futures::StreamExt;
use nym_sdk::mixnet::{MixnetClientBuilder, MixnetMessageSender, Recipient, StoragePaths};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use tokio::signal;

use crate::protocol::{decode, encode, Msg, MAX_CHUNK};

/// One active tunnel session on the server side.
struct Session {
    /// Channel to push sequenced bytes toward the TCP socket.
    tcp_tx: mpsc::Sender<Msg>,
    /// Channel to push ACK/Retransmit control frames to the Nym sender task.
    ctrl_tx: mpsc::Sender<Msg>,
}

pub async fn run(sshd_addr: &str, storage_dir: PathBuf) -> anyhow::Result<()> {
    // ── Connect to Nym with a persistent identity ──────────────────────────
    info!("Connecting to Nym mixnet (this may take 10-30 s) …");
    let storage_paths = StoragePaths::new_from_dir(&storage_dir)
        .context("Failed to build storage paths")?;
    let mut client = MixnetClientBuilder::new_with_default_storage(storage_paths)
        .await
        .context("Failed to create storage-backed Nym client builder")?
        .build()
        .context("Failed to build Nym client")?
        .connect_to_mixnet()
        .await
        .context("Failed to connect to Nym mixnet")?;

    let server_addr = *client.nym_address();
    println!("Server Nym address:\n  {server_addr}");
    println!("Share this address with your clients.");
    info!("Listening for connections …");

    // ── Split sender so we can use it from multiple tasks ─────────────────
    let nym_sender = client.split_sender();

    // ── Per-session state ──────────────────────────────────────────────────
    // Maps session_id → Session.
    let mut sessions: HashMap<u64, Session> = HashMap::new();

    // ── Shutdown signal ────────────────────────────────────────────────────
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
        .context("Failed to register SIGTERM handler")?;

    // ── Message loop ───────────────────────────────────────────────────────
    loop {
        let nym_msg = tokio::select! {
            // Graceful shutdown on SIGTERM or Ctrl-C (SIGINT).
            _ = sigterm.recv() => {
                info!("Received SIGTERM, shutting down …");
                break;
            }
            _ = signal::ctrl_c() => {
                info!("Received SIGINT, shutting down …");
                break;
            }
            msg = client.next() => match msg {
                Some(m) => m,
                None => break,
            },
        };
        let raw = nym_msg.message;
        let msg = match decode(&raw) {
            Ok(m) => m,
            Err(e) => {
                warn!("Failed to decode incoming message: {e}");
                continue;
            }
        };

        let sid = msg.session_id();

        match msg {
            // ── New connection ────────────────────────────────────────────
            Msg::Connect {
                session_id,
                ref client_addr,
            } => {
                if sessions.contains_key(&session_id) {
                    warn!("Duplicate Connect for session {session_id}, ignoring");
                    continue;
                }
                info!("New session {session_id} from {client_addr}");

                let client_recipient =
                    match Recipient::try_from_base58_string(client_addr) {
                        Ok(r) => r,
                        Err(e) => {
                            error!("Invalid client address {client_addr}: {e}");
                            continue;
                        }
                    };

                // Open TCP connection to sshd.
                let tcp = match TcpStream::connect(sshd_addr).await {
                    Ok(s) => s,
                    Err(e) => {
                        error!("Cannot connect to sshd at {sshd_addr}: {e}");
                        let _ = nym_sender
                            .send_plain_message(
                                client_recipient,
                                encode(&Msg::Error {
                                    session_id,
                                    reason: format!("sshd unreachable: {e}"),
                                })
                                .unwrap(),
                            )
                            .await;
                        continue;
                    }
                };

                // Notify client.
                let _ = nym_sender
                    .send_plain_message(
                        client_recipient.clone(),
                        encode(&Msg::Connected { session_id }).unwrap(),
                    )
                    .await;

                // Channels:
                //   tcp_tx  → TCP writer task (server→client direction is handled separately)
                //   ctrl_tx → Nym sender task (for ACK/Retransmit coming from client)
                let (tcp_tx, tcp_rx) = mpsc::channel::<Msg>(64);
                let (ctrl_tx, ctrl_rx) = mpsc::channel::<Msg>(64);
                // Channel for outgoing Nym messages (TCP→Nym direction).
                let (out_tx, out_rx) = mpsc::channel::<Msg>(64);

                sessions.insert(
                    session_id,
                    Session {
                        tcp_tx: tcp_tx.clone(),
                        ctrl_tx,
                    },
                );

                // Spawn per-session I/O tasks.
                spawn_session(
                    session_id,
                    client_recipient,
                    tcp,
                    tcp_rx,
                    ctrl_rx,
                    out_tx,
                    out_rx,
                    nym_sender.clone(),
                );
            }

            // ── Incoming data for an existing session ─────────────────────
            Msg::Data { .. } => {
                if let Some(sess) = sessions.get(&sid) {
                    let _ = sess.tcp_tx.send(msg).await;
                }
            }

            // ── ACK / Retransmit from client ──────────────────────────────
            Msg::Ack { .. } | Msg::Retransmit { .. } => {
                if let Some(sess) = sessions.get(&sid) {
                    let _ = sess.ctrl_tx.send(msg).await;
                }
            }

            // ── Close / Error ─────────────────────────────────────────────
            Msg::Close { session_id } | Msg::Error { session_id, .. } => {
                info!("Session {session_id} closed by client");
                sessions.remove(&session_id);
            }

            Msg::Connected { .. } => {} // Server never receives this.
        }
    }

    // ── Graceful shutdown: flush SURB database before exit ─────────────────
    info!("Disconnecting from Nym mixnet …");
    client.disconnect().await;
    info!("Shutdown complete.");

    Ok(())
}

/// Spawns the three async tasks needed for one session:
///   1. `tcp_reader`  — reads from sshd TCP socket → sends Data msgs over Nym
///   2. `tcp_writer`  — receives ordered Data msgs from client → writes to TCP
///   3. `nym_flusher` — drains the outgoing Nym channel
fn spawn_session(
    session_id: u64,
    client_recipient: Recipient,
    tcp: TcpStream,
    // Inbound Data msgs (client→server direction), from main loop.
    mut tcp_rx: mpsc::Receiver<Msg>,
    // Inbound ACK/Retransmit control msgs, from main loop.
    mut ctrl_rx: mpsc::Receiver<Msg>,
    // Outgoing Nym messages produced by this session.
    out_tx: mpsc::Sender<Msg>,
    mut out_rx: mpsc::Receiver<Msg>,
    nym_sender: impl MixnetMessageSender + Send + Sync + Clone + 'static,
) {
    let (mut tcp_read, mut tcp_write) = tcp.into_split();

    // ── Task 1: TCP → Nym (server→client data) ────────────────────────────
    {
        let out_tx = out_tx.clone();
        tokio::spawn(async move {
            let mut seq: u64 = 0;
            let mut buf = vec![0u8; MAX_CHUNK];
            loop {
                match tcp_read.read(&mut buf).await {
                    Ok(0) => {
                        // EOF from sshd.
                        let _ = out_tx.send(Msg::Close { session_id }).await;
                        break;
                    }
                    Ok(n) => {
                        let msg = Msg::Data {
                            session_id,
                            seq,
                            payload: buf[..n].to_vec(),
                        };
                        seq += 1;
                        if out_tx.send(msg).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        error!("TCP read error for session {session_id}: {e}");
                        let _ = out_tx
                            .send(Msg::Error {
                                session_id,
                                reason: e.to_string(),
                            })
                            .await;
                        break;
                    }
                }
            }
        });
    }

    // ── Task 2: Nym → TCP (client→server data) ────────────────────────────
    // We use a simple ordered-delivery buffer here (same logic as TunnelReceiver).
    {
        let out_tx = out_tx.clone();
        tokio::spawn(async move {
            use std::collections::BTreeMap;
            let mut next_expected: u64 = 0;
            let mut buffer: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
            let mut since_ack: u64 = 0;

            loop {
                let msg = match tcp_rx.recv().await {
                    Some(m) => m,
                    None => break,
                };

                if let Msg::Data { seq, payload, .. } = msg {
                    if seq < next_expected {
                        // Duplicate — discard.
                        continue;
                    }
                    buffer.insert(seq, payload);

                    // Flush in-order entries.
                    while let Some(payload) = buffer.remove(&next_expected) {
                        if tcp_write.write_all(&payload).await.is_err() {
                            return;
                        }
                        if tcp_write.flush().await.is_err() {
                            return;
                        }
                        next_expected += 1;
                        since_ack += 1;
                        if since_ack >= 8 {
                            let _ = out_tx
                                .send(Msg::Ack {
                                    session_id,
                                    next_seq: next_expected,
                                })
                                .await;
                            since_ack = 0;
                        }
                    }

                    // Gap detected — request retransmit.
                    if !buffer.is_empty() {
                        let _ = out_tx
                            .send(Msg::Retransmit {
                                session_id,
                                from_seq: next_expected,
                            })
                            .await;
                    }
                }
            }
        });
    }

    // ── Task 3: outgoing Nym flush ─────────────────────────────────────────
    tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let encoded = match encode(&msg) {
                Ok(b) => b,
                Err(_) => continue,
            };
            if nym_sender
                .send_plain_message(client_recipient.clone(), encoded)
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // ── Task 4: handle ACK/Retransmit from client (for server→client stream)
    // For simplicity the server does not implement a retransmit window —
    // it relies on the client requesting specific retransmits. In a future
    // version we can integrate TunnelSender here.
    tokio::spawn(async move {
        while let Some(_msg) = ctrl_rx.recv().await {
            // TODO: feed into a TunnelSender for the server→client direction.
        }
    });
}
