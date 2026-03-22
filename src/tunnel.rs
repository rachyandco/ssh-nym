/// Reliable ordered delivery layer on top of the lossy / reordering Nym mixnet.
///
/// The Nym mixnet provides best-effort delivery with possible reordering. SSH
/// (and TCP in general) requires ordered, reliable byte streams, so we add:
///   • Sequence numbers on every Data message.
///   • A sliding receive window that re-orders arriving packets.
///   • Periodic ACKs so the sender can advance its window.
///   • Retransmit requests when the receiver detects a gap.
///   • Sender-side retransmit on timeout for unacknowledged packets.
///
/// A `TunnelSender` and `TunnelReceiver` are created together; they communicate
/// via in-process channels and interact with the Nym network through the mpsc
/// channels provided at construction time.

use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::interval;

use crate::protocol::{Msg, MAX_CHUNK};

/// How many unacknowledged Data messages the sender may have in flight.
const WINDOW: u64 = 32;
/// How long the sender waits before retransmitting unacked packets.
const RETRANSMIT_TIMEOUT: Duration = Duration::from_secs(10);
/// How many received Data messages between automatic ACKs.
const ACK_EVERY: u64 = 8;

// ──────────────────────────────────────────────────────────
// Sender half
// ──────────────────────────────────────────────────────────

/// Accepts raw bytes from the local TCP side and emits sequenced `Msg::Data`
/// frames toward the Nym network, handling retransmits.
pub struct TunnelSender {
    session_id: u64,
    /// Channel to push outgoing Nym messages onto.
    nym_tx: mpsc::Sender<Msg>,
    /// Channel to receive incoming ACK / Retransmit control messages.
    ctrl_rx: mpsc::Receiver<Msg>,
    /// Next sequence number to assign.
    next_seq: u64,
    /// Window of sent-but-not-yet-acked packets: seq → payload.
    window: BTreeMap<u64, Vec<u8>>,
    /// Sequence number up to (not including) which the peer has acked.
    acked_up_to: u64,
}

impl TunnelSender {
    pub fn new(
        session_id: u64,
        nym_tx: mpsc::Sender<Msg>,
        ctrl_rx: mpsc::Receiver<Msg>,
    ) -> Self {
        Self {
            session_id,
            nym_tx,
            ctrl_rx,
            next_seq: 0,
            window: BTreeMap::new(),
            acked_up_to: 0,
        }
    }

    /// Send a chunk of bytes.  Blocks until the window has room.
    pub async fn send_bytes(&mut self, data: Vec<u8>) -> anyhow::Result<()> {
        // Wait for window space.
        while self.next_seq - self.acked_up_to >= WINDOW {
            self.process_controls().await?;
        }

        let seq = self.next_seq;
        self.next_seq += 1;

        let msg = Msg::Data {
            session_id: self.session_id,
            seq,
            payload: data.clone(),
        };
        self.window.insert(seq, data);
        self.nym_tx.send(msg).await?;
        Ok(())
    }

    /// Drain all available control messages (non-blocking after the first).
    async fn process_controls(&mut self) -> anyhow::Result<()> {
        // Block until at least one control message arrives.
        let msg = self
            .ctrl_rx
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("control channel closed"))?;
        self.handle_ctrl(msg).await?;
        // Then drain the rest without blocking.
        while let Ok(msg) = self.ctrl_rx.try_recv() {
            self.handle_ctrl(msg).await?;
        }
        Ok(())
    }

    async fn handle_ctrl(&mut self, msg: Msg) -> anyhow::Result<()> {
        match msg {
            Msg::Ack { next_seq, .. } => {
                // Remove all acked entries from the window.
                self.window.retain(|&seq, _| seq >= next_seq);
                if next_seq > self.acked_up_to {
                    self.acked_up_to = next_seq;
                }
            }
            Msg::Retransmit { from_seq, .. } => {
                // Retransmit everything in the window from from_seq onward.
                let to_send: Vec<(u64, Vec<u8>)> = self
                    .window
                    .range(from_seq..)
                    .map(|(&seq, data)| (seq, data.clone()))
                    .collect();
                for (seq, payload) in to_send {
                    let msg = Msg::Data {
                        session_id: self.session_id,
                        seq,
                        payload,
                    };
                    self.nym_tx.send(msg).await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Spawn a background task that retransmits stale window entries periodically.
    pub fn spawn_retransmit_watchdog(
        session_id: u64,
        nym_tx: mpsc::Sender<Msg>,
        ctrl_tx: mpsc::Sender<Msg>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = interval(RETRANSMIT_TIMEOUT);
            ticker.tick().await; // skip immediate first tick
            loop {
                ticker.tick().await;
                // Signal ourselves to retransmit from seq 0 — the TunnelSender
                // will only retransmit what's still in the window.
                let _ = ctrl_tx
                    .send(Msg::Retransmit {
                        session_id,
                        from_seq: 0,
                    })
                    .await;
                let _ = nym_tx; // keep alive
            }
        })
    }
}

// ──────────────────────────────────────────────────────────
// Receiver half
// ──────────────────────────────────────────────────────────

/// Accepts sequenced `Msg::Data` frames from the Nym network and emits
/// ordered bytes toward the local TCP side.
pub struct TunnelReceiver {
    session_id: u64,
    /// Channel to push outgoing Nym control messages (Ack/Retransmit) onto.
    nym_tx: mpsc::Sender<Msg>,
    /// Channel to receive incoming Data frames from the Nym network.
    data_rx: mpsc::Receiver<Msg>,
    /// Next sequence number we expect.
    next_expected: u64,
    /// Out-of-order buffer: seq → payload.
    buffer: BTreeMap<u64, Vec<u8>>,
    /// How many in-order packets received since the last ACK.
    since_ack: u64,
}

impl TunnelReceiver {
    pub fn new(
        session_id: u64,
        nym_tx: mpsc::Sender<Msg>,
        data_rx: mpsc::Receiver<Msg>,
    ) -> Self {
        Self {
            session_id,
            nym_tx,
            data_rx,
            next_expected: 0,
            buffer: BTreeMap::new(),
            since_ack: 0,
        }
    }

    /// Return the next in-order chunk of bytes.  Sends ACK/Retransmit as needed.
    pub async fn recv_bytes(&mut self) -> anyhow::Result<Vec<u8>> {
        loop {
            // Check if the next expected packet is already buffered.
            if let Some(payload) = self.buffer.remove(&self.next_expected) {
                self.next_expected += 1;
                self.since_ack += 1;
                if self.since_ack >= ACK_EVERY {
                    self.send_ack().await?;
                    self.since_ack = 0;
                }
                return Ok(payload);
            }

            // Wait for the next arriving Nym message.
            let msg = self
                .data_rx
                .recv()
                .await
                .ok_or_else(|| anyhow::anyhow!("data channel closed"))?;

            match msg {
                Msg::Data { seq, payload, .. } => {
                    if seq == self.next_expected {
                        // In-order — deliver immediately.
                        self.next_expected += 1;
                        self.since_ack += 1;
                        if self.since_ack >= ACK_EVERY {
                            self.send_ack().await?;
                            self.since_ack = 0;
                        }
                        return Ok(payload);
                    } else if seq > self.next_expected {
                        // Out-of-order — buffer and request retransmit of the gap.
                        self.buffer.insert(seq, payload);
                        self.request_retransmit().await?;
                    }
                    // seq < next_expected: duplicate, discard.
                }
                _ => {
                    // Control messages are not expected here; ignore.
                }
            }
        }
    }

    async fn send_ack(&self) -> anyhow::Result<()> {
        self.nym_tx
            .send(Msg::Ack {
                session_id: self.session_id,
                next_seq: self.next_expected,
            })
            .await?;
        Ok(())
    }

    async fn request_retransmit(&self) -> anyhow::Result<()> {
        self.nym_tx
            .send(Msg::Retransmit {
                session_id: self.session_id,
                from_seq: self.next_expected,
            })
            .await?;
        Ok(())
    }

    /// Send a final ACK — call before dropping the receiver.
    pub async fn flush_ack(&self) -> anyhow::Result<()> {
        self.send_ack().await
    }
}

// ──────────────────────────────────────────────────────────
// Helper: split raw bytes into MAX_CHUNK pieces
// ──────────────────────────────────────────────────────────

pub fn chunk(data: &[u8]) -> impl Iterator<Item = &[u8]> {
    data.chunks(MAX_CHUNK)
}
