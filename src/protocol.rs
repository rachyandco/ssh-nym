use serde::{Deserialize, Serialize};

/// Maximum payload size per Nym message (~16 KB to stay well within sphinx packet limits).
pub const MAX_CHUNK: usize = 16 * 1024;

/// All messages exchanged between client and server over the Nym mixnet.
///
/// Every message carries a `session_id` so the server can multiplex multiple
/// independent SSH connections from different (or the same) client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Msg {
    /// Client → Server: open a new tunnel to sshd.
    /// `client_addr` is the client's Nym address encoded as base-58, so the
    /// server knows where to send replies.
    Connect {
        session_id: u64,
        client_addr: String,
    },

    /// Server → Client: tunnel is established, ready to carry data.
    Connected { session_id: u64 },

    /// Bidirectional: a sequenced chunk of raw TCP data.
    Data {
        session_id: u64,
        seq: u64,
        payload: Vec<u8>,
    },

    /// Bidirectional: cumulative ACK — receiver has consumed everything < next_seq.
    Ack {
        session_id: u64,
        next_seq: u64,
    },

    /// Bidirectional: ask the peer to retransmit from `from_seq` onward.
    Retransmit {
        session_id: u64,
        from_seq: u64,
    },

    /// Bidirectional: graceful close of the tunnel.
    Close { session_id: u64 },

    /// Bidirectional: abort with a human-readable reason.
    Error {
        session_id: u64,
        reason: String,
    },
}

impl Msg {
    pub fn session_id(&self) -> u64 {
        match self {
            Msg::Connect { session_id, .. }
            | Msg::Connected { session_id }
            | Msg::Data { session_id, .. }
            | Msg::Ack { session_id, .. }
            | Msg::Retransmit { session_id, .. }
            | Msg::Close { session_id }
            | Msg::Error { session_id, .. } => *session_id,
        }
    }
}

pub fn encode(msg: &Msg) -> anyhow::Result<Vec<u8>> {
    Ok(bincode::serialize(msg)?)
}

pub fn decode(data: &[u8]) -> anyhow::Result<Msg> {
    Ok(bincode::deserialize(data)?)
}
