use serde::{Deserialize, Serialize};

/// Protocol version for the framed broker wire protocol.
pub const PROTOCOL_VERSION: u16 = 1;
const HEADER_SIZE: usize = 6;

/// Message types in the broker protocol.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[repr(u16)]
pub enum MessageType {
    Produce = 0,
    Fetch = 1,
    Metadata = 2,
    CommitOffset = 3,
    FetchOffset = 4,
}

impl MessageType {
    pub fn from_code(code: u16) -> Option<Self> {
        match code {
            0 => Some(Self::Produce),
            1 => Some(Self::Fetch),
            2 => Some(Self::Metadata),
            3 => Some(Self::CommitOffset),
            4 => Some(Self::FetchOffset),
            _ => None,
        }
    }
}

/// One decoded request or response frame.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProtocolMessage {
    pub message_type: MessageType,
    pub body: Vec<u8>,
}

/// Codec for the shared `[type:2][body length:4][body]` wire format.
#[derive(Debug)]
pub struct Protocol {
    version: u16,
}

impl Protocol {
    pub fn new() -> Self {
        Self {
            version: PROTOCOL_VERSION,
        }
    }

    pub fn version(&self) -> u16 {
        self.version
    }

    pub fn serialize(&self, message: &ProtocolMessage) -> anyhow::Result<Vec<u8>> {
        let body_len = u32::try_from(message.body.len())?;
        let mut frame = Vec::with_capacity(HEADER_SIZE + message.body.len());
        frame.extend_from_slice(&(message.message_type as u16).to_be_bytes());
        frame.extend_from_slice(&body_len.to_be_bytes());
        frame.extend_from_slice(&message.body);
        Ok(frame)
    }

    pub fn deserialize(&self, frame: &[u8]) -> anyhow::Result<ProtocolMessage> {
        if frame.len() < HEADER_SIZE {
            anyhow::bail!("message too short: {} bytes", frame.len());
        }
        let message_type = u16::from_be_bytes([frame[0], frame[1]]);
        let body_len = u32::from_be_bytes([frame[2], frame[3], frame[4], frame[5]]) as usize;
        if frame.len() - HEADER_SIZE != body_len {
            anyhow::bail!(
                "message length mismatch: expected {}, got {}",
                body_len,
                frame.len() - HEADER_SIZE
            );
        }
        let message_type = MessageType::from_code(message_type)
            .ok_or_else(|| anyhow::anyhow!("unknown message type {}", message_type))?;
        Ok(ProtocolMessage {
            message_type,
            body: frame[HEADER_SIZE..].to_vec(),
        })
    }
}

impl Default for Protocol {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_protocol_creation() {
        assert_eq!(Protocol::new().version(), PROTOCOL_VERSION);
    }

    #[test]
    fn test_message_type_conversion() {
        assert_eq!(MessageType::from_code(0), Some(MessageType::Produce));
        assert_eq!(MessageType::from_code(1), Some(MessageType::Fetch));
        assert_eq!(MessageType::from_code(99), None);
    }

    #[test]
    fn test_serialize_deserialize() {
        let protocol = Protocol::new();
        let message = ProtocolMessage {
            message_type: MessageType::Produce,
            body: vec![1, 2, 3, 4, 5],
        };
        let frame = protocol.serialize(&message).unwrap();
        assert_eq!(&frame[..2], &0u16.to_be_bytes());
        assert_eq!(&frame[2..6], &5u32.to_be_bytes());
        assert_eq!(protocol.deserialize(&frame).unwrap(), message);
    }

    #[test]
    fn test_rejects_trailing_or_truncated_frame() {
        let protocol = Protocol::new();
        assert!(protocol.deserialize(&[0, 0, 0, 0, 0, 1]).is_err());
        assert!(protocol.deserialize(&[0, 0, 0, 0, 0, 0, 1]).is_err());
    }
}
