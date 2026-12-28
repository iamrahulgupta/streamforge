use crate::network::protocol::{MessageType, Protocol, ProtocolMessage};
use crate::storage::CppStorage;
use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tracing::{debug, error, info};

const HEADER_SIZE: usize = 6;
const MAX_FRAME_SIZE: usize = 64 * 1024 * 1024;
#[derive(Debug)]
struct BrokerState {
    storage: CppStorage,
    next_offsets: HashMap<String, u64>,
}

impl BrokerState {
    fn new(data_dir: &str) -> Result<Self> {
        let mut storage = CppStorage::new();
        storage.init(data_dir)?;
        Ok(Self {
            storage,
            next_offsets: HashMap::new(),
        })
    }

    fn next_offset(&mut self, prefix: &str) -> Result<u64> {
        if let Some(offset) = self.next_offsets.get(prefix) {
            return Ok(*offset);
        }
        let offset = self.storage.next_offset(prefix)?;
        self.next_offsets.insert(prefix.to_string(), offset);
        Ok(offset)
    }
}

/// Broker network server
#[derive(Debug)]
pub struct BrokerServer {
    broker_id: u32,
    listen_addr: Option<SocketAddr>,
    listener: Option<TcpListener>,
    state: Arc<Mutex<BrokerState>>,
}

impl BrokerServer {
    pub fn new(broker_id: u32) -> Self {
        Self {
            broker_id,
            listen_addr: None,
            listener: None,
            state: Arc::new(Mutex::new(BrokerState {
                storage: CppStorage::new(),
                next_offsets: HashMap::new(),
            })),
        }
    }

    pub fn broker_id(&self) -> u32 {
        self.broker_id
    }

    /// Start the broker server and initialize its durable storage.
    pub async fn start(&mut self, addr: SocketAddr, data_dir: &str) -> Result<()> {
        let state = BrokerState::new(data_dir)?;
        let listener = TcpListener::bind(addr).await?;
        self.listen_addr = Some(addr);
        self.listener = Some(listener);
        self.state = Arc::new(Mutex::new(state));
        info!("Broker {} listening on {}", self.broker_id, addr);
        Ok(())
    }

    /// Accept connections and handle framed requests.
    pub async fn run(&mut self) -> Result<()> {
        let listener = self
            .listener
            .take()
            .ok_or_else(|| anyhow!("Broker {} server not initialized", self.broker_id))?;
        loop {
            let (socket, addr) = listener.accept().await?;
            debug!(
                "Broker {} accepted connection from {}",
                self.broker_id, addr
            );
            let state = Arc::clone(&self.state);
            tokio::spawn(async move {
                if let Err(err) = handle_client(socket, state).await {
                    debug!("Client connection {} ended: {}", addr, err);
                }
            });
        }
    }

    /// Shutdown the broker server.
    pub async fn shutdown(&mut self) -> Result<()> {
        info!("Shutting down broker {} server", self.broker_id);
        self.listen_addr = None;
        self.listener = None;
        Ok(())
    }
}

async fn handle_client(mut socket: TcpStream, state: Arc<Mutex<BrokerState>>) -> Result<()> {
    let protocol = Protocol::new();
    loop {
        let mut header = [0u8; HEADER_SIZE];
        match socket.read(&mut header[..1]).await {
            Ok(0) => return Ok(()),
            Ok(_) => {}
            Err(err) => return Err(err.into()),
        }
        if let Err(err) = socket.read_exact(&mut header[1..]).await {
            if err.kind() == ErrorKind::UnexpectedEof {
                return Ok(());
            }
            return Err(err.into());
        }

        let frame_len = u32::from_be_bytes([header[2], header[3], header[4], header[5]]) as usize;
        if frame_len > MAX_FRAME_SIZE {
            return Err(anyhow!("request frame exceeds {} bytes", MAX_FRAME_SIZE));
        }
        let mut request = vec![0; frame_len];
        socket.read_exact(&mut request).await?;
        let mut frame = header.to_vec();
        frame.extend_from_slice(&request);
        let message = protocol.deserialize(&frame)?;

        let response = {
            let mut state = state.lock().await;
            handle_request(message.message_type, &message.body, &mut state)?
        };
        let frame = protocol.serialize(&ProtocolMessage {
            message_type: message.message_type,
            body: response,
        })?;
        socket.write_all(&frame).await?;
    }
}

fn handle_request(
    message_type: MessageType,
    body: &[u8],
    state: &mut BrokerState,
) -> Result<Vec<u8>> {
    match message_type {
        MessageType::Produce => handle_produce(body, state),
        MessageType::Fetch => handle_fetch(body, state),
        MessageType::CommitOffset => handle_commit_offset(body, state),
        MessageType::FetchOffset => handle_fetch_offset(body, state),
        MessageType::Metadata => Err(anyhow!("metadata requests are not supported yet")),
    }
}

fn handle_produce(body: &[u8], state: &mut BrokerState) -> Result<Vec<u8>> {
    let result = (|| -> Result<(i32, i64)> {
        let mut cursor = 0;
        let topic = read_string_u16(body, &mut cursor)?;
        if topic.is_empty() {
            return Err(anyhow!("topic must not be empty"));
        }
        let requested_partition = read_i32(body, &mut cursor)?;
        if requested_partition < -1 {
            return Err(anyhow!("partition must be -1 or non-negative"));
        }
        let partition = requested_partition.max(0);
        let key = read_bytes_u32(body, &mut cursor)?;
        let value = read_bytes_u32(body, &mut cursor)?;
        ensure_consumed(body, cursor)?;

        if partition != 0 {
            return Err(anyhow!("only partition 0 is supported"));
        }
        let prefix = message_prefix(&topic, partition);
        let offset = state.next_offset(&prefix)?;
        let storage_key = format!("{prefix}{offset}");
        let stored_value = encode_stored_message(&key, &value)?;
        state.storage.write(&storage_key, &stored_value)?;
        state.next_offsets.insert(prefix, offset + 1);
        Ok((partition, offset as i64))
    })();

    match result {
        Ok((partition, offset)) => {
            let mut response = Vec::with_capacity(14);
            response.extend_from_slice(&partition.to_be_bytes());
            response.extend_from_slice(&offset.to_be_bytes());
            response.extend_from_slice(&0i16.to_be_bytes());
            Ok(response)
        }
        Err(err) => {
            error!("Produce request failed: {}", err);
            let mut response = Vec::with_capacity(14);
            response.extend_from_slice(&(-1i32).to_be_bytes());
            response.extend_from_slice(&(-1i64).to_be_bytes());
            response.extend_from_slice(&1i16.to_be_bytes());
            Ok(response)
        }
    }
}

fn handle_fetch(body: &[u8], state: &mut BrokerState) -> Result<Vec<u8>> {
    let result = (|| -> Result<(i64, bool, Vec<u8>, Vec<u8>)> {
        let mut cursor = 0;
        let topic = read_string_u16(body, &mut cursor)?;
        let partition = read_i32(body, &mut cursor)?;
        let requested_offset = read_i64(body, &mut cursor)?;
        ensure_consumed(body, cursor)?;
        if topic.is_empty() || partition < 0 || requested_offset < -1 {
            return Err(anyhow!("invalid fetch request"));
        }

        if partition != 0 {
            return Err(anyhow!("only partition 0 is supported"));
        }
        let prefix = message_prefix(&topic, partition);
        let high_water = state.next_offset(&prefix)?;
        if requested_offset == -1 || requested_offset as u64 >= high_water {
            return Ok((high_water as i64, false, Vec::new(), Vec::new()));
        }
        let storage_key = format!("{prefix}{requested_offset}");
        let stored = state.storage.read(&storage_key)?;
        let (key, value) = decode_stored_message(&stored)?;
        Ok((requested_offset, true, key, value))
    })();

    match result {
        Ok((offset, found, key, value)) => {
            let mut response = Vec::with_capacity(19 + key.len() + value.len());
            response.extend_from_slice(&offset.to_be_bytes());
            response.push(u8::from(found));
            write_bytes_u32(&mut response, &key)?;
            write_bytes_u32(&mut response, &value)?;
            response.extend_from_slice(&0i16.to_be_bytes());
            Ok(response)
        }
        Err(err) => {
            error!("Fetch request failed: {}", err);
            let mut response = Vec::with_capacity(19);
            response.extend_from_slice(&(-1i64).to_be_bytes());
            response.push(0);
            write_bytes_u32(&mut response, &[])?;
            write_bytes_u32(&mut response, &[])?;
            response.extend_from_slice(&1i16.to_be_bytes());
            Ok(response)
        }
    }
}

fn handle_commit_offset(body: &[u8], state: &mut BrokerState) -> Result<Vec<u8>> {
    let result = (|| -> Result<()> {
        let mut cursor = 0;
        let group = read_string_u16(body, &mut cursor)?;
        let topic = read_string_u16(body, &mut cursor)?;
        let partition = read_i32(body, &mut cursor)?;
        let offset = read_i64(body, &mut cursor)?;
        ensure_consumed(body, cursor)?;
        if group.is_empty() || topic.is_empty() || partition < 0 || offset < 0 {
            return Err(anyhow!("invalid offset commit"));
        }
        let key = commit_key(&group, &topic, partition);
        state.storage.write(&key, &offset.to_be_bytes())?;
        Ok(())
    })();
    Ok(if result.is_ok() { 0i16 } else { 1i16 }
        .to_be_bytes()
        .to_vec())
}

fn handle_fetch_offset(body: &[u8], state: &mut BrokerState) -> Result<Vec<u8>> {
    let result = (|| -> Result<i64> {
        let mut cursor = 0;
        let group = read_string_u16(body, &mut cursor)?;
        let topic = read_string_u16(body, &mut cursor)?;
        let partition = read_i32(body, &mut cursor)?;
        ensure_consumed(body, cursor)?;
        if group.is_empty() || topic.is_empty() || partition < 0 {
            return Err(anyhow!("invalid fetch-offset request"));
        }
        let key = commit_key(&group, &topic, partition);
        let value = state.storage.read(&key)?;
        if value.len() != 8 {
            return Err(anyhow!("invalid stored consumer offset"));
        }
        let bytes: [u8; 8] = value
            .as_slice()
            .try_into()
            .map_err(|_| anyhow!("invalid stored consumer offset"))?;
        Ok(i64::from_be_bytes(bytes))
    })();
    let (offset, status) = match result {
        Ok(offset) => (offset, 0i16),
        Err(_) => (-1, 1i16),
    };
    let mut response = offset.to_be_bytes().to_vec();
    response.extend_from_slice(&status.to_be_bytes());
    Ok(response)
}

fn message_prefix(topic: &str, partition: i32) -> String {
    format!("message/{}/{topic}/{partition}/", topic.len())
}

fn commit_key(group: &str, topic: &str, partition: i32) -> String {
    format!(
        "commit/{}/{group}/{}/{topic}/{partition}",
        group.len(),
        topic.len()
    )
}

fn encode_stored_message(key: &[u8], value: &[u8]) -> Result<Vec<u8>> {
    let mut stored = Vec::with_capacity(8 + key.len() + value.len());
    write_bytes_u32(&mut stored, key)?;
    write_bytes_u32(&mut stored, value)?;
    Ok(stored)
}

fn decode_stored_message(stored: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut cursor = 0;
    let key = read_bytes_u32(stored, &mut cursor)?.to_vec();
    let value = read_bytes_u32(stored, &mut cursor)?.to_vec();
    ensure_consumed(stored, cursor)?;
    Ok((key, value))
}

fn read_string_u16(data: &[u8], cursor: &mut usize) -> Result<String> {
    let length = read_u16(data, cursor)? as usize;
    let bytes = take(data, cursor, length)?;
    Ok(std::str::from_utf8(bytes)?.to_string())
}

fn read_bytes_u32<'a>(data: &'a [u8], cursor: &mut usize) -> Result<&'a [u8]> {
    let length = read_u32(data, cursor)? as usize;
    take(data, cursor, length)
}

fn read_u16(data: &[u8], cursor: &mut usize) -> Result<u16> {
    let bytes = take(data, cursor, 2)?;
    Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
}

fn read_u32(data: &[u8], cursor: &mut usize) -> Result<u32> {
    let bytes = take(data, cursor, 4)?;
    Ok(u32::from_be_bytes(bytes.try_into()?))
}

fn read_i32(data: &[u8], cursor: &mut usize) -> Result<i32> {
    let bytes = take(data, cursor, 4)?;
    Ok(i32::from_be_bytes(bytes.try_into()?))
}

fn read_i64(data: &[u8], cursor: &mut usize) -> Result<i64> {
    let bytes = take(data, cursor, 8)?;
    Ok(i64::from_be_bytes(bytes.try_into()?))
}

fn write_bytes_u32(output: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    let length = u32::try_from(bytes.len())?;
    output.extend_from_slice(&length.to_be_bytes());
    output.extend_from_slice(bytes);
    Ok(())
}

fn take<'a>(data: &'a [u8], cursor: &mut usize, length: usize) -> Result<&'a [u8]> {
    let end = cursor
        .checked_add(length)
        .ok_or_else(|| anyhow!("request length overflow"))?;
    let bytes = data
        .get(*cursor..end)
        .ok_or_else(|| anyhow!("incomplete request body"))?;
    *cursor = end;
    Ok(bytes)
}

fn ensure_consumed(data: &[u8], cursor: usize) -> Result<()> {
    if cursor == data.len() {
        Ok(())
    } else {
        Err(anyhow!("unexpected trailing request data"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn test_server_creation() {
        let server = BrokerServer::new(1);
        assert_eq!(server.broker_id(), 1);
    }

    #[test]
    fn test_message_round_trip_survives_storage_restart() {
        let data_dir =
            std::env::temp_dir().join(format!("streamforge-broker-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&data_dir).unwrap();
        let data_dir = data_dir.to_str().unwrap();

        let mut produce = Vec::new();
        produce.extend_from_slice(&5u16.to_be_bytes());
        produce.extend_from_slice(b"topic");
        produce.extend_from_slice(&0i32.to_be_bytes());
        produce.extend_from_slice(&3u32.to_be_bytes());
        produce.extend_from_slice(b"key");
        produce.extend_from_slice(&5u32.to_be_bytes());
        produce.extend_from_slice(b"value");

        {
            let mut state = BrokerState::new(data_dir).unwrap();
            let response = handle_produce(&produce, &mut state).unwrap();
            assert_eq!(i64::from_be_bytes(response[4..12].try_into().unwrap()), 0);
            assert_eq!(i16::from_be_bytes(response[12..14].try_into().unwrap()), 0);
        }

        let mut fetch = Vec::new();
        fetch.extend_from_slice(&5u16.to_be_bytes());
        fetch.extend_from_slice(b"topic");
        fetch.extend_from_slice(&0i32.to_be_bytes());
        fetch.extend_from_slice(&0i64.to_be_bytes());
        {
            let mut state = BrokerState::new(data_dir).unwrap();
            let response = handle_fetch(&fetch, &mut state).unwrap();
            assert_eq!(i64::from_be_bytes(response[..8].try_into().unwrap()), 0);
            assert_eq!(response[8], 1);
            assert_eq!(u32::from_be_bytes(response[9..13].try_into().unwrap()), 3);
            assert_eq!(&response[13..16], b"key");
            assert_eq!(u32::from_be_bytes(response[16..20].try_into().unwrap()), 5);
            assert_eq!(&response[20..25], b"value");
            assert_eq!(i16::from_be_bytes(response[25..27].try_into().unwrap()), 0);
        }
        fs::remove_dir_all(data_dir).unwrap();
    }
}
