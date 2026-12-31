use anyhow::{anyhow, Context, Result};
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tracing::debug;

/// Broker network client for inter-broker communication
#[derive(Debug)]
pub struct BrokerClient {
    broker_id: u32,
    connections: HashMap<u32, BrokerConnection>,
}

#[derive(Debug, Clone)]
pub struct BrokerConnection {
    pub remote_broker_id: u32,
    pub addr: SocketAddr,
}

impl BrokerClient {
    pub fn new(broker_id: u32) -> Self {
        Self {
            broker_id,
            connections: HashMap::new(),
        }
    }

    pub fn broker_id(&self) -> u32 {
        self.broker_id
    }

    /// Add a connection to another broker
    pub fn add_connection(&mut self, connection: BrokerConnection) {
        if self.connections.contains_key(&connection.remote_broker_id) {
            debug!(
                "Broker {} already has a connection to broker {}",
                self.broker_id, connection.remote_broker_id
            );
            return;
        }

        debug!(
            "Adding connection to broker {} at {}",
            connection.remote_broker_id, connection.addr
        );
        self.connections
            .insert(connection.remote_broker_id, connection);
    }

    /// Send a message to a remote broker
    pub async fn send_to_broker(&self, target_broker_id: u32, data: &[u8]) -> Result<()> {
        debug!(
            "Broker {} sending message to broker {}",
            self.broker_id, target_broker_id
        );

        let connection = self
            .connections
            .get(&target_broker_id)
            .ok_or_else(|| anyhow!("no connection configured for broker {}", target_broker_id))?;
        let mut stream = TcpStream::connect(connection.addr).await.with_context(|| {
            format!(
                "failed to connect to broker {} at {}",
                target_broker_id, connection.addr
            )
        })?;
        stream
            .write_all(data)
            .await
            .with_context(|| format!("failed to send data to broker {}", target_broker_id))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_broker_client_creation() {
        let client = BrokerClient::new(1);
        assert_eq!(client.broker_id(), 1);
    }

    #[test]
    fn test_broker_client_deduplicates_connections() {
        let mut client = BrokerClient::new(1);
        client.add_connection(BrokerConnection {
            remote_broker_id: 2,
            addr: "127.0.0.1:9092".parse().unwrap(),
        });
        client.add_connection(BrokerConnection {
            remote_broker_id: 2,
            addr: "127.0.0.1:9093".parse().unwrap(),
        });

        assert_eq!(client.connections.len(), 1);
        assert_eq!(
            client.connections.get(&2).unwrap().addr,
            "127.0.0.1:9092".parse().unwrap()
        );
    }

    #[tokio::test]
    async fn test_broker_client_sends_to_configured_broker() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let receive = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut received = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut received)
                .await
                .unwrap();
            received
        });

        let mut client = BrokerClient::new(1);
        client.add_connection(BrokerConnection {
            remote_broker_id: 2,
            addr,
        });

        client
            .send_to_broker(2, b"replication payload")
            .await
            .unwrap();
        drop(client);

        assert_eq!(receive.await.unwrap(), b"replication payload");
    }
}
