use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::env;
use std::str::FromStr;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Broker ID in the cluster
    pub broker_id: u32,

    /// Server listening address
    pub listen_addr: String,

    /// Port to listen on
    pub port: u16,

    /// Cluster bootstrap servers
    pub bootstrap_servers: Vec<String>,

    /// Storage path
    pub data_dir: String,

    /// Replication factor
    pub replication_factor: u16,

    /// Min in-sync replicas
    pub min_insync_replicas: u16,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            broker_id: 1,
            listen_addr: "0.0.0.0".to_string(),
            port: 9092,
            bootstrap_servers: vec![],
            data_dir: "./data".to_string(),
            replication_factor: 3,
            min_insync_replicas: 2,
        }
    }
}

impl Config {
    /// Load configuration from environment variables or defaults
    pub fn from_env() -> Result<Self> {
        let mut config = Self::default();

        if let Some(broker_id) = read_env("BROKER_ID")? {
            config.broker_id = parse_value("BROKER_ID", &broker_id)?;
        }

        if let Some(listen_addr) = read_env("LISTEN_ADDR")? {
            config.listen_addr = listen_addr;
        }

        if let Some(port) = read_env("PORT")? {
            config.port = parse_value("PORT", &port)?;
        }

        if let Some(data_dir) = read_env("DATA_DIR")? {
            config.data_dir = data_dir;
        }

        Ok(config)
    }
}

fn read_env(name: &str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(err) => Err(err).with_context(|| format!("failed to read {name}")),
    }
}

fn parse_value<T>(name: &str, value: &str) -> Result<T>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    value
        .parse()
        .map_err(|err| anyhow::anyhow!("invalid value for {name}: {value:?}: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_invalid_numeric_values_are_rejected() {
        assert!(parse_value::<u32>("BROKER_ID", "not-a-number").is_err());
        assert!(parse_value::<u16>("PORT", "65536").is_err());
    }

    #[test]
    fn test_valid_numeric_values_are_parsed() {
        assert_eq!(parse_value::<u32>("BROKER_ID", "42").unwrap(), 42);
        assert_eq!(parse_value::<u16>("PORT", "9093").unwrap(), 9093);
    }
}
