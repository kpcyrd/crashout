use crate::errors::*;
use serde::Deserialize;
use std::path::Path;
use tokio::fs;

#[derive(Debug, Default, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub steps: Vec<Step>,
}

impl Config {
    pub fn parse(s: &str) -> Result<Self> {
        let config = serde_saphyr::from_str(s)?;
        Ok(config)
    }

    pub async fn load_from(p: &Path) -> Result<Self> {
        let s = fs::read_to_string(p)
            .await
            .with_context(|| format!("Failed to read file: {p:?}"))?;
        let config = Self::parse(&s).with_context(|| format!("Failed to parse file: {p:?}"))?;
        Ok(config)
    }
}

#[derive(Debug, Deserialize)]
pub enum Step {
    Send(String),
    Disconnect,
}
