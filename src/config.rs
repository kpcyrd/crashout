use crate::errors::*;
use serde::Deserialize;
use std::path::Path;
use tokio::fs;

#[derive(Debug, Default, PartialEq, Deserialize)]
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

#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    Send(String),
    Recv(Recv),
    Throttle {
        reads: Option<Throttle>,
        writes: Option<Throttle>,
    },
    Tls {
        sni: Option<String>,
    },
    Sleep {
        #[serde(default)]
        sec: u64,
        #[serde(default)]
        ms: u64,
    },
    Shutdown,
    Disconnect,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recv {
    Until(String),
    Exact(String),
}

#[derive(Debug, PartialEq, Deserialize)]
pub struct Throttle {
    pub bytes: u64,
    pub sec: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_empty_config() {
        let data = "";
        let config = Config::parse(data).unwrap();
        assert_eq!(config, Config::default());
    }

    #[test]
    fn test_parse_config() {
        let data = r#"
steps:
- send: "hello world"
# 1 byte ever 2 secs
- throttle:
    writes:
      bytes: 1
      sec: 2
- tls:
    sni: "example.com"
- send: "GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"
- recv:
    exact: "HTTP/1.1 200"
- recv:
    until: "\r\n\r\n"
- shutdown:
- sleep:
    sec: 1
    ms: 500
- disconnect:
"#;
        let config = Config::parse(data).unwrap();
        assert_eq!(
            config,
            Config {
                steps: vec![
                    Step::Send("hello world".into()),
                    Step::Throttle {
                        reads: None,
                        writes: Some(Throttle { bytes: 1, sec: 2 }),
                    },
                    Step::Tls {
                        sni: Some("example.com".into())
                    },
                    Step::Send("GET / HTTP/1.1\r\nHost: example.com\r\n\r\n".into()),
                    Step::Recv(Recv::Exact("HTTP/1.1 200".into())),
                    Step::Recv(Recv::Until("\r\n\r\n".into())),
                    Step::Shutdown,
                    Step::Sleep { sec: 1, ms: 500 },
                    Step::Disconnect,
                ]
            }
        );
    }
}
