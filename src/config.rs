use crate::args::Args;
use crate::errors::*;
use crate::throttle;
use serde::Deserialize;
use std::path::Path;
use tokio::fs;
use tokio::time::Duration;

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

    pub fn default_with_args(args: &Args) -> Self {
        let mut config = Self::default();
        if args.tls {
            config.steps.push(Step::Tls {
                sni: args.server_name.clone(),
                skip_verify: true,
            });
        }
        config
    }
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    Send(String),
    Recv(Recv),
    Throttle(Throttle),
    Unthrottle,
    Tls {
        sni: Option<String>,
        #[serde(default)]
        skip_verify: bool,
    },
    Sleep(Time),
    Shutdown,
    Disconnect,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct Throttle {
    pub reads: Option<throttle::Config>,
    pub writes: Option<throttle::Config>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Time {
    #[serde(default)]
    pub sec: u64,
    #[serde(default)]
    pub ms: u64,
}

impl Time {
    pub fn to_duration(&self) -> Duration {
        Duration::from_secs(self.sec) + Duration::from_millis(self.ms)
    }
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recv {
    Until(String),
    Exact(String),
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
- unthrottle:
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
                    Step::Throttle(Throttle {
                        reads: None,
                        writes: Some(throttle::Config {
                            bytes: 1,
                            time: Time { sec: 2, ms: 0 }
                        }),
                    }),
                    Step::Tls {
                        sni: Some("example.com".into()),
                        skip_verify: false,
                    },
                    Step::Send("GET / HTTP/1.1\r\nHost: example.com\r\n\r\n".into()),
                    Step::Recv(Recv::Exact("HTTP/1.1 200".into())),
                    Step::Unthrottle,
                    Step::Recv(Recv::Until("\r\n\r\n".into())),
                    Step::Shutdown,
                    Step::Sleep(Time { sec: 1, ms: 500 }),
                    Step::Disconnect,
                ]
            }
        );
    }
}
