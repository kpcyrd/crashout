use clap::Parser;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Parser)]
pub struct Args {
    /// IO automation config file
    #[arg(short, long)]
    pub config: Option<PathBuf>,
    /// Maximum number of concurrent connections
    #[arg(short = 'n', long, default_value = "4096")]
    pub limit: u64,
    /// Enable TLS handshake (if no config is provided)
    #[arg(short = 'T', long)]
    pub tls: bool,
    /// Send data on the connection (if no config is provided)
    #[arg(short = 'd', long)]
    pub data: Option<OsString>,
    /// Target address to connect to
    pub target: SocketAddr,
    /// Server name for TLS handshake (if enabled and no config is provided)
    pub server_name: Option<String>,
}
