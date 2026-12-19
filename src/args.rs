use clap::Parser;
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
    /// Target address to connect to
    pub target: SocketAddr,
}
