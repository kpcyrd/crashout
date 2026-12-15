use clap::Parser;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Parser)]
pub struct Args {
    #[arg(short, long)]
    pub config: Option<PathBuf>,
    #[arg(short = 'n', long, default_value = "4096")]
    pub limit: u64,
    pub target: SocketAddr,
}
