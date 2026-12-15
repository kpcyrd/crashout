use anyhow::Result;
use clap::Parser;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::{self, Duration, timeout};

#[derive(Debug, Parser)]
pub struct Args {
    /// The address to bind to
    pub addr: SocketAddr,
    /// Limit the number of open file descriptors
    #[arg(short = 'n', long)]
    pub limit: Option<u64>,
    /// Enforce the limit through rlimit
    #[arg(long)]
    pub rlimit: bool,
    /// When failing to accept, delay the retry (milliseconds)
    #[arg(long)]
    pub delay: Option<u64>,
    /// Close connection after read timeout (seconds)
    #[arg(long)]
    pub read_timeout: Option<u64>,
}

#[tokio::main]
async fn main() -> Result<!> {
    let args = Args::parse();
    let addr = args.addr;

    if let Some(limit) = args.limit {
        // TODO: we also want to support other limits

        if args.rlimit {
            rlimit::setrlimit(rlimit::Resource::NOFILE, limit, limit)?;
        }
    }

    let read_timeout = args
        .read_timeout
        .map(Duration::from_secs)
        .unwrap_or(Duration::MAX);

    println!("[*] Listening on {addr}");
    let socket = TcpListener::bind(addr).await?;

    loop {
        let Ok((mut socket, addr)) = socket.accept().await.inspect_err(|err| {
            println!("[!] Failed to accept connection: {err:#}");
        }) else {
            if let Some(delay) = args.delay {
                time::sleep(Duration::from_millis(delay)).await;
            }
            continue;
        };

        println!("[>] Accepted connection from {addr}");
        tokio::spawn(async move {
            let (mut rx, mut tx) = socket.split();

            let mut buf = [0u8; 1024];
            loop {
                let n = match timeout(read_timeout, rx.read(&mut buf)).await {
                    Ok(Ok(0)) => break,
                    Ok(Ok(n)) => n,
                    Ok(Err(err)) => {
                        println!("[!] Failed to read from {addr}: {err:#}");
                        break;
                    }
                    Err(_) => {
                        println!("[!] Read timed out from {addr}");
                        break;
                    }
                };

                if let Err(err) = tx.write_all(&buf[..n]).await {
                    println!("[!] Failed to write to {addr}: {err:#}");
                    break;
                }
            }

            println!("[<] Connection from {addr} closed");
        });
    }
}
