use anyhow::{Context, Result};
use std::env;
use std::net::SocketAddr;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<!> {
    let addr = env::args()
        .nth(1)
        .context("Missing address argument")?
        .parse::<SocketAddr>()?;

    println!("[*] Listening on {addr}");
    let socket = TcpListener::bind(addr).await?;

    loop {
        let Ok((mut socket, addr)) = socket.accept().await.inspect_err(|err| {
            println!("[!] Failed to accept connection: {err:#}");
        }) else {
            continue;
        };

        println!("[>] Accepted connection from {addr}");
        tokio::spawn(async move {
            let (mut rx, mut tx) = socket.split();
            if let Err(err) = tokio::io::copy(&mut rx, &mut tx).await {
                println!("[!] Error while echoing to {addr}: {err:#}");
            }
            println!("[<] Connection from {addr} closed");
        });
    }
}
