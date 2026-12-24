use anyhow::{Context, Result};
use env_logger::Env;
use std::env;
use std::net::SocketAddr;
use warp::Filter;

#[tokio::main]
async fn main() -> Result<()> {
    let addr = env::args()
        .nth(1)
        .context("Missing address argument")?
        .parse::<SocketAddr>()?;

    let log = warp::log("httpd");
    let routes = warp::any().map(|| "Hello, World!").with(log);

    println!("[*] Listening on {addr}");
    env_logger::init_from_env(Env::new().default_filter_or("info"));
    warp::serve(routes).run(addr).await;

    Ok(())
}
