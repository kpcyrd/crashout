use anyhow::{Context, Result};
use axum::{Router, routing::get};
use env_logger::Env;
use std::env;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};
use tracing::Level;

#[tokio::main]
async fn main() -> Result<()> {
    let addr = env::args()
        .nth(1)
        .context("Missing address argument")?
        .parse::<SocketAddr>()?;

    let trace = TraceLayer::new_for_http()
        .make_span_with(DefaultMakeSpan::new().level(Level::INFO))
        .on_response(DefaultOnResponse::new().level(Level::INFO));
    let app = Router::new()
        .route("/", get(|| async { "Hello, World!" }))
        .layer(trace);

    println!("[*] Listening on {addr}");
    env_logger::init_from_env(Env::new().default_filter_or("info"));
    let listener = TcpListener::bind(addr).await.unwrap();

    axum::serve(listener, app).await.unwrap();
    Ok(())
}
