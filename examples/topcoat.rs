use anyhow::{Context, Result};
use env_logger::Env;
use std::env;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use topcoat::{
    context::Cx,
    router::{module_router, page, tower::TowerLayer},
    view::{View, component, view},
};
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
    let app = module_router!().layer(TowerLayer::new(trace)).build();

    println!("[*] Listening on {addr}");
    let listener = TcpListener::bind(addr).await?;

    env_logger::init_from_env(Env::new().default_filter_or("info"));
    topcoat::serve(listener, app).await.unwrap();

    Ok(())
}

#[page]
async fn home(cx: &Cx) -> topcoat::Result<impl View> {
    Ok(view! {
        <!DOCTYPE html>
        <html>
            <body>
                hello(name: "World")
            </body>
        </html>
    })
}

#[component]
async fn hello(cx: &Cx, name: &str) -> topcoat::Result<impl View> {
    Ok(view! { <h1>"Hello, " (name) "!"</h1> })
}
