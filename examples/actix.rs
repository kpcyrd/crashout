use anyhow::{Context, Result};
use env_logger::Env;
use std::env;
use std::net::SocketAddr;
/*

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
*/

use actix_web::{App, HttpServer, Responder, get, middleware::Logger};

#[get("/")]
async fn index() -> impl Responder {
    "Hello World!"
}

#[actix_web::main]
async fn main() -> Result<()> {
    let addr = env::args()
        .nth(1)
        .context("Missing address argument")?
        .parse::<SocketAddr>()?;

    println!("[*] Listening on {addr}");
    env_logger::init_from_env(Env::new().default_filter_or("info"));

    HttpServer::new(|| App::new().wrap(Logger::default()).service(index))
        .bind(addr)?
        .run()
        .await?;

    Ok(())
}
