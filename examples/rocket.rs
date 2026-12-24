use anyhow::{Context, Result};
use rocket::{get, routes};
use std::env;
use std::net::SocketAddr;

#[get("/")]
fn index() -> &'static str {
    "Hello, world!"
}

#[rocket::main]
async fn main() -> Result<()> {
    let addr = env::args()
        .nth(1)
        .context("Missing address argument")?
        .parse::<SocketAddr>()?;

    let _rocket = rocket::custom(rocket::Config {
        address: addr.ip(),
        port: addr.port(),
        ..Default::default()
    })
    .mount("/", routes![index])
    .launch()
    .await?;

    Ok(())
}
