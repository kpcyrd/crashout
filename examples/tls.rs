use anyhow::{Context, Result};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use std::env;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, crypto::aws_lc_rs::default_provider},
};

const ALGORITHM: &rcgen::SignatureAlgorithm = &rcgen::PKCS_ECDSA_P384_SHA384;

#[tokio::main]
async fn main() -> Result<!> {
    let addr = env::args()
        .nth(1)
        .context("Missing address argument")?
        .parse::<SocketAddr>()?;

    let mut params = CertificateParams::default();

    // configure CN= distinguished name
    // this is mandatory but not really used by anything
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, "flowers are blooming in antarctica");

    let keypair = KeyPair::generate_for(ALGORITHM).context("Failed to generate keypair")?;
    let cert = params
        .self_signed(&keypair)
        .context("Failed to generate certificate")?;

    let pem = cert.pem();
    println!("{}", pem.trim_end());

    let config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().to_owned()], keypair.into())
        .context("Failed to create TLS server config")?;

    let tls = TlsAcceptor::from(Arc::new(config));

    println!("[*] Listening on {addr}");
    let socket = TcpListener::bind(addr).await?;

    loop {
        let Ok((socket, addr)) = socket.accept().await.inspect_err(|err| {
            println!("[!] Failed to accept connection: {err:#}");
        }) else {
            continue;
        };

        println!("[>] Accepted connection from {addr}");
        let tls = tls.clone();
        tokio::spawn(async move {
            let Ok(mut socket) = tls.accept(socket).await else {
                println!("[!] Failed to accept TLS connection from {addr}");
                return;
            };

            println!("[+] TLS connection established with {addr}");

            let mut buf = [0u8; 128];

            while let Ok(n) = socket
                .read(&mut buf)
                .await
                .inspect_err(|err| println!("[!] Read error: {err:#}"))
                && n > 0
            {
                let data = bstr::BStr::new(&buf[..n]);
                println!("[#] Recv {addr}: {data:?}");
            }

            println!("[<] Connection from {addr} closed");
        });
    }
}
