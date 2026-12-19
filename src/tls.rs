use crate::Context;
use crate::errors::*;
use rustls_platform_verifier::BuilderVerifierExt;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{
    TlsConnector,
    client::TlsStream,
    rustls::{
        self, ClientConfig, DEFAULT_VERSIONS, DigitallySignedStruct, SignatureScheme,
        client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        crypto::{aws_lc_rs::default_provider, verify_tls12_signature, verify_tls13_signature},
        pki_types::{CertificateDer, ServerName, UnixTime},
    },
};

pub fn setup() -> Result<ClientConfig> {
    let tls = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(DEFAULT_VERSIONS)?
        .with_platform_verifier()?
        .with_no_client_auth();
    Ok(tls)
}

#[derive(Debug)]
struct NoCertVerifier;

impl ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let signature_verify_schemes = default_provider().signature_verification_algorithms;
        verify_tls12_signature(message, cert, dss, &signature_verify_schemes)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let signature_verify_schemes = default_provider().signature_verification_algorithms;
        verify_tls13_signature(message, cert, dss, &signature_verify_schemes)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        // Somewhat arbitrary selection
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ECDSA_NISTP521_SHA512,
        ]
    }
}

pub async fn negotiate<T: AsyncRead + AsyncWrite + Unpin>(
    stream: T,
    sni: Option<&str>,
    skip_verify: bool,
    ctx: &Context,
) -> Result<TlsStream<T>> {
    let mut config = ctx.tls.clone();

    let domain = if let Some(sni) = sni {
        sni
    } else {
        config.enable_sni = false;
        "localhost"
    };

    if skip_verify {
        config
            .dangerous()
            .set_certificate_verifier(Arc::new(NoCertVerifier));
    }

    let domain = ServerName::try_from(domain)?.to_owned();

    let connector = TlsConnector::from(Arc::new(config));
    let stream = connector.connect(domain, stream).await?;

    Ok(stream)
}
