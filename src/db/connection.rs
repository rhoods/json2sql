//! `PostgreSQL` connection helper — wraps [`tokio_postgres::connect`] and spawns the
//! background connection driver task.
//!
//! Fonctions :
//! - fn `connect` — ouvre une connexion PG (TLS selon le `sslmode` de l'URL, 10 s au plus) et spawn la tâche pilotant le
//!   protocole en arrière-plan ; la seule façon d'ouvrir une connexion : CLI, contraintes, worker et test de l'IHM (#149).
//! - fn `tls` — le connecteur rustls partagé par `connect` et `cancel_query` : chiffre sans vérifier le certificat, comme
//!   `prefer` et `require` dans libpq (#247).
//! - struct `AcceptAnyCert` — vérificateur rustls qui accepte tout certificat mais contrôle les signatures de la poignée de main.
//! - fn `AcceptAnyCert::verify_server_cert` — accepte le certificat du serveur sans le vérifier.
//! - fn `AcceptAnyCert::verify_tls12_signature` — vérifie la signature TLS 1.2 avec les algorithmes de `ring`.
//! - fn `AcceptAnyCert::verify_tls13_signature` — vérifie la signature TLS 1.3 avec les algorithmes de `ring`.
//! - fn `AcceptAnyCert::supported_verify_schemes` — les schémas de signature que `ring` sait vérifier.
//! - fn `cancel_on_drop` — attend une requête ; abandonnée avant sa fin (Pass 2 interrompue), demande au serveur de l'annuler.
//! - fn `Guard::drop` — garde de `cancel_on_drop` : envoie la demande d'annulation (`cancel_query`) si la requête n'a pas fini.

use std::sync::{Arc, LazyLock};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{ring, CryptoProvider};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use tokio_postgres::{CancelToken, Client};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::error::{J2sError, Result};

/// How long `connect` waits for the server.
pub const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Connect to `PostgreSQL` and return a client, giving up after [`CONNECT_TIMEOUT`].
/// TLS follows the `sslmode` of the URL: `disable`, `prefer` (the default) or `require` (#247).
pub async fn connect(db_url: &str) -> Result<Client> {
    if db_url.contains("sslmode=verify-") {
        return Err(J2sError::DbContext(
            "sslmode=verify-ca and verify-full are not supported yet: use sslmode=require, which encrypts the \
             connection without checking the server certificate"
                .to_string(),
        ));
    }
    let (client, connection) =
        tokio::time::timeout(CONNECT_TIMEOUT, tokio_postgres::connect(db_url, tls()))
            .await
            .map_err(|_| {
                J2sError::DbContext(format!(
                    "PostgreSQL connection timed out ({}s)",
                    CONNECT_TIMEOUT.as_secs()
                ))
            })?
            .map_err(J2sError::Db)?;

    // Spawn the connection task; it drives the protocol in the background.
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("PostgreSQL connection error: {e}");
        }
    });

    Ok(client)
}

/// Awaits `statement`, a query running on `client`. Dropped before it ends (Pass 2 interrupted), it
/// asks the server to cancel the query: dropping the `Client` only closes the connection once the
/// query is over, so the server would run it to the end, holding its locks.
pub async fn cancel_on_drop<T>(
    client: &Client,
    statement: impl std::future::Future<Output = T>,
) -> T {
    struct Guard(Option<CancelToken>);
    impl Drop for Guard {
        fn drop(&mut self) {
            if let (Some(token), Ok(rt)) = (self.0.take(), tokio::runtime::Handle::try_current()) {
                rt.spawn(async move {
                    let _ = token.cancel_query(tls()).await;
                });
            }
        }
    }
    let mut guard = Guard(Some(client.cancel_token()));
    let out = statement.await;
    guard.0 = None;
    out
}

/// The TLS connector of every connection and cancel request. Like `prefer` and `require` in libpq, it encrypts without
/// checking the certificate, so a local server with a self-signed certificate still works (#247).
fn tls() -> MakeRustlsConnect {
    static TLS: LazyLock<MakeRustlsConnect> = LazyLock::new(|| {
        let provider = Arc::new(ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .expect("ring supports the default TLS versions")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyCert(provider)))
            .with_no_client_auth();
        MakeRustlsConnect::new(config)
    });
    TLS.clone()
}

/// Accepts any server certificate, but still checks that the handshake is signed with its key.
#[derive(Debug)]
struct AcceptAnyCert(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_verify_sslmode_is_refused_with_a_clear_message() {
        for mode in ["verify-ca", "verify-full"] {
            let url = format!("postgres://u@127.0.0.1:1/db?sslmode={mode}");
            let err = connect(&url).await.unwrap_err().to_string();
            assert!(err.contains("use sslmode=require"), "{mode}: {err}");
        }
    }
}
