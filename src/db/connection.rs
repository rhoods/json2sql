//! `PostgreSQL` connection helper — wraps [`tokio_postgres::connect`] and spawns the
//! background connection driver task.
//!
//! Fonctions :
//! - fn `connect` — ouvre une connexion PG (TLS selon le `sslmode` de l'URL, 10 s au plus pour les deux tentatives ;
//!   `prefer` réessaie sans TLS après un échec autre qu'un mauvais mot de passe, comme libpq) ; la seule façon d'ouvrir une connexion : CLI, contraintes, worker et test de l'IHM (#149).
//! - fn `tls` — le connecteur rustls partagé par `connect` et `cancel_query` : chiffre sans vérifier le certificat, comme
//!   `prefer` et `require` dans libpq (#247).
//! - fn `client_config` — la configuration rustls de `tls` : fournisseur `ring`, tout certificat accepté.
//! - fn `parse_config` — lit l'URL ; un `sslmode` refusé donne les valeurs prises en charge ; `require` sur socket Unix
//!   seule (sans `hostaddr`) devient `disable`, comme libpq.
//! - enum `Failure` — pourquoi une tentative de connexion a échoué : délai dépassé ou erreur `tokio-postgres`.
//! - fn `Failure::message` — le texte de l'échec, avec ses causes.
//! - fn `Failure::into_error` — l'échec en `J2sError`.
//! - fn `describe` — une erreur `tokio-postgres` avec ses causes (raison rustls, message du serveur), pas seulement
//!   « db error ».
//! - fn `attempt` — une tentative de connexion, abandonnée à l'échéance commune ; réussie, spawn la tâche qui pilote le protocole.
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
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::error::SqlState;
use tokio_postgres::{CancelToken, Client, Config};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::error::{J2sError, Result};

/// How long `connect` waits for the server.
pub const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Connect to `PostgreSQL` and return a client, giving up after [`CONNECT_TIMEOUT`].
/// TLS follows the `sslmode` of the URL: `disable`, `prefer` (the default) or `require` (#247). As in libpq, a failed
/// `prefer` attempt is tried again without TLS, so a server whose TLS rustls cannot speak still answers in plaintext.
pub async fn connect(db_url: &str) -> Result<Client> {
    let config = parse_config(db_url)?;
    // One deadline for both attempts: `connect` never waits more than `CONNECT_TIMEOUT`.
    let deadline = tokio::time::Instant::now() + CONNECT_TIMEOUT;
    let first = match attempt(&config, deadline).await {
        Ok(client) => return Ok(client),
        // A wrong password is not tried again: it would travel in plaintext and count twice against a lockout.
        Err(Failure::Pg(e))
            if config.get_ssl_mode() == SslMode::Prefer
                && e.code() != Some(&SqlState::INVALID_PASSWORD) =>
        {
            describe(&e)
        }
        Err(failure) => return Err(failure.into_error()),
    };
    let mut plain = config.clone();
    plain.ssl_mode(SslMode::Disable);
    attempt(&plain, deadline).await.map_err(|failure| {
        let second = failure.message();
        J2sError::DbContext(if second == first {
            format!("PostgreSQL connection failed: {first}")
        } else {
            format!("PostgreSQL connection failed: {first}; without TLS: {second}")
        })
    })
}

/// What `sslmode` accepts, said when the URL holds another value.
const SSLMODE_HELP: &str = "sslmode must be disable, prefer or require; verify-ca and verify-full are not supported \
                            yet: use sslmode=require, which encrypts the connection without checking the server \
                            certificate";

/// The URL read by `tokio-postgres`, the password left out of any message. `require` over Unix sockets only becomes
/// `disable`: PostgreSQL has no TLS there, and libpq ignores `sslmode` for them.
fn parse_config(db_url: &str) -> Result<Config> {
    let mut config: Config = db_url.parse().map_err(|e: tokio_postgres::Error| {
        let detail = describe(&e);
        J2sError::DbContext(if detail.contains("`sslmode`") {
            SSLMODE_HELP.to_string()
        } else {
            detail
        })
    })?;
    let hosts = config.get_hosts();
    // A `hostaddr` sends the connection over TCP whatever the host: `require` must stay.
    if config.get_ssl_mode() == SslMode::Require
        && config.get_hostaddrs().is_empty()
        && !hosts.is_empty()
        && hosts.iter().all(|h| !matches!(h, Host::Tcp(_)))
    {
        config.ssl_mode(SslMode::Disable);
    }
    Ok(config)
}

/// Why one connection attempt failed.
enum Failure {
    Timeout,
    Pg(tokio_postgres::Error),
}

impl Failure {
    fn message(&self) -> String {
        match self {
            Self::Timeout => format!(
                "PostgreSQL connection timed out ({}s)",
                CONNECT_TIMEOUT.as_secs()
            ),
            Self::Pg(e) => describe(e),
        }
    }

    fn into_error(self) -> J2sError {
        J2sError::DbContext(match self {
            Self::Timeout => self.message(),
            Self::Pg(_) => format!("PostgreSQL connection failed: {}", self.message()),
        })
    }
}

/// The error with its causes: `tokio-postgres` shows only « error performing TLS handshake » or « db error », and
/// keeps the reason (rustls, server message) in `source` (#247).
fn describe(e: &tokio_postgres::Error) -> String {
    if e.as_db_error().is_some() {
        return super::error::pg_detail(e);
    }
    let mut text = e.to_string();
    let mut cause = std::error::Error::source(e);
    while let Some(c) = cause {
        text.push_str(": ");
        text.push_str(&c.to_string());
        cause = c.source();
    }
    text
}

/// One connection attempt with `config`, given up at `deadline`; on success, the task driving the protocol is spawned.
async fn attempt(
    config: &Config,
    deadline: tokio::time::Instant,
) -> std::result::Result<Client, Failure> {
    let (client, connection) = tokio::time::timeout_at(deadline, config.connect(tls()))
        .await
        .map_err(|_| Failure::Timeout)?
        .map_err(Failure::Pg)?;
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
    static TLS: LazyLock<MakeRustlsConnect> =
        LazyLock::new(|| MakeRustlsConnect::new(client_config()));
    TLS.clone()
}

/// The rustls client configuration of `tls`: the `ring` provider, any certificate accepted by `AcceptAnyCert`.
fn client_config() -> rustls::ClientConfig {
    let provider = Arc::new(ring::default_provider());
    rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyCert(provider)))
        .with_no_client_auth()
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
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;

    /// An `sslmode` that `tokio-postgres` refuses gets the list of supported values, whatever its form.
    #[test]
    fn an_unsupported_sslmode_is_refused_with_the_supported_values() {
        for url in [
            "postgres://u@h/db?sslmode=verify-full",
            "postgres://u@h/db?sslmode=verify-ca",
            "host=h user=u sslmode = verify-full",
            "postgres://u@h/db?sslmode=allow",
        ] {
            let err = parse_config(url).unwrap_err().to_string();
            assert!(err.contains("use sslmode=require"), "{url}: {err}");
        }
    }

    /// PostgreSQL has no TLS over Unix sockets: `require` there becomes `disable`, as libpq ignores it.
    #[cfg(unix)]
    #[test]
    fn require_over_a_unix_socket_only_is_dropped() {
        let mode = |url: &str| parse_config(url).unwrap().get_ssl_mode();
        assert_eq!(
            mode("host=/var/run/postgresql user=u sslmode=require"),
            SslMode::Disable
        );
        assert_eq!(mode("host=db user=u sslmode=require"), SslMode::Require);
        assert_eq!(
            mode("host=/var/run/postgresql hostaddr=10.0.0.5 user=u sslmode=require"),
            SslMode::Require,
            "a hostaddr connects over TCP"
        );
    }

    /// A server that accepts TLS (`S`) and then breaks the handshake, twice. Returns its port.
    async fn broken_tls_server() -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 8];
                let _ = socket.read_exact(&mut buf).await;
                let _ = socket.write_all(b"Sgarbage").await;
            }
        });
        port
    }

    /// `prefer` tries again without TLS after a failed attempt, as libpq does; `require` does not. The causes stay
    /// in the message (#247). A `hostaddr` without `host` (no name for TLS) goes the same way.
    #[tokio::test]
    async fn prefer_tries_again_without_tls_and_keeps_the_causes() {
        for (url, cause, retried) in [
            ("host=127.0.0.1 user=u sslmode=prefer", "handshake", true),
            ("hostaddr=127.0.0.1 user=u", "no hostname", true),
            ("host=127.0.0.1 user=u sslmode=require", "handshake", false),
        ] {
            let port = broken_tls_server().await;
            let err = connect(&format!("{url} port={port}"))
                .await
                .unwrap_err()
                .to_string();
            let first = err.split("without TLS:").next().unwrap_or_default();
            assert!(first.contains(cause), "{url}: {err}");
            assert_eq!(err.contains("without TLS:"), retried, "{url}: {err}");
        }
    }

    /// The connector encrypts with a server whose certificate is self-signed: `AcceptAnyCert` takes it, and the
    /// handshake signature is still checked (#247).
    #[test]
    fn the_connector_completes_a_handshake_with_a_self_signed_certificate() {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::PrivateKeyDer;
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls");
        let cert = CertificateDer::from_pem_file(dir.join("self_signed.crt")).unwrap();
        let key = PrivateKeyDer::from_pem_file(dir.join("self_signed.key")).unwrap();
        let server_config =
            rustls::ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert], key)
                .unwrap();
        let mut server = rustls::ServerConnection::new(Arc::new(server_config)).unwrap();
        let name = ServerName::try_from("db.example").unwrap();
        let mut client = rustls::ClientConnection::new(Arc::new(client_config()), name).unwrap();
        for _ in 0..10 {
            let mut wire = Vec::new();
            client.write_tls(&mut wire).unwrap();
            server.read_tls(&mut wire.as_slice()).unwrap();
            server.process_new_packets().unwrap();
            wire.clear();
            server.write_tls(&mut wire).unwrap();
            client.read_tls(&mut wire.as_slice()).unwrap();
            client
                .process_new_packets()
                .expect("the client accepts the handshake");
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
    }
}
