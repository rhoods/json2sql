//! Connecteurs TLS de `connect` (#247, #259) : sans vérification du certificat pour `prefer` et `require` sans fichier de
//! CA, comme libpq ; avec vérification pour `verify-ca`, `verify-full` et `require` avec `sslrootcert`, sur les racines
//! d'un fichier ou du système.
//!
//! Fonctions :
//! - enum `Roots` — d'où viennent les autorités de confiance : le magasin du système ou un fichier PEM.
//! - struct `CertCheck` — ce que `verify-ca` / `verify-full` demandent : les racines, et le nom d'hôte ou non.
//! - fn `any_cert` — le connecteur de `prefer` et de `require` sans fichier de CA (et des demandes d'annulation) :
//!   chiffre sans vérifier le certificat ; construit une fois.
//! - fn `checking` — le connecteur de `verify-ca` / `verify-full` et de `require` avec `sslrootcert` : vérifie la chaîne sur les racines de `check`, et le
//!   nom d'hôte pour `verify-full`.
//! - fn `checking_config` — la configuration rustls de `checking`.
//! - fn `provider` — le fournisseur `ring`, partagé par tous les connecteurs.
//! - fn `client_config` — la configuration rustls commune : versions sûres, ALPN `postgresql`, vérificateur donné.
//! - fn `root_store` — les autorités de confiance de `Roots`, une erreur claire si aucune n'est lisible.
//! - fn `system_certs` — les certificats du magasin du système, gardés une fois lus ; un échec est retenté.
//! - struct `AcceptAnyCert` — vérificateur qui accepte tout certificat mais contrôle les signatures de la poignée de main.
//! - fn `AcceptAnyCert::verify_server_cert` — accepte le certificat du serveur sans le vérifier.
//! - fn `AcceptAnyCert::verify_tls12_signature` — vérifie la signature TLS 1.2 avec les algorithmes de `ring`.
//! - fn `AcceptAnyCert::verify_tls13_signature` — vérifie la signature TLS 1.3 avec les algorithmes de `ring`.
//! - fn `AcceptAnyCert::supported_verify_schemes` — les schémas de signature que `ring` sait vérifier.
//! - struct `IgnoreName` — vérificateur de `verify-ca` : la chaîne de confiance de webpki, sans le nom d'hôte.
//! - fn `IgnoreName::verify_server_cert` — vérifie la chaîne ; un nom qui ne correspond pas est accepté.
//! - fn `IgnoreName::verify_tls12_signature` — délègue à webpki.
//! - fn `IgnoreName::verify_tls13_signature` — délègue à webpki.
//! - fn `IgnoreName::supported_verify_schemes` — délègue à webpki.

use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::crypto::{ring, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::error::{J2sError, Result};

/// Where the trusted certificate authorities come from (#259).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Roots {
    /// The system's store, `sslrootcert=system` as in libpq 16.
    System,
    /// A PEM file, the `sslrootcert` of the URL or `~/.postgresql/root.crt`.
    File(PathBuf),
}

/// What `verify-ca` and `verify-full` ask: a chain to `roots`, and for `verify-full` the host name too (#259).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertCheck {
    pub roots: Roots,
    /// `verify-full`: the certificate must name the host.
    pub host_name: bool,
}

/// The connector of `prefer`, of `require` without a CA file, and of every cancel request. Like libpq, it encrypts without checking the
/// certificate, so a local server with a self-signed certificate still works (#247).
pub fn any_cert() -> MakeRustlsConnect {
    static TLS: LazyLock<MakeRustlsConnect> = LazyLock::new(|| {
        MakeRustlsConnect::new(client_config(Arc::new(AcceptAnyCert(provider()))))
    });
    TLS.clone()
}

/// The connector of `verify-ca` and `verify-full`: the chain must lead to `check.roots`, and for `verify-full` the
/// certificate must name the host (#259).
pub fn checking(check: &CertCheck) -> Result<MakeRustlsConnect> {
    checking_config(check).map(MakeRustlsConnect::new)
}

/// The rustls configuration of `checking`.
fn checking_config(check: &CertCheck) -> Result<rustls::ClientConfig> {
    let webpki = WebPkiServerVerifier::builder_with_provider(
        Arc::new(root_store(&check.roots)?),
        provider(),
    )
    .build()
    .map_err(|e| J2sError::DbContext(format!("TLS certificate check: {e}")))?;
    let verifier: Arc<dyn ServerCertVerifier> = if check.host_name {
        webpki
    } else {
        Arc::new(IgnoreName(webpki))
    };
    Ok(client_config(verifier))
}

/// The `ring` provider of every connector.
fn provider() -> Arc<CryptoProvider> {
    static PROVIDER: LazyLock<Arc<CryptoProvider>> =
        LazyLock::new(|| Arc::new(ring::default_provider()));
    Arc::clone(&PROVIDER)
}

/// The rustls client configuration of every connector, checking the server with `verifier`.
fn client_config(verifier: Arc<dyn ServerCertVerifier>) -> rustls::ClientConfig {
    let mut config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions")
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    // PostgreSQL 17 requires this ALPN for `sslnegotiation=direct`, and accepts it otherwise, as libpq sends it.
    config.alpn_protocols = vec![b"postgresql".to_vec()];
    config
}

/// The trusted authorities of `roots`; an error that names the file or the store when none can be read.
fn root_store(roots: &Roots) -> Result<RootCertStore> {
    let certs = match roots {
        Roots::System => system_certs()?,
        Roots::File(path) => CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect::<std::result::Result<Vec<_>, _>>)
            .map_err(|e| J2sError::DbContext(format!("sslrootcert {}: {e}", path.display())))?,
    };
    let mut store = RootCertStore::empty();
    store.add_parsable_certificates(certs);
    if store.is_empty() {
        let source = match roots {
            Roots::System => "the system store".to_string(),
            Roots::File(path) => path.display().to_string(),
        };
        return Err(J2sError::DbContext(format!(
            "sslrootcert: no usable CA certificate in {source}"
        )));
    }
    Ok(store)
}

/// The certificates of the system's store (`SSL_CERT_FILE` / `SSL_CERT_DIR` taken into account), kept once read; a
/// failure is not kept, so that the UI sees CAs installed after it started.
fn system_certs() -> Result<Vec<CertificateDer<'static>>> {
    static SYSTEM: std::sync::OnceLock<Vec<CertificateDer<'static>>> = std::sync::OnceLock::new();
    if let Some(certs) = SYSTEM.get() {
        return Ok(certs.clone());
    }
    let found = rustls_native_certs::load_native_certs();
    if found.certs.is_empty() {
        let errors: Vec<String> = found.errors.iter().map(ToString::to_string).collect();
        return Err(J2sError::DbContext(format!(
            "sslrootcert=system: no CA certificate in the system store ({})",
            errors.join("; ")
        )));
    }
    Ok(SYSTEM.get_or_init(|| found.certs).clone())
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

/// The verifier of `verify-ca`: webpki checks the chain, dates and usage; only a host name that does not match is
/// accepted (webpki checks the name after the chain).
#[derive(Debug)]
struct IgnoreName(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for IgnoreName {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use rustls::pki_types::PrivateKeyDer;

    fn fixture(name: &str) -> PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/tls")
            .join(name)
    }

    /// Runs an in-memory handshake between `client` and a server holding `cert`, asking for `host`.
    fn handshake(
        client: rustls::ClientConfig,
        cert: &str,
        key: &str,
        host: &str,
    ) -> std::result::Result<(), rustls::Error> {
        let cert = CertificateDer::from_pem_file(fixture(cert)).unwrap();
        let key = PrivateKeyDer::from_pem_file(fixture(key)).unwrap();
        let server_config = rustls::ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let mut server = rustls::ServerConnection::new(Arc::new(server_config)).unwrap();
        let name = ServerName::try_from(host.to_string()).unwrap();
        let mut client = rustls::ClientConnection::new(Arc::new(client), name).unwrap();
        for _ in 0..10 {
            let mut wire = Vec::new();
            client.write_tls(&mut wire).unwrap();
            server.read_tls(&mut wire.as_slice()).unwrap();
            let _ = server.process_new_packets();
            wire.clear();
            server.write_tls(&mut wire).unwrap();
            client.read_tls(&mut wire.as_slice()).unwrap();
            client.process_new_packets()?;
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
        Ok(())
    }

    /// The connector of `prefer` and `require` encrypts with a server whose certificate is self-signed: `AcceptAnyCert`
    /// takes it, and the handshake signature is still checked (#247).
    #[test]
    fn any_cert_completes_a_handshake_with_a_self_signed_certificate() {
        let client = client_config(Arc::new(AcceptAnyCert(provider())));
        handshake(client, "self_signed.crt", "self_signed.key", "db.example").expect("accepted");
    }

    /// `verify-full` takes a certificate signed by the CA for the right name only; `verify-ca` takes any name (#259).
    #[test]
    fn verify_modes_check_the_chain_and_verify_full_the_name() {
        let config = |host_name, root: &str| {
            checking_config(&CertCheck {
                roots: Roots::File(fixture(root)),
                host_name,
            })
            .unwrap()
        };
        for host_name in [true, false] {
            let ok = |host: &str| {
                handshake(
                    config(host_name, "ca.crt"),
                    "server.crt",
                    "server.key",
                    host,
                )
            };
            assert!(ok("localhost").is_ok(), "{host_name}");
            assert!(ok("127.0.0.1").is_ok(), "{host_name}");
            assert_eq!(
                ok("db.example").is_ok(),
                !host_name,
                "only verify-ca takes another name"
            );
        }
    }

    /// Both verify modes refuse a certificate their roots do not sign (#259).
    #[test]
    fn verify_modes_refuse_a_certificate_from_another_ca() {
        for host_name in [true, false] {
            let roots = Roots::File(fixture("self_signed.crt"));
            let untrusted = handshake(
                checking_config(&CertCheck { roots, host_name }).unwrap(),
                "server.crt",
                "server.key",
                "localhost",
            );
            assert!(
                matches!(
                    untrusted,
                    Err(rustls::Error::InvalidCertificate(
                        CertificateError::UnknownIssuer
                    ))
                ),
                "{untrusted:?}"
            );
        }
    }

    /// A CA file that does not exist or holds no certificate gives an error that names it (#259).
    #[test]
    fn an_unreadable_ca_file_is_named_in_the_error() {
        for file in ["missing.crt", "README.md"] {
            let err = root_store(&Roots::File(fixture(file)))
                .unwrap_err()
                .to_string();
            assert!(err.contains(file), "{err}");
        }
    }
}
