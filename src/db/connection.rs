//! `PostgreSQL` connection helper — wraps [`tokio_postgres::connect`] and spawns the
//! background connection driver task.
//!
//! Fonctions :
//! - fn `connect` — ouvre une connexion PG (TLS selon le `sslmode` de l'URL, 10 s au plus pour les deux tentatives ;
//!   `prefer` réessaie sans TLS après un échec autre qu'un mauvais mot de passe, comme libpq) ; la seule façon d'ouvrir une connexion : CLI, contraintes, worker et test de l'IHM (#149).
//! - fn `tls` — le connecteur rustls partagé par `connect` et `cancel_query` : chiffre sans vérifier le certificat, comme
//!   `prefer` et `require` dans libpq (#247).
//! - fn `client_config` — la configuration rustls de `tls` : fournisseur `ring`, tout certificat accepté.
//! - fn `sslmode_value` — où l'URL fixe l'option `sslmode` (paramètre ou clé, pas un nom de base ou un mot de passe entre
//!   guillemets qui la contient).
//! - fn `kv_pairs` — les paires `clé = valeur` d'une chaîne libpq `key=value`, guillemets et `\\` compris.
//! - fn `parse_error` — l'erreur d'une URL illisible : les valeurs prises en charge pour un `sslmode` refusé, la cause sinon.
//! - fn `fit_tls_to_hosts` — les hôtes comme TLS les demande : `require` sur socket Unix seule devient `disable`, un `hostaddr`
//!   sans `host` prend son adresse comme nom, `require` sur `hostaddr` avec un répertoire de socket est refusé.
//! - fn `url_sslmode_value` — `sslmode_value` pour une URL `postgres://`, découpée comme `tokio-postgres` la découpe.
//! - type `Chars` — les caractères d'une chaîne `key=value`, avec leur position.
//! - fn `skip_while` — avance un itérateur de caractères de `kv_pairs` tant qu'ils vérifient `f`.
//! - fn `allow_as_prefer` — l'URL avec `sslmode=allow` lu comme `prefer`, comme `PGSSLMODE=allow`.
//! - fn `seconds` — une durée pour un message (`8 s`, `0.4 s`).
//! - fn `parse_config` — lit l'URL (sans `sslmode`, `PGSSLMODE` le donne) ; un `sslmode` refusé donne les valeurs prises en charge ; `require` sur socket Unix
//!   seule (sans `hostaddr`) devient `disable`, comme libpq.
//! - enum `Failure` — pourquoi une tentative de connexion a échoué : délai dépassé ou erreur `tokio-postgres`.
//! - fn `Failure::message` — le texte de l'échec, avec ses causes.
//! - fn `Failure::into_error` — l'échec en `J2sError`.
//! - fn `describe` — une erreur `tokio-postgres` avec ses causes (raison rustls, message du serveur), pas seulement
//!   « db error ».
//! - fn `connect_within` — `connect` une fois l'URL lue, avec son délai : en `prefer`, la tentative TLS a l'essentiel du
//!   délai (4/5), la tentative en clair le reste.
//! - fn `both_failed` — l'erreur d'une connexion `prefer` dont les deux tentatives ont échoué : les deux causes.
//! - fn `Failure::is_wrong_password` — l'échec est un mauvais mot de passe (28P01), qui n'est pas réessayé.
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
use tokio_postgres::config::{Host, SslMode, SslNegotiation};
use tokio_postgres::error::SqlState;
use tokio_postgres::{CancelToken, Client, Config};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::error::{J2sError, Result};

/// How long `connect` waits for the server.
pub const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Connect to `PostgreSQL` and return a client, giving up after [`CONNECT_TIMEOUT`].
/// TLS follows the `sslmode` of the URL, else `PGSSLMODE`: `disable`, `prefer` (the default) or `require` (#247). As in
/// libpq, a failed `prefer` attempt is tried again without TLS, so a server whose TLS rustls cannot speak still answers
/// in plaintext; a wrong password is not tried again.
pub async fn connect(db_url: &str) -> Result<Client> {
    let config = parse_config(db_url, std::env::var("PGSSLMODE").ok().as_deref())?;
    connect_within(&config, CONNECT_TIMEOUT).await
}

/// `connect` once the URL is read, giving up after `timeout` for both attempts together.
async fn connect_within(config: &Config, timeout: std::time::Duration) -> Result<Client> {
    let now = tokio::time::Instant::now();
    let deadline = now + timeout;
    let prefer = config.get_ssl_mode() == SslMode::Prefer;
    // In `prefer`, TLS gets 4/5 of the time: a slow server that requires TLS (cold start, latency) still has 8 s, and a
    // handshake that never ends leaves the rest for plaintext.
    let first_deadline = if prefer {
        now + timeout * 4 / 5
    } else {
        deadline
    };
    let first = match attempt(config, first_deadline).await {
        Ok(client) => return Ok(client),
        Err(Failure::Timeout(after)) if prefer => {
            format!(
                "the first attempt (TLS allowed) timed out after {}",
                seconds(after)
            )
        }
        // A wrong password is not tried again: it would travel in plaintext and count twice against a lockout.
        Err(failure) if prefer && !failure.is_wrong_password() => failure.message(),
        Err(failure) => return Err(failure.into_error()),
    };
    let mut plain = config.clone();
    plain.ssl_mode(SslMode::Disable);
    attempt(&plain, deadline)
        .await
        .map_err(|failure| both_failed(&first, &failure))
}

/// The error of a `prefer` connection whose two attempts failed: both causes, once if they are the same.
fn both_failed(first: &str, second: &Failure) -> J2sError {
    let second = second.message();
    J2sError::DbContext(if second == first {
        format!("PostgreSQL connection failed: {first}")
    } else {
        format!("PostgreSQL connection failed: {first}; without TLS: {second}")
    })
}

/// What `sslmode` accepts, said when the URL holds another value.
const SSLMODE_HELP: &str = "sslmode must be disable, prefer or require; verify-ca and verify-full are not supported \
                            yet: use sslmode=require, which encrypts the connection without checking the server \
                            certificate";

/// The URL read by `tokio-postgres`, the password left out of any message. Without `sslmode` in the URL, `pg_sslmode`
/// (the `PGSSLMODE` of the environment, as libpq reads it) gives it; `allow` is read as `prefer` in both.
fn parse_config(db_url: &str, pg_sslmode: Option<&str>) -> Result<Config> {
    let sslmode = sslmode_value(db_url);
    let url_has_sslmode = sslmode.is_some();
    let mut config: Config = allow_as_prefer(db_url, sslmode)
        .parse()
        .map_err(|e| parse_error(&e))?;
    if let Some(mode) = pg_sslmode.filter(|_| !url_has_sslmode) {
        config.ssl_mode(match mode {
            "disable" => SslMode::Disable,
            // libpq's `allow` (plaintext first, then TLS): `prefer` encrypts whenever it can, and never fails where
            // `allow` would connect.
            "prefer" | "allow" => SslMode::Prefer,
            "require" => SslMode::Require,
            _ => return Err(J2sError::DbContext(format!("PGSSLMODE: {SSLMODE_HELP}"))),
        });
    }
    fit_tls_to_hosts(&mut config)?;
    // libpq refuses it too: a failed direct handshake in `prefer` would be tried again in plaintext.
    if config.get_ssl_negotiation() == SslNegotiation::Direct
        && config.get_ssl_mode() == SslMode::Prefer
    {
        return Err(J2sError::DbContext(
            "sslnegotiation=direct needs sslmode=require: with prefer, a failed TLS handshake would fall back to \
             plaintext"
                .to_string(),
        ));
    }
    Ok(config)
}

/// The error of a URL `tokio-postgres` cannot read: the supported values for a refused `sslmode`, the cause otherwise.
fn parse_error(e: &tokio_postgres::Error) -> J2sError {
    let detail = describe(e);
    J2sError::DbContext(if detail.contains("`sslmode`") {
        SSLMODE_HELP.to_string()
    } else {
        detail
    })
}

/// The hosts as TLS needs them, as libpq does: `require` over Unix sockets only becomes `disable` (PostgreSQL has no
/// TLS there); a `hostaddr` without `host` gets its address as host, the name `tokio-postgres` gives TLS; `require`
/// over a `hostaddr` whose host is a socket directory is refused, `tokio-postgres` having no name for TLS there.
fn fit_tls_to_hosts(config: &mut Config) -> Result<()> {
    let addrs = config.get_hostaddrs().to_vec();
    if config.get_hosts().is_empty() {
        for addr in &addrs {
            config.host(addr.to_string());
        }
    }
    let unix_only = config
        .get_hosts()
        .iter()
        .all(|h| !matches!(h, Host::Tcp(_)));
    if config.get_ssl_mode() != SslMode::Require || !unix_only || config.get_hosts().is_empty() {
        return Ok(());
    }
    if addrs.is_empty() {
        config.ssl_mode(SslMode::Disable);
        return Ok(());
    }
    Err(J2sError::DbContext(
        "sslmode=require with hostaddr needs host to be the server name, not a socket directory: TLS takes its name \
         from host"
            .to_string(),
    ))
}

/// Where the URL sets the `sslmode` option: the byte range of its value, the last one if it is given twice. The URL is
/// cut as `tokio-postgres` cuts it, so that no character of a name or a password (`?`, `@`, `&`, `=`, quotes, spaces)
/// can hide the option or make one up: see `url_sslmode_value` and `kv_pairs`.
fn sslmode_value(db_url: &str) -> Option<std::ops::Range<usize>> {
    let rest = db_url
        .strip_prefix("postgresql://")
        .or_else(|| db_url.strip_prefix("postgres://"));
    if let Some(rest) = rest {
        return url_sslmode_value(db_url, db_url.len() - rest.len());
    }
    kv_pairs(db_url)
        .filter(|(key, _)| &db_url[key.clone()] == "sslmode")
        .last()
        .map(|(_, value)| value)
}

/// `sslmode_value` for a `postgres://` URL whose scheme ends at `start`. As in `tokio-postgres`: the credentials run to
/// the first `@` (a `?` in a password does not start the query), the query starts at the next `?`, a key runs to the
/// next `=` and a value to the next `&`, keys are percent-decoded.
fn url_sslmode_value(db_url: &str, start: usize) -> Option<std::ops::Range<usize>> {
    let after_credentials = db_url[start..].find('@').map_or(start, |at| start + at + 1);
    let mut i = after_credentials + db_url[after_credentials..].find('?')? + 1;
    let mut found = None;
    while i < db_url.len() {
        let equals = i + db_url[i..].find('=')?;
        let value = equals + 1;
        let end = db_url[value..]
            .find('&')
            .map_or(db_url.len(), |amp| value + amp);
        if percent_encoding::percent_decode_str(&db_url[i..equals]).decode_utf8_lossy() == "sslmode"
        {
            found = Some(value..end);
        }
        i = end + 1;
    }
    found
}

/// Characters of a `key=value` string, with their byte offsets.
type Chars<'a> = std::iter::Peekable<std::str::CharIndices<'a>>;

/// The `key = value` pairs of a libpq `key=value` string, as byte ranges, cut as `tokio-postgres` cuts them: a value is
/// a word or a `'quoted string'`, `\` escaping the next character in both, any Unicode blank separating.
fn kv_pairs(
    s: &str,
) -> impl Iterator<Item = (std::ops::Range<usize>, std::ops::Range<usize>)> + '_ {
    let mut it: Chars<'_> = s.char_indices().peekable();
    let at = move |it: &mut Chars<'_>| it.peek().map_or(s.len(), |&(i, _)| i);
    std::iter::from_fn(move || {
        skip_while(&mut it, char::is_whitespace);
        it.peek()?;
        let key = at(&mut it);
        skip_while(&mut it, |c| c != '=' && !c.is_whitespace());
        let key = key..at(&mut it);
        skip_while(&mut it, char::is_whitespace);
        it.next_if(|&(_, c)| c == '=');
        skip_while(&mut it, char::is_whitespace);
        let value = at(&mut it);
        let quoted = it.next_if(|&(_, c)| c == '\'').is_some();
        while let Some((_, c)) = it.next_if(|&(_, c)| {
            if quoted {
                c != '\''
            } else {
                !c.is_whitespace()
            }
        }) {
            if c == '\\' {
                it.next();
            }
        }
        if quoted {
            it.next();
        }
        Some((key, value..at(&mut it)))
    })
}

/// Moves `it` past the characters that match `f`.
fn skip_while(it: &mut Chars<'_>, f: impl Fn(char) -> bool) {
    while it.next_if(|&(_, c)| f(c)).is_some() {}
}

/// `db_url` with a `sslmode=allow` turned into `prefer`, which `tokio-postgres` does not take; `PGSSLMODE` is read the
/// same way.
fn allow_as_prefer(
    db_url: &str,
    value: Option<std::ops::Range<usize>>,
) -> std::borrow::Cow<'_, str> {
    match value {
        Some(r)
            if percent_encoding::percent_decode_str(db_url[r.clone()].trim_matches('\''))
                .decode_utf8_lossy()
                == "allow" =>
        {
            format!("{}prefer{}", &db_url[..r.start], &db_url[r.end..]).into()
        }
        _ => db_url.into(),
    }
}

/// Why one connection attempt failed.
enum Failure {
    /// Given up after this long.
    Timeout(std::time::Duration),
    Pg(tokio_postgres::Error),
}

impl Failure {
    fn is_wrong_password(&self) -> bool {
        matches!(self, Self::Pg(e) if e.code() == Some(&SqlState::INVALID_PASSWORD))
    }

    fn message(&self) -> String {
        match self {
            Self::Timeout(after) => {
                format!("PostgreSQL connection timed out after {}", seconds(*after))
            }
            Self::Pg(e) => describe(e),
        }
    }

    fn into_error(self) -> J2sError {
        J2sError::DbContext(match self {
            Self::Timeout(_) => self.message(),
            Self::Pg(_) => format!("PostgreSQL connection failed: {}", self.message()),
        })
    }
}

/// A duration for a message: `8 s`, `0.4 s`.
fn seconds(d: std::time::Duration) -> String {
    let s = d.as_secs_f64();
    if s >= 1.0 {
        format!("{s:.0} s")
    } else {
        format!("{s:.1} s")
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
    let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
    let (client, connection) = tokio::time::timeout_at(deadline, config.connect(tls()))
        .await
        .map_err(|_| Failure::Timeout(budget))?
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
    let mut config = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyCert(provider)))
        .with_no_client_auth();
    // PostgreSQL 17 requires this ALPN for `sslnegotiation=direct`, and accepts it otherwise, as libpq sends it.
    config.alpn_protocols = vec![b"postgresql".to_vec()];
    config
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
        ] {
            let err = parse_config(url, None).unwrap_err().to_string();
            assert!(err.contains("use sslmode=require"), "{url}: {err}");
        }
    }

    /// PostgreSQL has no TLS over Unix sockets: `require` there becomes `disable`, as libpq ignores it.
    #[cfg(unix)]
    #[test]
    fn require_over_a_unix_socket_only_is_dropped() {
        let mode = |url: &str| parse_config(url, None).unwrap().get_ssl_mode();
        assert_eq!(
            mode("host=/var/run/postgresql user=u sslmode=require"),
            SslMode::Disable
        );
        assert_eq!(mode("host=db user=u sslmode=require"), SslMode::Require);
    }

    /// A `hostaddr` without `host` gets its address as host, the name `tokio-postgres` gives TLS; `require` over a
    /// `hostaddr` whose host is a socket directory has no such name and is refused with the reason (#247).
    #[test]
    fn a_hostaddr_gets_a_name_for_tls() {
        let config = parse_config("hostaddr=10.0.0.5 user=u sslmode=require", None).unwrap();
        assert_eq!(config.get_hosts(), [Host::Tcp("10.0.0.5".to_string())]);
        assert_eq!(config.get_ssl_mode(), SslMode::Require);
        #[cfg(unix)]
        {
            let err = parse_config(
                "host=/var/run/postgresql hostaddr=10.0.0.5 user=u sslmode=require",
                None,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("needs host to be the server name"), "{err}");
        }
    }

    /// `sslnegotiation=direct` with `prefer` is refused, as libpq does: a failed handshake would fall back to
    /// plaintext. With `require` it is kept, and the connector offers the `postgresql` ALPN that PostgreSQL 17 asks for.
    #[test]
    fn direct_tls_needs_require() {
        let err = parse_config("host=h user=u sslnegotiation=direct", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("needs sslmode=require"), "{err}");
        let config =
            parse_config("host=h user=u sslnegotiation=direct sslmode=require", None).unwrap();
        assert_eq!(config.get_ssl_negotiation(), SslNegotiation::Direct);
        assert_eq!(client_config().alpn_protocols, [b"postgresql".to_vec()]);
    }

    /// The `sslmode` of the URL is found as `tokio-postgres` reads it: not in a password holding `?`, `&` or `=`, its
    /// key percent-encoded or not, the last one when given twice, after any Unicode blank (#247).
    #[test]
    fn the_sslmode_of_the_url_is_found_as_tokio_postgres_reads_it() {
        let mode = |url: &str| parse_config(url, Some("require")).unwrap().get_ssl_mode();
        assert_eq!(
            mode("postgres://u:p?w@h/db?sslmode=disable"),
            SslMode::Disable
        );
        assert_eq!(
            mode("postgres://u:p?sslmode=disable@h/db"),
            SslMode::Require
        );
        assert_eq!(
            mode("postgres://u:a&b=c@h/db?sslmode=disable"),
            SslMode::Disable
        );
        assert_eq!(
            mode("postgres://u@h/db?ssl%6Dode=disable"),
            SslMode::Disable
        );
        assert_eq!(
            mode("postgres://u@h/db?sslmode=require&sslmode=allow"),
            SslMode::Prefer
        );
        assert_eq!(
            mode("host=h password=a\u{a0}sslmode=disable"),
            SslMode::Disable
        );
        let config = parse_config("postgres://u:p?w@h/db?sslmode=allow", None).unwrap();
        assert_eq!(config.get_password(), Some(&b"p?w"[..]));
    }

    /// `PGSSLMODE` gives the mode when the URL has none, as in libpq; the URL wins; a value it cannot take is refused.
    #[test]
    fn pgsslmode_gives_the_mode_when_the_url_has_none() {
        let mode = |url: &str, env| parse_config(url, Some(env)).unwrap().get_ssl_mode();
        assert_eq!(mode("host=h user=u", "require"), SslMode::Require);
        assert_eq!(
            mode("host=h user=u sslmode=disable", "require"),
            SslMode::Disable
        );
        assert_eq!(
            mode("host=h user=u sslmode = disable", "require"),
            SslMode::Disable
        );
        assert_eq!(
            mode("postgres://u@h/db?sslmode=disable", "require"),
            SslMode::Disable
        );
        assert_eq!(
            mode("postgres://u@h/sslmode_lab", "require"),
            SslMode::Require,
            "a name, not the option"
        );
        assert_eq!(
            mode("host=h dbname=sslmode_lab", "require"),
            SslMode::Require
        );
        assert_eq!(mode("host=h user=u", "allow"), SslMode::Prefer);
        assert_eq!(
            mode("host=h user=u password='a sslmode=disable'", "require"),
            SslMode::Require,
            "inside a quoted password, not the option"
        );
    }

    /// `sslmode=allow` in the URL is read as `prefer`, like `PGSSLMODE=allow`; the rest of the URL is kept as written.
    #[test]
    fn sslmode_allow_in_the_url_is_read_as_prefer() {
        let config = |url: &str| parse_config(url, Some("disable")).unwrap();
        for url in [
            "postgres://u@h/db?sslmode=allow",
            "host=h user=u sslmode=allow",
            "host=h user=u sslmode = 'allow'",
        ] {
            assert_eq!(config(url).get_ssl_mode(), SslMode::Prefer, "{url}");
        }
        let kept = config(r"host=h password='it\'s a b' sslmode=allow dbname=d");
        assert_eq!(kept.get_password(), Some(&b"it's a b"[..]));
        assert_eq!(kept.get_dbname(), Some("d"));
    }

    /// The durations of the messages: whole seconds from 1 s, tenths below.
    #[test]
    fn seconds_rounds_for_the_messages() {
        assert_eq!(seconds(std::time::Duration::from_secs(8)), "8 s");
        assert_eq!(seconds(std::time::Duration::from_millis(400)), "0.4 s");
    }

    /// A value `PGSSLMODE` cannot take is refused, with the supported values.
    #[test]
    fn a_pgsslmode_it_cannot_take_is_refused() {
        let err = parse_config("host=h user=u", Some("verify-full"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("PGSSLMODE") && err.contains("use sslmode=require"),
            "{err}"
        );
    }

    /// A server that answers every connection with `reply` after its first 8 bytes, then with `then` after the next
    /// message (nothing: it stalls), and counts them.
    async fn scripted_server(
        reply: &'static [u8],
        then: &'static [u8],
    ) -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    let _ = socket.read_exact(&mut buf).await;
                    let _ = socket.write_all(reply).await;
                    let mut rest = [0u8; 1024];
                    let _ = socket.read(&mut rest).await;
                    let _ = socket.write_all(then).await;
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                });
            }
        });
        (port, count)
    }

    /// `ErrorResponse` 28P01, as PostgreSQL sends it for a wrong password.
    const WRONG_PASSWORD: &[u8] = b"E\0\0\0\x28SFATAL\0VFATAL\0C28P01\0Mbad password\0\0";

    /// A wrong password is not tried again without TLS: one connection only, the server's message kept (#247).
    #[tokio::test]
    async fn a_wrong_password_is_not_tried_again() {
        let (port, count) = scripted_server(b"N", WRONG_PASSWORD).await;
        let err = connect(&format!("host=127.0.0.1 port={port} user=u sslmode=prefer"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("bad password (code: 28P01)") && !err.contains("without TLS"),
            "{err}"
        );
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// In `prefer`, a TLS handshake that never ends uses 4/5 of the time; the plaintext attempt gets the rest, and both
    /// together stay within the timeout (#247).
    #[tokio::test]
    async fn a_stuck_handshake_leaves_time_for_plaintext_within_the_timeout() {
        let (port, count) = scripted_server(b"S", b"").await;
        let config = parse_config(&format!("host=127.0.0.1 port={port} user=u"), None).unwrap();
        let start = std::time::Instant::now();
        let err = connect_within(&config, std::time::Duration::from_millis(400))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            start.elapsed() < std::time::Duration::from_millis(800),
            "{:?}",
            start.elapsed()
        );
        assert!(
            err.contains("the first attempt (TLS allowed) timed out after")
                && err.contains("without TLS: PostgreSQL connection timed out after"),
            "{err}"
        );
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 2);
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
    /// in the message (#247). A `hostaddr` without `host` takes its address as the name for TLS.
    #[tokio::test]
    async fn prefer_tries_again_without_tls_and_keeps_the_causes() {
        for (url, cause, retried) in [
            ("host=127.0.0.1 user=u sslmode=prefer", "handshake", true),
            ("hostaddr=127.0.0.1 user=u", "handshake", true),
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
