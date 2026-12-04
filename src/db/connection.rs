//! `PostgreSQL` connection helper — wraps [`tokio_postgres::connect`] and spawns the
//! background connection driver task.
//!
//! Fonctions :
//! - fn `connect` — ouvre une connexion PG (TLS selon le `sslmode` de l'URL, 10 s au plus pour les deux tentatives ;
//!   `prefer` réessaie sans TLS après un échec autre qu'un mauvais mot de passe, comme libpq) ; la seule façon d'ouvrir une connexion : CLI, contraintes, worker et test de l'IHM (#149).
//! - struct `PgEnv` — ce que libpq lit dans l'environnement pour TLS (`PGSSLMODE`, `PGSSLROOTCERT`, fichier de CA par
//!   défaut), passé à `parse_config` pour que les tests ne touchent pas l'environnement.
//! - fn `parse_config` — lit l'URL : `sslmode` et `sslrootcert` (URL, puis environnement) en sont retirés et donnent le
//!   mode TLS et la vérification du certificat ; `require` avec un fichier de CA vérifie comme `verify-ca`, une valeur
//!   vide vaut absente, comme libpq (#247, #259).
//! - fn `refuse_weak_direct` — refuse `sslnegotiation=direct` avec `prefer`, comme libpq.
//! - fn `tls_mode` — le mode TLS d'un `sslmode` (`allow` lu comme `prefer`, `verify-*` et `require` avec un fichier de CA en
//!   `require` avec vérification) ;
//!   `sslrootcert=system` n'accepte que `verify-full`.
//! - fn `roots` — les CA de confiance : `system`, un fichier, ou `~/.postgresql/root.crt` qui doit alors exister.
//! - fn `default_root_cert` — le fichier de CA par défaut de libpq.
//! - struct `UrlOption` — une option de la chaîne de connexion, décodée comme `tokio-postgres` la décode.
//! - fn `url_options` — les options de la chaîne, découpée comme `tokio-postgres` la découpe.
//! - fn `uri_options` — `url_options` pour une URL `postgres://`.
//! - fn `kv_unescape` — une valeur `key=value` sans ses guillemets ni ses `\`.
//! - fn `without` — la chaîne sans les options que `tokio-postgres` ne connaît pas, les autres telles qu'écrites.
//! - fn `kv_pairs` — les paires `clé = valeur` d'une chaîne libpq `key=value`, guillemets et `\\` compris.
//! - fn `fit_tls_to_hosts` — les hôtes comme TLS les demande : `require` sur socket Unix seule devient `disable`, un `hostaddr`
//!   sans `host` prend son adresse comme nom, `require` sur `hostaddr` avec un répertoire de socket est refusé.
//! - type `Chars` — les caractères d'une chaîne `key=value`, avec leur position.
//! - fn `skip_while` — avance un itérateur de caractères de `kv_pairs` tant qu'ils vérifient `f`.
//! - fn `seconds` — une durée pour un message (`8 s`, `0.4 s`).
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
//! - fn `cancel_on_drop` — attend une requête ; abandonnée avant sa fin (Pass 2 interrompue), demande au serveur de l'annuler.
//! - fn `Guard::drop` — garde de `cancel_on_drop` : envoie la demande d'annulation (`cancel_query`) si la requête n'a pas fini.

use tokio_postgres::config::{Host, SslMode, SslNegotiation};
use tokio_postgres::error::SqlState;
use tokio_postgres::{CancelToken, Client, Config};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::tls::{self, CertCheck, Roots};
use crate::error::{J2sError, Result};

/// How long `connect` waits for the server.
pub const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Connect to `PostgreSQL` and return a client, giving up after [`CONNECT_TIMEOUT`].
/// TLS follows the `sslmode` of the URL, else `PGSSLMODE`: `disable`, `prefer` (the default) or `require` (#247). As in
/// libpq, a failed `prefer` attempt is tried again without TLS, so a server whose TLS rustls cannot speak still answers
/// in plaintext; a wrong password is not tried again.
pub async fn connect(db_url: &str) -> Result<Client> {
    let var = |name| std::env::var(name).ok();
    let (sslmode, sslrootcert) = (var("PGSSLMODE"), var("PGSSLROOTCERT"));
    let default_root = default_root_cert();
    let env = PgEnv {
        sslmode: sslmode.as_deref(),
        sslrootcert: sslrootcert.as_deref(),
        default_root: default_root.as_deref(),
    };
    let (config, check) = parse_config(db_url, env)?;
    let tls = match &check {
        Some(check) => tls::checking(check)?,
        None => tls::any_cert(),
    };
    connect_within(&config, &tls, CONNECT_TIMEOUT).await
}

/// `connect` once the URL is read, giving up after `timeout` for both attempts together.
async fn connect_within(
    config: &Config,
    tls: &MakeRustlsConnect,
    timeout: std::time::Duration,
) -> Result<Client> {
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
    let first = match attempt(config, tls, first_deadline).await {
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
    attempt(&plain, tls, deadline)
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

/// What `sslmode` accepts, said when the URL or `PGSSLMODE` holds another value.
const SSLMODE_HELP: &str =
    "sslmode must be disable, allow, prefer, require, verify-ca or verify-full";

/// What libpq reads from the environment for TLS: `PGSSLMODE`, `PGSSLROOTCERT` and the place of the default CA file;
/// given to `parse_config`, so that tests need not change the environment of the process.
#[derive(Debug, Default, Clone, Copy)]
struct PgEnv<'a> {
    sslmode: Option<&'a str>,
    sslrootcert: Option<&'a str>,
    default_root: Option<&'a std::path::Path>,
}

/// The URL read by `tokio-postgres`, the password left out of any message, and how the server certificate is checked.
/// `sslmode` and `sslrootcert` are read here, as libpq reads them (the URL first, then `env`), and taken out of the URL:
/// `tokio-postgres` knows neither `verify-ca`, `verify-full`, `allow` nor `sslrootcert` (#247, #259). As in libpq, an
/// empty `sslrootcert` is unset and `require` with a CA file checks like `verify-ca`; the default `root.crt` alone does
/// not turn `require` into `verify-ca`, unlike libpq, so existing `require` connections keep working.
fn parse_config(db_url: &str, env: PgEnv<'_>) -> Result<(Config, Option<CertCheck>)> {
    let (head, options) = url_options(db_url);
    let last = |key: &str| {
        options
            .iter()
            .rev()
            .find(|o| o.key == key)
            .map(|o| o.value.as_str())
    };
    // Empty means unset, as in libpq: the default CA file then applies.
    let root = [last("sslrootcert"), env.sslrootcert]
        .into_iter()
        .flatten()
        .find(|v| !v.is_empty());
    let (mode, verify) = tls_mode(last("sslmode"), env.sslmode, root)?;
    let mut config: Config = without(db_url, head, &options, &["sslmode", "sslrootcert"])
        .parse()
        .map_err(|e: tokio_postgres::Error| J2sError::DbContext(describe(&e)))?;
    config.ssl_mode(mode);
    fit_tls_to_hosts(&mut config)?;
    refuse_weak_direct(&config)?;
    let check = match verify {
        Some(host_name) if config.get_ssl_mode() == SslMode::Require => Some(CertCheck {
            roots: roots(root, env.default_root)?,
            host_name,
        }),
        _ => None,
    };
    Ok((config, check))
}

/// `sslnegotiation=direct` (PostgreSQL 17) with `prefer` is refused, as libpq does: a failed direct handshake would be
/// tried again in plaintext.
fn refuse_weak_direct(config: &Config) -> Result<()> {
    if config.get_ssl_negotiation() == SslNegotiation::Direct
        && config.get_ssl_mode() == SslMode::Prefer
    {
        return Err(J2sError::DbContext(
            "sslnegotiation=direct needs sslmode=require: with prefer, a failed TLS handshake would fall back to \
             plaintext"
                .to_string(),
        ));
    }
    Ok(())
}

/// The TLS mode of `sslmode`: from the URL, else `PGSSLMODE`, else `verify-full` with `sslrootcert=system` and
/// `prefer` otherwise, as in libpq; with `Some(host_name)` when the certificate is checked. `allow` (plaintext first,
/// then TLS) is read as `prefer`, which encrypts whenever it can and never fails where `allow` would connect; `require`
/// with a CA file (`root`) checks the chain, as `verify-ca`. As in
/// libpq 16, `sslrootcert=system` takes `verify-full` only: the system's CAs sign certificates for anyone.
fn tls_mode(
    url: Option<&str>,
    env: Option<&str>,
    root: Option<&str>,
) -> Result<(SslMode, Option<bool>)> {
    let system = root == Some("system");
    let (name, source) = match (url, env) {
        (Some(mode), _) => (mode, ""),
        (None, Some(mode)) => (mode, "PGSSLMODE: "),
        (None, None) => (if system { "verify-full" } else { "prefer" }, ""),
    };
    let mode = match name {
        "disable" => (SslMode::Disable, None),
        "allow" | "prefer" => (SslMode::Prefer, None),
        // As in libpq, `require` with a CA file checks the chain like `verify-ca`: a CA given is never ignored.
        "require" => (SslMode::Require, root.map(|_| false)),
        "verify-ca" => (SslMode::Require, Some(false)),
        "verify-full" => (SslMode::Require, Some(true)),
        _ => return Err(J2sError::DbContext(format!("{source}{SSLMODE_HELP}"))),
    };
    if system && mode.1 != Some(true) {
        return Err(J2sError::DbContext(format!(
            "sslrootcert=system needs sslmode=verify-full, not {name}: the system's CAs sign certificates for any \
             host"
        )));
    }
    Ok(mode)
}

/// The trusted CAs of `sslrootcert`: `system`, a file, or else `default_root` (`~/.postgresql/root.crt`), which must
/// then exist, as in libpq (#259).
fn roots(root: Option<&str>, default_root: Option<&std::path::Path>) -> Result<Roots> {
    match (root, default_root) {
        (Some("system"), _) => Ok(Roots::System),
        (Some(path), _) => Ok(Roots::File(path.into())),
        (None, Some(path)) if path.exists() => Ok(Roots::File(path.to_path_buf())),
        (None, path) => Err(J2sError::DbContext(format!(
            "verify-ca and verify-full need the CA of the server: {} does not exist; give sslrootcert=<file>, or \
             sslrootcert=system for the CAs the system trusts",
            path.map_or_else(|| "~/.postgresql/root.crt".to_string(), |p| p.display().to_string())
        ))),
    }
}

/// libpq's default CA file: `~/.postgresql/root.crt`, `%APPDATA%\postgresql\root.crt` on Windows.
fn default_root_cert() -> Option<std::path::PathBuf> {
    #[cfg(windows)]
    let (base, dir) = (std::env::var_os("APPDATA"), "postgresql");
    #[cfg(not(windows))]
    let (base, dir) = (std::env::var_os("HOME"), ".postgresql");
    base.map(|base| std::path::PathBuf::from(base).join(dir).join("root.crt"))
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

/// An option of the connection string, read as `tokio-postgres` reads it.
#[derive(Debug)]
struct UrlOption {
    /// Decoded: percent-decoded in a URL.
    key: String,
    /// Decoded: percent-decoded in a URL, quotes and `\` escapes taken off in a `key=value` string.
    value: String,
    /// The bytes of `key=value` in the string, as written.
    raw: std::ops::Range<usize>,
}

/// The options of `db_url` and what comes before them: the `postgres://` URL up to its `?`, nothing for a `key=value`
/// string. The string is cut as `tokio-postgres` cuts it, so that no character of a name or a password (`?`, `@`,
/// `&`, `=`, quotes, blanks) can hide an option or make one up.
fn url_options(db_url: &str) -> (&str, Vec<UrlOption>) {
    let rest = db_url
        .strip_prefix("postgresql://")
        .or_else(|| db_url.strip_prefix("postgres://"));
    if let Some(rest) = rest {
        return uri_options(db_url, db_url.len() - rest.len());
    }
    let options = kv_pairs(db_url)
        .map(|(key, value)| UrlOption {
            key: db_url[key.clone()].to_string(),
            value: kv_unescape(&db_url[value.clone()]),
            raw: key.start..value.end,
        })
        .collect();
    ("", options)
}

/// `url_options` for a `postgres://` URL whose scheme ends at `start`. As in `tokio-postgres`: the credentials run to
/// the first `@` (a `?` in a password does not start the query), the query starts at the next `?`, a key runs to the
/// next `=` and a value to the next `&`, both percent-decoded.
fn uri_options(db_url: &str, start: usize) -> (&str, Vec<UrlOption>) {
    let after_credentials = db_url[start..].find('@').map_or(start, |at| start + at + 1);
    let Some(query) = db_url[after_credentials..]
        .find('?')
        .map(|q| after_credentials + q)
    else {
        return (db_url, Vec::new());
    };
    let decode = |r: std::ops::Range<usize>| {
        percent_encoding::percent_decode_str(&db_url[r])
            .decode_utf8_lossy()
            .into_owned()
    };
    let mut options = Vec::new();
    let mut i = query + 1;
    while i < db_url.len() {
        let end = db_url[i..].find('&').map_or(db_url.len(), |amp| i + amp);
        // Without `=`, kept as written for `tokio-postgres` to refuse.
        let equals = db_url[i..end].find('=').map_or(end, |eq| i + eq);
        options.push(UrlOption {
            key: decode(i..equals),
            value: decode((equals + 1).min(end)..end),
            raw: i..end,
        });
        i = end + 1;
    }
    (&db_url[..query], options)
}

/// A `key=value` value as `tokio-postgres` reads it: without its quotes, each `\` taken off the character it escapes.
fn kv_unescape(raw: &str) -> String {
    let inner = raw
        .strip_prefix('\'')
        .map_or(raw, |r| r.strip_suffix('\'').unwrap_or(r));
    let mut value = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            value.extend(chars.next());
        } else {
            value.push(c);
        }
    }
    value
}

/// `db_url` without its options named in `drop`, the others kept as written: `head` and `options` come from
/// `url_options`.
fn without(db_url: &str, head: &str, options: &[UrlOption], drop: &[&str]) -> String {
    let kept: Vec<&str> = options
        .iter()
        .filter(|o| !drop.contains(&o.key.as_str()))
        .map(|o| &db_url[o.raw.clone()])
        .collect();
    match (head, kept.is_empty()) {
        ("", _) => kept.join(" "),
        (head, true) => head.to_string(),
        (head, false) => format!("{head}?{}", kept.join("&")),
    }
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
    tls: &MakeRustlsConnect,
    deadline: tokio::time::Instant,
) -> std::result::Result<Client, Failure> {
    let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
    let (client, connection) = tokio::time::timeout_at(deadline, config.connect(tls.clone()))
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
                // shortcut: the cancel request does not check the certificate, even after verify-full: it carries
                // only the key of the query, which lets a man in the middle cancel it, no more; pass the
                // connector of the connection here if that ever matters.
                rt.spawn(async move {
                    let _ = token.cancel_query(tls::any_cert()).await;
                });
            }
        }
    }
    let mut guard = Guard(Some(client.cancel_token()));
    let out = statement.await;
    guard.0 = None;
    out
}

#[cfg(test)]
#[cfg_attr(test, allow(clippy::disallowed_methods))]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// `parse_config` with `sslmode` as `PGSSLMODE`, nothing else from the environment.
    fn parsed(url: &str, sslmode: Option<&str>) -> Result<Config> {
        parse_config(
            url,
            PgEnv {
                sslmode,
                ..PgEnv::default()
            },
        )
        .map(|(config, _)| config)
    }

    /// An unknown `sslmode` gets the list of supported values, whatever its form.
    #[test]
    fn an_unsupported_sslmode_is_refused_with_the_supported_values() {
        for url in [
            "postgres://u@h/db?sslmode=verify-all",
            "host=h user=u sslmode = bogus",
        ] {
            let err = parsed(url, None).unwrap_err().to_string();
            assert!(err.contains("verify-ca or verify-full"), "{url}: {err}");
        }
    }

    /// `parse_config` with the whole environment, returning the certificate check.
    fn check(url: &str, env: PgEnv<'_>) -> Result<Option<CertCheck>> {
        parse_config(url, env).map(|(_, check)| check)
    }

    /// `verify-ca` and `verify-full` check the certificate on the CA file of `sslrootcert` (URL or `PGSSLROOTCERT`),
    /// decoded as `tokio-postgres` decodes values; both are taken out of the URL, which `tokio-postgres` then reads
    /// in `require` (#259).
    #[test]
    fn verify_modes_check_the_certificate_on_sslrootcert() {
        let file = |path: &str, host_name| {
            Some(CertCheck {
                roots: Roots::File(path.into()),
                host_name,
            })
        };
        let none = PgEnv::default();
        let (config, found) =
            parse_config("postgres://u@h/db?sslmode=verify-full&sslrootcert=%2Fca%20dir%2Fca.pem&application_name=a", none)
                .unwrap();
        assert_eq!(config.get_ssl_mode(), SslMode::Require);
        assert_eq!(config.get_application_name(), Some("a"));
        assert_eq!(found, file("/ca dir/ca.pem", true));
        assert_eq!(
            check(
                r"host=h sslmode=verify-ca sslrootcert='/my certs/it\'s.pem'",
                none
            )
            .unwrap(),
            file("/my certs/it's.pem", false)
        );
    }

    /// `PGSSLMODE` and `PGSSLROOTCERT` give the check when the URL does not; Unix sockets have no TLS to check (#259).
    #[test]
    fn verify_modes_read_the_environment() {
        let file = |path: &str, host_name| {
            Some(CertCheck {
                roots: Roots::File(path.into()),
                host_name,
            })
        };
        let env = PgEnv {
            sslmode: Some("verify-ca"),
            sslrootcert: Some("/env/ca.pem"),
            default_root: None,
        };
        assert_eq!(check("host=h", env).unwrap(), file("/env/ca.pem", false));
        assert_eq!(
            check("host=h sslmode=require", env).unwrap(),
            file("/env/ca.pem", false),
            "require with a CA file checks like verify-ca, as in libpq"
        );
        assert_eq!(check("host=h sslmode=prefer", env).unwrap(), None);
        #[cfg(unix)]
        assert_eq!(
            check(
                "host=/var/run/postgresql sslmode=verify-full sslrootcert=/ca.pem",
                PgEnv::default()
            )
            .unwrap(),
            None,
            "no TLS over a Unix socket"
        );
    }

    /// `require` with a CA file checks the chain like `verify-ca`, as in libpq; an empty `sslrootcert` is unset, the
    /// environment or the default file then applies (#259).
    #[test]
    fn a_ca_file_is_never_ignored_and_an_empty_one_is_unset() {
        let ca = |path: &str| {
            Some(CertCheck {
                roots: Roots::File(path.into()),
                host_name: false,
            })
        };
        let none = PgEnv::default();
        assert_eq!(
            check(
                "postgres://u@h/db?sslmode=require&sslrootcert=%2Fca.pem",
                none
            )
            .unwrap(),
            ca("/ca.pem")
        );
        assert_eq!(check("host=h sslmode=require", none).unwrap(), None);
        let env = PgEnv {
            sslrootcert: Some(""),
            default_root: Some(std::path::Path::new("/home/ca.crt")),
            ..none
        };
        assert_eq!(check("host=h sslmode=require", env).unwrap(), None);
        let env = PgEnv {
            sslrootcert: Some("/env/ca.pem"),
            ..env
        };
        assert_eq!(
            check("host=h sslmode=verify-ca sslrootcert=''", env).unwrap(),
            ca("/env/ca.pem")
        );
    }

    /// Without `sslrootcert`, the default CA file is used if it exists, as in libpq; else the error says what to give
    /// (#259).
    #[test]
    fn the_ca_defaults_to_root_crt_and_system_takes_verify_full() {
        let fixture =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls/ca.crt");
        let env = |default_root| PgEnv {
            default_root,
            ..PgEnv::default()
        };
        assert_eq!(
            check("host=h sslmode=verify-full", env(Some(&fixture))).unwrap(),
            Some(CertCheck {
                roots: Roots::File(fixture.clone()),
                host_name: true
            })
        );
        let missing = std::path::Path::new("/nowhere/root.crt");
        let err = check("host=h sslmode=verify-ca", env(Some(missing)))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("/nowhere/root.crt") && err.contains("sslrootcert=system"),
            "{err}"
        );
    }

    /// `sslrootcert=system` means the system store and `verify-full`, any weaker mode refused, as in libpq 16 (#259).
    #[test]
    fn sslrootcert_system_takes_verify_full_only() {
        let env = PgEnv::default();
        assert_eq!(
            check("host=h sslrootcert=system", env).unwrap(),
            Some(CertCheck {
                roots: Roots::System,
                host_name: true
            })
        );
        let err = check("host=h sslmode=require sslrootcert=system", env)
            .unwrap_err()
            .to_string();
        assert!(err.contains("needs sslmode=verify-full"), "{err}");
    }

    /// PostgreSQL has no TLS over Unix sockets: `require` there becomes `disable`, as libpq ignores it.
    #[cfg(unix)]
    #[test]
    fn require_over_a_unix_socket_only_is_dropped() {
        let mode = |url: &str| parsed(url, None).unwrap().get_ssl_mode();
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
        let config = parsed("hostaddr=10.0.0.5 user=u sslmode=require", None).unwrap();
        assert_eq!(config.get_hosts(), [Host::Tcp("10.0.0.5".to_string())]);
        assert_eq!(config.get_ssl_mode(), SslMode::Require);
        #[cfg(unix)]
        {
            let err = parsed(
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
        let err = parsed("host=h user=u sslnegotiation=direct", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("needs sslmode=require"), "{err}");
        let config = parsed("host=h user=u sslnegotiation=direct sslmode=require", None).unwrap();
        assert_eq!(config.get_ssl_negotiation(), SslNegotiation::Direct);
    }

    /// The `sslmode` of the URL is found as `tokio-postgres` reads it: not in a password holding `?`, `&` or `=`, its
    /// key percent-encoded or not, the last one when given twice, after any Unicode blank (#247).
    #[test]
    fn the_sslmode_of_the_url_is_found_as_tokio_postgres_reads_it() {
        let mode = |url: &str| parsed(url, Some("require")).unwrap().get_ssl_mode();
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
        let config = parsed("postgres://u:p?w@h/db?sslmode=allow", None).unwrap();
        assert_eq!(config.get_password(), Some(&b"p?w"[..]));
    }

    /// `PGSSLMODE` gives the mode when the URL has none, as in libpq; the URL wins; a value it cannot take is refused.
    #[test]
    fn pgsslmode_gives_the_mode_when_the_url_has_none() {
        let mode = |url: &str, env| parsed(url, Some(env)).unwrap().get_ssl_mode();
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
        let config = |url: &str| parsed(url, Some("disable")).unwrap();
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
        let err = parsed("host=h user=u", Some("verify-all"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("PGSSLMODE") && err.contains("verify-full"),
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
        let config = parsed(&format!("host=127.0.0.1 port={port} user=u"), None).unwrap();
        let start = std::time::Instant::now();
        let err = connect_within(
            &config,
            &tls::any_cert(),
            std::time::Duration::from_millis(400),
        )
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
}
