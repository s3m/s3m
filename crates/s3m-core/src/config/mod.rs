//! Host configuration: `config.yml`, its named hosts with their endpoint,
//! region and keys, and the directory that holds it (`S3M_HOME`, otherwise
//! `~/.config/s3m`). The s3m CLI reads its hosts through this module; a library
//! user can reach the same hosts.

use crate::s3::{Credentials, Region};
use anyhow::{Context, Result, bail};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Deserializer};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fmt::Write as _,
    fs::File,
    path::{Path, PathBuf},
};

mod monitor;
pub use monitor::MonitorRule;

/// Environment variable that replaces `~/.config/s3m` as the directory holding the default
/// `config.yml` and the local upload state (`streams/`).
pub const S3M_HOME_ENV: &str = "S3M_HOME";

/// The directory that holds the default `config.yml` and the local upload state:
/// `S3M_HOME` when set and not empty, otherwise `~/.config/s3m`, with the temp
/// directory standing in for a missing home.
#[must_use]
pub fn config_dir() -> PathBuf {
    config_dir_from(std::env::var_os(S3M_HOME_ENV), dirs::home_dir())
}

/// A non-empty `S3M_HOME` wins; otherwise `<home>/.config/s3m`, with the temp directory
/// standing in for a missing home.
fn config_dir_from(s3m_home: Option<OsString>, home: Option<PathBuf>) -> PathBuf {
    if let Some(dir) = s3m_home.filter(|dir| !dir.is_empty()) {
        return PathBuf::from(dir);
    }

    home.unwrap_or_else(std::env::temp_dir)
        .join(".config")
        .join("s3m")
}

// An empty value (`prefix:`), `~` or `null` is a YAML null; treat it like an
// omitted field. Quote the value (`"null"`) to keep it as a literal string.
pub(crate) fn deserialize_null_as_default<'de, D, T>(
    deserializer: D,
) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

// Name the failing field (`hosts.s3.compress: ...`) and replace serde-saphyr's
// duplicate-key hint, which points at an option the CLI does not expose.
fn config_parse_error(err: &serde_saphyr::Error, path: &str) -> anyhow::Error {
    match err {
        serde_saphyr::Error::DuplicateMappingKey { key, location } => {
            let key = key
                .as_deref()
                .map_or_else(String::new, |k| format!(" `{k}`"));
            anyhow::anyhow!(
                "duplicate key{key} at line {}, column {}",
                location.line(),
                location.column()
            )
        }
        _ if path.is_empty() || path == "." => anyhow::anyhow!("{err}"),
        _ => anyhow::anyhow!("{path}: {err}"),
    }
}

// Not exhaustive: a key added to `config.yml` is a new field.
#[derive(Debug, Deserialize)]
#[non_exhaustive]
pub struct Config {
    pub hosts: BTreeMap<String, Host>,
}

#[derive(Deserialize)]
#[non_exhaustive]
pub struct Host {
    pub endpoint: Option<String>,
    pub region: Option<String>,

    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub access_key: String,

    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub secret_key: SecretString,

    /// Not used: the bucket always comes from the path (`host/bucket/key`). Still
    /// accepted, and ignored, so existing configs keep working.
    pub bucket: Option<String>,

    #[serde(default)]
    pub buckets: BTreeMap<String, Vec<MonitorRule>>,

    pub enc_key: Option<SecretString>,
    pub compress: Option<bool>,
}

// The access key id is not shown in debug output, only whether one is set (the
// secret and the encryption key are `SecretString`s, which never print their value):
// `-vv` output ends up in bug reports and CI logs (#87).
impl std::fmt::Debug for Host {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Host")
            .field("endpoint", &shown_endpoint(self))
            .field("region", &shown_region(self))
            .field(
                "access_key",
                &crate::s3::credentials::masked_access_key(&self.access_key),
            )
            .field("secret_key", &self.secret_key)
            .field("bucket", &self.bucket)
            .field("buckets", &self.buckets)
            .field("enc_key", &self.enc_key)
            .field("compress", &self.compress)
            .finish()
    }
}

/// `-vv` prints `Host` and ends up in bug reports. Drop userinfo, query and fragment.
fn debug_endpoint(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    if !raw.contains(['@', '?', '#']) {
        return Some(raw.to_string());
    }
    let had_scheme = raw.split_once("://").is_some();
    let candidate = if had_scheme {
        raw.to_string()
    } else {
        format!("https://{raw}")
    };
    let Ok(url) = url::Url::parse(&candidate) else {
        return Some(String::from("<redacted>"));
    };
    let Some(host) = url.host_str() else {
        return Some(String::from("<redacted>"));
    };
    let mut shown = if had_scheme {
        format!("{}://{host}", url.scheme())
    } else {
        host.to_string()
    };
    if let Some(port) = url.port() {
        shown = format!("{shown}:{port}");
    }
    let path = url.path();
    if path != "/" {
        shown.push_str(path);
    }
    if shown.is_empty() || shown.contains(['@', '?', '#']) {
        Some(String::from("<redacted>"))
    } else {
        Some(shown)
    }
}

/// Host, port and path, unless the path carries a configured key. Then host and port only.
fn shown_endpoint(host: &Host) -> Option<String> {
    let raw = host.endpoint.as_deref()?;
    let shown = debug_endpoint(Some(raw))?;
    if text_exposes_key(raw, host) || text_exposes_key(&shown, host) {
        return Some(authority_only(raw));
    }
    Some(shown)
}

/// A region is a name. A pasted URL with userinfo, a query or a fragment is not printed.
fn shown_region(host: &Host) -> Option<String> {
    let region = host.region.as_deref()?;
    if region.contains(['@', '?', '#']) || text_exposes_key(region, host) {
        return Some(String::from("<redacted>"));
    }
    Some(region.to_string())
}

fn authority_only(raw: &str) -> String {
    let had_scheme = raw.contains("://");
    let candidate = if had_scheme {
        raw.to_string()
    } else {
        format!("https://{raw}")
    };
    let Ok(url) = url::Url::parse(&candidate) else {
        return String::from("<redacted>");
    };
    let Some(host) = url.host_str() else {
        return String::from("<redacted>");
    };
    let mut shown = if had_scheme {
        format!("{}://{host}", url.scheme())
    } else {
        host.to_string()
    };
    if let Some(port) = url.port() {
        shown = format!("{shown}:{port}");
    }
    if shown.is_empty() || shown.contains(['@', '?', '#']) {
        String::from("<redacted>")
    } else {
        shown
    }
}

fn text_exposes_key(text: &str, host: &Host) -> bool {
    secret_in(text, &host.access_key)
        || secret_in(text, host.secret_key.expose_secret())
        || host
            .enc_key
            .as_ref()
            .is_some_and(|key| secret_in(text, key.expose_secret()))
}

fn secret_in(text: &str, secret: &str) -> bool {
    if secret.is_empty() {
        return false;
    }
    if text.contains(secret) {
        return true;
    }
    let encoded = percent_encode_secret(secret);
    text.to_ascii_lowercase()
        .contains(&encoded.to_ascii_lowercase())
}

fn percent_encode_secret(secret: &str) -> String {
    let mut out = String::new();
    for byte in secret.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

impl Config {
    /// Create a new config from a config.yml file
    /// # Errors
    /// Will return an error if the config file is not found or if the config
    /// cannot be parsed
    pub fn new(config_path: impl AsRef<Path>) -> Result<Self> {
        let config_path = config_path.as_ref();
        let file = File::open(config_path).with_context(move || {
            format!("unable to open config file: {}", config_path.display())
        })?;

        // No source snippets: they would echo config lines, secret_key included.
        let options = serde_saphyr::options! { with_snippet: false };
        let mut path = String::new();
        let config: Self =
            serde_saphyr::with_deserializer_from_reader_with_options(file, options, |de| {
                serde_path_to_error::deserialize(de).map_err(|err| {
                    path = err.path().to_string();
                    err.into_inner()
                })
            })
            .map_err(|err| config_parse_error(&err, &path))
            .context("unable to parse config file")?;

        Ok(config)
    }

    /// Get the host from the config.yml
    /// # Errors
    /// Will return an error if the host is not found: its message is the
    /// host's name alone, for the caller to put in its own words.
    pub fn get_host(&self, name: &str) -> Result<&Host> {
        self.hosts.get(name).with_context(|| name.to_string())
    }
}

fn check_keys(name: &str, credentials: &Credentials, suggest_unsigned: bool) -> Result<()> {
    // Same reading as `Credentials::new`: a variable that isn't valid UTF-8 is ignored.
    let set = |var: &str| std::env::var(var).is_ok();
    let message = missing_keys_message(
        name,
        (credentials.aws_access_key_id(), set("AWS_ACCESS_KEY_ID")),
        (
            credentials.aws_secret_access_key(),
            set("AWS_SECRET_ACCESS_KEY"),
        ),
        suggest_unsigned,
    );
    match message {
        Some(message) => bail!(message),
        None => Ok(()),
    }
}

/// The error for missing keys, if any. Each key is `(effective value, whether its
/// environment variable is set)`: a set but empty `AWS_*` variable replaces the
/// config's key, so the message names it instead of blaming the config.
fn missing_keys_message(
    name: &str,
    access: (&str, bool),
    secret: (&str, bool),
    suggest_unsigned: bool,
) -> Option<String> {
    let missing: Vec<String> = [
        (access, "access_key", "AWS_ACCESS_KEY_ID"),
        (secret, "secret_key", "AWS_SECRET_ACCESS_KEY"),
    ]
    .into_iter()
    .filter(|((value, _), _, _)| value.is_empty())
    .map(|((_, from_env), key, var)| {
        if from_env {
            format!("{key} ({var} is set but empty)")
        } else {
            key.to_string()
        }
    })
    .collect();
    if missing.is_empty() {
        return None;
    }
    let fix = if suggest_unsigned {
        "set it, or use --no-sign-request for a public bucket"
    } else {
        "set it"
    };
    Some(format!(
        "hosts.{name} has no {} in the config; {fix}",
        missing.join(" and ")
    ))
}

impl Host {
    /// The credentials to sign the host's requests with: `AWS_ACCESS_KEY_ID` and
    /// `AWS_SECRET_ACCESS_KEY` when set, otherwise `access_key` and `secret_key`.
    ///
    /// # Errors
    /// Will return an error if a key is missing, unless the requests are unsigned
    /// (`--no-sign-request`, for public buckets), so a missing or misspelled key is
    /// reported before any request instead of failing as a signature error.
    pub fn credentials(&self, name: &str, no_sign_request: bool) -> Result<Credentials> {
        let credentials = Credentials::new(&self.access_key, &self.secret_key);
        if !no_sign_request {
            check_keys(name, &credentials, true)?;
        }
        Ok(credentials)
    }

    /// The credentials for a presigned URL (`share`), which is always signed: like
    /// [`Host::credentials`] without `--no-sign-request`.
    ///
    /// # Errors
    /// Will return an error if a key is missing.
    pub fn presign_credentials(&self, name: &str) -> Result<Credentials> {
        let credentials = Credentials::new(&self.access_key, &self.secret_key);
        check_keys(name, &credentials, false)?;
        Ok(credentials)
    }

    /// Get the region for the host
    /// # Errors
    /// Will return an error if the region is not found
    pub fn get_region(&self) -> Result<Region> {
        match (&self.endpoint, &self.region) {
            (Some(endpoint), Some(region)) => Ok(Region::custom(region.clone(), endpoint.clone())),
            (Some(endpoint), None) => Ok(Region::Custom {
                name: String::new(),
                endpoint: endpoint.clone(),
            }),
            (None, Some(region)) => Ok(region.parse::<Region>()?),
            (None, None) => Err(anyhow::anyhow!(
                "could not parse host need an endpoint or region"
            )),
        }
    }
}

#[cfg(test)]
mod tests;
