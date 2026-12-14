use crate::cli::{
    Config, Host,
    actions::Action,
    commands,
    decrypt::decrypt,
    dispatch,
    globals::GlobalArgs,
    s3_location::{S3Location, host_bucket_key},
};
use crate::s3::{Credentials, Region, S3};
use anyhow::{Result, anyhow};
use clap::ArgMatches;
use colored::Colorize;
use secrecy::{ExposeSecret, SecretString};
use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
    process::exit,
};

fn legacy_clean(config_path: &Path) -> Result<()> {
    crate::cli::actions::streams::clean_streams_state(config_path)?;
    Ok(())
}

fn placeholder_s3() -> S3 {
    S3::new(
        &Credentials::new("", &SecretString::new("".into())),
        &Region::aws("us-east-1"),
        None,
        true,
    )
}

fn init_logger(matches: &ArgMatches) {
    let verbosity_level = match matches.get_count("verbose") {
        0 => log::LevelFilter::Off,
        1 => log::LevelFilter::Info,
        2 => log::LevelFilter::Debug,
        _ => log::LevelFilter::Trace,
    };

    env_logger::Builder::new()
        .filter_level(verbosity_level)
        .init();
}

fn handle_early_exit_commands(matches: &ArgMatches, config_path: &Path) -> Result<()> {
    if matches.get_one::<bool>("clean").copied().unwrap_or(false) {
        legacy_clean(config_path)?;
        exit(0);
    }

    if let Some([enc_path, enc_key]) = matches
        .get_many::<String>("decrypt")
        .map(std::iter::Iterator::collect::<Vec<_>>)
        .as_deref()
    {
        decrypt(&PathBuf::from(enc_path), enc_key)?;
        exit(0);
    }

    Ok(())
}

fn resolve_buffer_size(matches: &ArgMatches) -> usize {
    let mut buf_size = matches
        .get_one::<usize>("buffer")
        .map_or(10_485_760, |size| *size);

    if buf_size < 5_242_880 {
        buf_size = 10_485_760;
    }

    buf_size
}

fn build_global_args(matches: &ArgMatches) -> GlobalArgs {
    let mut global_args = GlobalArgs::new();

    if let Some(throttle) = matches.get_one::<usize>("throttle").filter(|&n| *n > 0) {
        global_args.throttle = Some(*throttle);
        log::info!("throttle bandwidth: {throttle}KB/s");
    }

    // clap bounds --retries to u32; set_retries keeps at least one attempt.
    if let Some(&retries) = matches.get_one::<u32>("retries") {
        global_args.set_retries(usize::try_from(retries).unwrap_or(usize::MAX));
    }

    global_args
}

fn resolve_config_file(matches: &ArgMatches, config_path: &Path) -> PathBuf {
    matches
        .get_one::<PathBuf>("config")
        .cloned()
        .unwrap_or_else(|| config_path.join("config.yml"))
}

fn handle_config_only_subcommands(
    matches: &ArgMatches,
    config_path: &Path,
    config_file: &Path,
    config: &Config,
) -> Result<Option<Action>> {
    if matches.subcommand_name() == Some("streams") {
        let action = dispatch::dispatch_streams(
            matches,
            config_path.to_path_buf(),
            config_file.to_path_buf(),
        )?;
        return Ok(Some(action));
    }

    if matches.subcommand_matches("show").is_some() {
        print_hosts(config);
        exit(0);
    }

    Ok(None)
}

fn print_hosts(config: &Config) {
    println!("Hosts:");
    let width = config
        .hosts
        .keys()
        .map(|name| name.chars().count())
        .max()
        .unwrap_or(0)
        .saturating_add(2);
    for (name, host) in &config.hosts {
        match host_place(host.endpoint.as_deref(), host.region.as_deref()) {
            Some(place) if !place_contains_key(&place, host) => {
                let pad = " ".repeat(width.saturating_sub(name.chars().count()));
                println!("   - {name}{pad}({place})");
            }
            _ => println!("   - {name}"),
        }
    }
}

/// An endpoint path can carry a configured key. Omit the place rather than print it.
fn place_contains_key(place: &str, host: &Host) -> bool {
    let secret = host.secret_key.expose_secret();
    let enc = host.enc_key.as_ref().map(ExposeSecret::expose_secret);
    secret_in_place(place, &host.access_key)
        || secret_in_place(place, secret)
        || enc.is_some_and(|key| secret_in_place(place, key))
}

/// A path may store the key as `%2B` rather than `+`. Either form hides the place.
fn secret_in_place(place: &str, secret: &str) -> bool {
    if secret.is_empty() {
        return false;
    }
    if place.contains(secret) {
        return true;
    }
    let mut encoded = String::new();
    for byte in secret.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    place
        .to_ascii_lowercase()
        .contains(&encoded.to_ascii_lowercase())
}

/// Where a host points, for `s3m show`. An endpoint names a custom provider.
/// A region alone is AWS. Nothing here is a key.
fn host_place(endpoint: Option<&str>, region: Option<&str>) -> Option<String> {
    let endpoint = endpoint.map(str::trim).filter(|value| !value.is_empty());
    if let Some(endpoint) = endpoint {
        return display_endpoint(endpoint);
    }
    region
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.chars().any(char::is_control))
        // A region is a name. A pasted URL can carry userinfo, a query or a fragment.
        .filter(|value| !value.contains(['@', '?', '#']))
        .map(|region| format!("AWS - {region}"))
}

/// The endpoint as the operator configured it, without userinfo, query or fragment.
/// A value that cannot be shown without a credential is omitted.
fn display_endpoint(raw: &str) -> Option<String> {
    if raw.chars().any(char::is_control) {
        return None;
    }
    if !raw.contains(['@', '?', '#']) {
        return Some(raw.to_string());
    }
    let had_scheme = raw.split_once("://").is_some_and(|(scheme, rest)| {
        !rest.is_empty()
            && (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
    });
    if raw.contains("://") && !had_scheme {
        return None;
    }
    let owned;
    let candidate = if had_scheme {
        raw
    } else {
        owned = format!("https://{raw}");
        owned.as_str()
    };
    let url = url::Url::parse(candidate).ok()?;
    let host = match url.host()? {
        url::Host::Ipv6(addr) => format!("[{addr}]"),
        other => other.to_string(),
    };
    let mut shown = if had_scheme {
        format!("{}://{host}", url.scheme())
    } else {
        host
    };
    if let Some(port) = url.port() {
        shown = format!("{shown}:{port}");
    }
    let path = url.path();
    if path != "/" {
        shown.push_str(path);
    }
    if shown.chars().any(char::is_control) || shown.contains(['@', '?', '#']) {
        None
    } else {
        Some(shown)
    }
}

fn apply_host_defaults(host: &Host, global_args: &mut GlobalArgs) -> Result<()> {
    if host.compress.unwrap_or(false) {
        global_args.compress = true;
    }

    if let Some(enc_key) = &host.enc_key {
        if enc_key.expose_secret().len() != 32 {
            return Err(anyhow!("Encryption key must be 32 characters long."));
        }

        global_args.encrypt = true;
        global_args.enc_key = Some(enc_key.clone());
    }

    Ok(())
}

fn build_s3(matches: &ArgMatches, name: &str, host: &Host, bucket: Option<String>) -> Result<S3> {
    let region = host.get_region()?;
    let no_sign_request = matches
        .get_one::<bool>("no-sign-request")
        .copied()
        .unwrap_or(false);
    // A presigned URL is always signed with the host's keys, also when
    // --no-sign-request is given: the flag has never changed what share prints.
    let credentials = if matches.subcommand_name() == Some("share") {
        host.presign_credentials(name)?
    } else {
        host.credentials(name, no_sign_request)?
    };

    Ok(S3::new(&credentials, &region, bucket, no_sign_request))
}

fn resolve_s3_and_action(
    matches: &ArgMatches,
    config_path: &Path,
    config: &Config,
    buf_size: usize,
    global_args: &mut GlobalArgs,
) -> Result<(S3, Action)> {
    let s3_location = host_bucket_key(matches)?;
    log::info!("host_buket_key: {s3_location:#?}");

    let host = get_host(config, config_path, &s3_location)?;
    log::debug!("host: {host:#?}");

    apply_host_defaults(host, global_args)?;
    let s3 = build_s3(matches, &s3_location.host, host, s3_location.bucket.clone())?;
    log::debug!("S3:\n{s3}");

    let action = dispatch::dispatch(&s3_location, buf_size, config_path, matches, global_args)?;
    let action = dispatch::finalize_action(action, matches, config, config_path)?;

    Ok((s3, action))
}

// `S3M_HOME`, otherwise `~/.config/s3m`: the same directory a library user
// finds through `s3m_core::config`.
use s3m_core::config::config_dir;

/// # Errors
/// Will return an error if the config file is not found
pub fn start() -> Result<(S3, Action, GlobalArgs)> {
    // --help and --version exit inside get_matches, before anything is written.
    // Nothing is created here: a read-only home must not stop `ls`, `get` or `rm`. The
    // upload state directories are created when an upload first writes to them.
    let config_path = config_dir();
    let matches = commands::new(&config_path).get_matches();

    init_logger(&matches);

    log::info!("config path: {}", config_path.display());
    handle_early_exit_commands(&matches, &config_path)?;

    let buf_size = resolve_buffer_size(&matches);
    log::info!("buffer size: {buf_size}");

    let mut global_args = build_global_args(&matches);
    let config_file = resolve_config_file(&matches, &config_path);
    let config = Config::new(&config_file)?;

    log::debug!("config: {config:#?}");

    if let Some(action) =
        handle_config_only_subcommands(&matches, &config_path, &config_file, &config)?
    {
        return Ok((placeholder_s3(), action, global_args));
    }

    let (s3, action) =
        resolve_s3_and_action(&matches, &config_path, &config, buf_size, &mut global_args)?;
    log::debug!("globals: {global_args:#?}, action: {action:#?}");

    Ok((s3, action, global_args))
}

pub fn get_host<'a>(
    config: &'a Config,
    config_path: &Path,
    hbk: &'a S3Location,
) -> Result<&'a Host> {
    if hbk.host.is_empty() {
        return Err(anyhow!(
            "No \"host\" found, check config file {}/config.yml, For more information try {}",
            config_path.display(),
            "--help".green()
        ));
    }

    config.get_host(&hbk.host).map_err(|host_name| {
        anyhow!(
            "Could not find host: \"{}\". Check config file {}/config.yml, For more information try {}",
            host_name.to_string().red(),
            config_path.display(),
            "--help".green()
        )
    })
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::unnecessary_wraps
)]
mod tests {
    use super::*;
    use crate::{
        cli::commands::new,
        s3::{Credentials, Region, S3},
        stream::{
            db::Db,
            state::{StreamMetadata, StreamMode, state_dir, write_metadata},
        },
    };
    use secrecy::SecretString;
    use std::{fs, fs::File, io::Write, str::FromStr};
    use tempfile::TempDir;

    const CONF: &str = r"---
hosts:
  aws:
    region: us-east-1
    access_key: XXX
    secret_key: YYY";

    #[test]
    fn test_get_host_from_hbk() {
        let tmp_dir = TempDir::new().unwrap();
        println!("tmp_dir: {:?}", tmp_dir.path());
        let config_path = tmp_dir.path().join("config.yml");
        let mut tmp_file = File::create(&config_path).unwrap();
        tmp_file.write_all(CONF.as_bytes()).unwrap();
        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec!["s3m", "ls", "aws/bucket/x"])
            .unwrap();
        let hbk = host_bucket_key(&matches).unwrap();
        assert_eq!(
            hbk,
            S3Location {
                host: String::from("aws"),
                bucket: Some(String::from("bucket")),
                key: Some(String::from("x")),
            }
        );
        let config = Config::new(config_path.clone()).unwrap();
        let host = get_host(&config, &config_path, &hbk);
        assert!(host.is_ok());

        let host = host.unwrap();
        assert_eq!(
            host.get_region().unwrap(),
            Region::from_str("us-east-1").unwrap()
        );
    }

    #[test]
    fn test_get_bucket_from_hbp_leading_slash() {
        let tmp_dir = TempDir::new().unwrap();
        println!("tmp_dir: {:?}", tmp_dir.path());
        let config_path = tmp_dir.path().join("config.yml");
        let mut tmp_file = File::create(&config_path).unwrap();
        tmp_file.write_all(CONF.as_bytes()).unwrap();
        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec!["s3m", "aws//bucket/x"])
            .unwrap();
        let hbp = host_bucket_key(&matches);
        assert!(hbp.is_err());
        let error = hbp.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Bucket name missing, expected format")
        );
    }

    #[test]
    fn test_legacy_clean_uses_stream_cleanup_logic() {
        let tmp_dir = TempDir::new().unwrap();
        let s3 = S3::new(
            &Credentials::new("AKIAIOSFODNN7EXAMPLE", &SecretString::new("secret".into())),
            &"us-east-1".parse::<Region>().unwrap(),
            Some("bucket".to_string()),
            false,
        );
        let path = state_dir(tmp_dir.path(), "good");
        std::fs::create_dir_all(&path).unwrap();
        let db = Db::open_existing(&path, format!("{} key 1", &s3.hash()[..8])).unwrap();
        db.save_upload_id("upload-1").unwrap();
        db.create_part(1, 0, 10, None).unwrap();
        db.db_parts().unwrap().flush().unwrap();
        write_metadata(
            tmp_dir.path(),
            &StreamMetadata {
                version: 1,
                id: "good".to_string(),
                host: "aws".to_string(),
                bucket: "bucket".to_string(),
                key: "key".to_string(),
                source_path: tmp_dir.path().join("source.bin"),
                checksum: "good".to_string(),
                file_size: 10,
                file_mtime: 1,
                part_size: 10,
                db_key: db.state_key().to_string(),
                created_at: 1,
                updated_at: Some(1),
                pipe: false,
                compress: false,
                encrypt: false,
                mode: StreamMode::FileMultipart,
            },
        )
        .unwrap();

        let broken_dir = state_dir(tmp_dir.path(), "broken");
        fs::create_dir_all(&broken_dir).unwrap();
        fs::write(broken_dir.join("state.yml"), "not: [valid").unwrap();

        legacy_clean(tmp_dir.path()).unwrap();

        assert!(state_dir(tmp_dir.path(), "good").exists());
        assert!(!state_dir(tmp_dir.path(), "broken").exists());
    }

    #[test]
    fn host_place_names_the_endpoint_or_the_aws_region() {
        assert_eq!(
            host_place(None, Some("us-east-1")).as_deref(),
            Some("AWS - us-east-1")
        );
        assert_eq!(
            host_place(None, Some("  eu-central-1  ")).as_deref(),
            Some("AWS - eu-central-1")
        );
        assert_eq!(
            host_place(Some("  http://127.0.0.1:9  "), None).as_deref(),
            Some("http://127.0.0.1:9")
        );
        assert_eq!(
            host_place(Some("s3.us-west-000.backblazeb2.com"), None).as_deref(),
            Some("s3.us-west-000.backblazeb2.com")
        );
        assert_eq!(
            host_place(Some("https://rustfs.example.com"), Some("us-east-1"),).as_deref(),
            Some("https://rustfs.example.com")
        );
        assert_eq!(host_place(None, None), None);
        assert_eq!(
            host_place(None, Some("https://user:pass@evil.example/hide?token=x"),),
            None
        );
        assert_eq!(
            host_place(Some("   "), Some("us-east-1")).as_deref(),
            Some("AWS - us-east-1")
        );
        assert_eq!(
            host_place(Some("http://127.0.0.1:9"), None).as_deref(),
            Some("http://127.0.0.1:9")
        );
    }

    #[test]
    fn host_place_drops_credentials_from_the_endpoint() {
        let shown = host_place(
            Some("https://user:s3cret@minio.example:9000/base?token=s3cret#frag"),
            Some("us-east-1"),
        );
        assert_eq!(shown.as_deref(), Some("https://minio.example:9000/base"));
        let shown = shown.unwrap();
        assert!(!shown.contains("s3cret"));
        assert!(!shown.contains("user"));
        assert!(!shown.contains("token"));

        assert_eq!(
            host_place(Some("operator:s3cret@minio.example:9000"), None).as_deref(),
            Some("minio.example:9000")
        );
        assert_eq!(
            host_place(Some("https://[::1]:9000"), None).as_deref(),
            Some("https://[::1]:9000")
        );
        assert_eq!(
            host_place(Some("ftp://user:s3cret@files.example"), None),
            None
        );
        assert_eq!(
            host_place(Some("http://ok.example\nX-Secret: s3cret"), None),
            None
        );
        assert_eq!(host_place(None, Some("us-east-1\nsecret")), None);
    }
}
