pub mod cmd_acl;
pub mod cmd_cb;
pub mod cmd_du;
pub mod cmd_get;
pub mod cmd_ls;
pub mod cmd_monitor;
pub mod cmd_object_lock;
pub mod cmd_rm;
pub mod cmd_share;
pub mod cmd_show;
pub mod cmd_streams;

use crate::cli::age_filter::{AgeFilter, parse_age_filter};
use clap::{
    Arg, ArgAction, ColorChoice, Command,
    builder::ValueParser,
    builder::styling::{AnsiColor, Effects, Styles},
};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

pub fn validator_key_value() -> ValueParser {
    ValueParser::from(move |s: &str| -> std::result::Result<String, String> {
        for pair in s.split(';') {
            match pair.split_once('=') {
                Some(_) => (),
                None => return Err(String::from("metadata format is key1=value1;key2=value2")),
            }
        }
        Ok(s.to_string())
    })
}

pub fn validator_is_num() -> ValueParser {
    ValueParser::from(move |s: &str| -> std::result::Result<usize, String> {
        s.parse::<usize>()
            .map_err(|_| String::from("Not a valid number"))
    })
}

pub fn validator_is_file() -> ValueParser {
    ValueParser::from(move |s: &str| -> std::result::Result<PathBuf, String> {
        if let Ok(metadata) = fs::metadata(s)
            && metadata.is_file()
        {
            return Ok(PathBuf::from(s));
        }

        Err(format!("Invalid file path or file does not exist: '{s}'"))
    })
}

pub fn validator_is_dir() -> ValueParser {
    ValueParser::from(move |s: &str| -> std::result::Result<PathBuf, String> {
        if let Ok(metadata) = fs::metadata(s)
            && metadata.is_dir()
        {
            return Ok(PathBuf::from(s));
        }

        Err(format!("Invalid path or directory does not exist: '{s}'"))
    })
}

pub fn validator_age_filter() -> ValueParser {
    ValueParser::from(move |s: &str| -> std::result::Result<AgeFilter, String> {
        parse_age_filter(s).map_err(|error| error.to_string())
    })
}

const LONG_ABOUT: &str =
    "Store files and streams in S3-compatible object storage using a named host from config.yml.";

const LONG_AFTER_HELP: &str = "\
Path format:
  host/bucket/object

What is 'host'?
  A host is a named entry in ~/.config/s3m/config.yml, for example:
    aws
    rustfs
    backblaze

Examples:
  s3m file.dat s3/my-bucket/file.dat
  mariadb-dump db | s3m --pipe s3/backups/db.sql
  s3m --compress dump.sql s3/backups/dump.sql.zst
  s3m get s3/my-bucket/file.dat /tmp/file.dat

Notes:
  File multipart uploads can be resumed.
  STDIN / --pipe uploads cannot be resumed after interruption.
  Unknown-size STDIN uploads use fixed 512 MiB multipart parts.
";

fn command_styles() -> Styles {
    Styles::styled()
        .header(AnsiColor::Yellow.on_default() | Effects::BOLD)
        .usage(AnsiColor::Green.on_default() | Effects::BOLD)
        .literal(AnsiColor::Blue.on_default() | Effects::BOLD)
        .placeholder(AnsiColor::Green.on_default())
}

fn default_num_threads() -> String {
    crate::s3::tools::default_concurrency()
        .min(u8::MAX as usize)
        .to_string()
}

/// `s3m --version`, in rustc's format: `0.23.0 (7464e3d15 2026-11-21)`, the
/// short commit hash and commit date `build.rs` found. `s3m -V` stays the bare
/// version for scripts.
const LONG_VERSION: &str = env!("S3M_LONG_VERSION");

fn base_command() -> Command {
    Command::new("s3m")
        .version(env!("CARGO_PKG_VERSION"))
        .long_version(LONG_VERSION)
        .about("Store files and streams in S3-compatible object storage")
        .long_about(LONG_ABOUT)
        .after_long_help(LONG_AFTER_HELP)
        .subcommand_negates_reqs(true)
        .color(ColorChoice::Auto)
        .styles(command_styles())
}

fn add_transfer_args(cmd: Command, config_streams_path: &Path) -> Command {
    let cmd = cmd
        .arg(
            Arg::new("clean")
            .long("clean")
            .help("clean local multipart stream state")
            .long_help(format!(
                "Clean broken or completed local multipart state while keeping active or resumable entries, and those with an upload that may still be open.\n\nPath: {}",
                config_streams_path.display()
            ))
            .num_args(0)
        )
        .arg(
            Arg::new("checksum")
            .help("Additional checksums algorithms")
            .long_help("Request an additional object checksum.\n\nSupported values: crc32, crc32c, sha1, sha256.\nOnly applies to plain file uploads: not --pipe, and not with compression or encryption (the --compress flag, or compress / enc_key in the host's config).\nThe checksum replaces Content-MD5 on the upload requests.\nNot every server supports every algorithm on multipart uploads: Cloudflare R2 accepts crc32 and crc32c there, but not sha1 or sha256.")
            .long("checksum")
            .value_parser([
                "crc32",
                "crc32c",
                "sha1",
                "sha256",
            ])
            .value_name("algorithm")
            .num_args(1)
            .conflicts_with("pipe")
        )
        .arg(
            Arg::new("quiet")
            .long("quiet")
            .short('q')
            .help("Don't show progress bar")
            .long_help("Disable progress output. Useful for scripts and cron jobs.")
            .num_args(0)
        )
        .arg(
            Arg::new("acl")
            .help("The canned ACL to apply to the object example")
            .long_help("Apply a canned ACL to the uploaded object or bucket.\n\nCommon values: private, public-read, bucket-owner-full-control.")
            .long("acl")
            .value_parser([
                "private",
                "public-read",
                "public-read-write",
                "authenticated-read",
                "aws-exec-read",
                "bucket-owner-read",
                "bucket-owner-full-control",
            ])
            .short('a')
            .num_args(1)
        )
        .arg(
            Arg::new("meta")
            .long("meta")
            .short('m')
            .help("Object metadata, example: \"key1=value1;key2=value2\"")
            .long_help("Attach user-defined object metadata.\n\nFormat:\n  key1=value1;key2=value2\n\nThis becomes x-amz-meta-* headers on upload.")
            .value_parser(validator_key_value())
            .num_args(1)
        )
        .arg(
            Arg::new("pipe")
            .long("pipe")
            .short('p')
            .help("Read from STDIN")
            .long_help("Read upload data from STDIN instead of a local file.\n\nUseful for pipelines such as pg_dump, mariadb-dump or backup tools.\nSTDIN uploads are not resumable after interruption.")
            .num_args(0)
        )
        .arg(
            Arg::new("buffer")
            .default_value("10485760")
            .help("Buffer \"part size\" in bytes, doesn't apply when reading from STDIN (--pipe option)")
            .long_help("Multipart part size in bytes for file uploads.\n\nDefault: 10485760 (10 MiB).\nDoes not apply to --pipe, which uses a fixed streaming buffer.")
            .long("buffer")
            .short('b')
            .num_args(1)
            .value_parser(validator_is_num())
        )
        .arg(
            Arg::new("config")
            .long("config")
            .long_help("Path to config.yml.\n\nDefault:\n  $S3M_HOME/config.yml when S3M_HOME is set, otherwise ~/.config/s3m/config.yml\n\nS3M_HOME also holds the local upload state (streams/).")
            .num_args(1)
            .short('c')
            .value_parser(validator_is_file())
            .value_name("config.yml")
        )
        .arg(
            Arg::new("arguments")
            .help("/path/to/file host/bucket/object")
            .long_help("Upload syntax:\n  /path/to/file host/bucket/object\n\nExamples:\n  file.dat s3/my-bucket/file.dat\n  /backups/db.sql rustfs/backups/db.sql\n\nWhen using --pipe, only the destination object path is required:\n  s3/backups/db.sql")
            .required_unless_present_any(["clean", "decrypt"])
            .num_args(1..=2)
        );

    add_object_lock_args(cmd)
}

/// S3 Object Lock (WORM) flags for the upload path.
fn add_object_lock_args(cmd: Command) -> Command {
    cmd
        .arg(
            Arg::new("object-lock-mode")
            .long("object-lock-mode")
            .help("Object Lock retention mode: GOVERNANCE or COMPLIANCE")
            .long_help("Apply S3 Object Lock retention to the uploaded object.\n\nGOVERNANCE: privileged users may bypass and delete.\nCOMPLIANCE: nobody can delete/overwrite until the retention date.\n\nRequires --retain-until and a bucket created with --object-lock.")
            .value_parser(["GOVERNANCE", "COMPLIANCE"])
            .requires("retain-until")
            .num_args(1)
        )
        .arg(
            Arg::new("retain-until")
            .long("retain-until")
            .help("Retain-until date (RFC 3339), e.g. 2027-01-01T00:00:00Z")
            .long_help("Date until which the object is retained, in RFC 3339 format\n(e.g. 2027-01-01T00:00:00Z). Used with --object-lock-mode.")
            .requires("object-lock-mode")
            .num_args(1)
        )
        .arg(
            Arg::new("legal-hold")
            .long("legal-hold")
            .help("Apply an Object Lock legal hold (ON) to the uploaded object")
            .long_help("Place a legal hold on the uploaded object.\n\nIndependent of retention: the object cannot be deleted while the\nhold is ON. Requires a bucket created with --object-lock.")
            .action(ArgAction::SetTrue)
        )
}

fn add_runtime_args(cmd: Command, num_threads: String) -> Command {
    cmd
        .arg(
            Arg::new("tmp-dir")
            .help("Specify a directory for temporarily storing the STDIN buffer")
            .long_help("Directory used for temporary streaming buffers.\n\nThis matters mainly for --pipe, compression and encryption paths.\n\nDefault: the system temp directory ($TMPDIR, usually /tmp)")
            .short('t')
            .long("tmp-dir")
            // No default_value: clap would validate it on every command, so a missing
            // temp directory (a FROM scratch image, a bad $TMPDIR) broke even `ls`.
            // Uploads fall back to std::env::temp_dir() when they need it.
            .value_parser(validator_is_dir())
            .num_args(1)
        )
        .arg(
            Arg::new("verbose")
            .help("Verbosity level")
            .long_help("Increase log verbosity.\n\n-v for info, -vv for debug, -vvv for trace.")
            .short('v')
            .long("verbose")
            .global(true)
            .action(clap::ArgAction::Count)
        )
        .arg(
            Arg::new("number")
            .help("Number of max concurrent requests")
            .long_help("Maximum number of concurrent multipart requests.\n\nDefault is based on available CPUs.")
            .short('n')
            .long("number")
            .default_value(num_threads)
            .value_parser(clap::value_parser!(u8).range(1..=255))
            .num_args(1)
        )
        .arg(
            Arg::new("no-sign-request")
            .help("Make requests as anonymous user (no credentials used)")
            .long_help("Make unsigned requests. Useful for public buckets or anonymous endpoints.")
            .long("no-sign-request")
            .global(true)
            .num_args(0)
        )
        .arg(
            Arg::new("throttle")
            .help("Bandwidth throttle in kilobytes per second, 0 to disable")
            .long_help("Limit upload/download bandwidth in kilobytes per second.\n\nUse 0 to disable throttling.")
            .long("kilobytes")
            .short('k')
            .default_value("0")
            .value_name("kilobytes")
            .value_parser(validator_is_num())
            .global(true)
            .num_args(1)
        )
        .arg(
            Arg::new("retries")
            .help("Number of attempts (0 means one attempt)")
            .long_help("Number of attempts for a single-part upload or for each upload part or streaming request.\n\n0 makes a single attempt without retrying.")
            .long("retries")
            .short('r')
            .default_value("3")
            .value_parser(clap::value_parser!(u32))
            .num_args(1)
        )
        .arg(
            Arg::new("compress")
            .help("Compress")
            .long_help("Compress input using zstd before upload.")
            .long("compress")
            .short('x')
            .num_args(0)
            .conflicts_with("checksum")
        )
        .arg(
            Arg::new("decrypt")
            .help("Decrypt encrypted file with s3m, need to provide the key")
            .long_help("Decrypt a file previously encrypted by s3m.\n\nUsage:\n  s3m --decrypt file.enc <32-byte-key>")
            .long("decrypt")
            .short('d')
            .num_args(2)
            .value_names(["file.enc", "key"])
        )
}

fn add_subcommands(cmd: Command) -> Command {
    cmd.subcommand(cmd_acl::command())
        .subcommand(cmd_du::command())
        .subcommand(cmd_get::command())
        .subcommand(cmd_ls::command())
        .subcommand(cmd_monitor::command())
        .subcommand(cmd_object_lock::command())
        .subcommand(cmd_cb::command())
        .subcommand(cmd_rm::command())
        .subcommand(cmd_share::command())
        .subcommand(cmd_show::command())
        .subcommand(cmd_streams::command())
}

pub fn new(config_path: &Path) -> Command {
    let config_streams_path = config_path.join("streams");

    let cmd = base_command();
    let cmd = add_transfer_args(cmd, &config_streams_path);
    let cmd = add_runtime_args(cmd, default_num_threads());
    add_subcommands(cmd)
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
    use anyhow::Result;
    use std::fs::File;
    use std::io::Write;
    use tempfile::Builder;

    const CONF: &str = r"---
hosts:
  s3:
    region: xx-region-y
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket";

    /// A config directory for one test. It is removed when the returned value is
    /// dropped, at the end of the test (it used to be kept: every run left one
    /// directory per test in the system's temporary directory).
    fn get_config() -> Result<tempfile::TempDir> {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir()?;
        let config_path = tmp_dir.path().join("config.yml");
        let mut config = File::create(&config_path)?;
        config.write_all(CONF.as_bytes())?;
        Ok(tmp_dir)
    }

    #[test]
    fn test_short_version_is_bare_and_long_version_adds_commit_and_date() -> Result<()> {
        let config = get_config()?;
        let cmd = new(config.path());
        let short = format!("s3m {}", env!("CARGO_PKG_VERSION"));
        assert_eq!(cmd.render_version(), format!("{short}\n"));

        // `s3m X.Y.Z`, `s3m X.Y.Z (hash)` or `s3m X.Y.Z (hash YYYY-MM-DD)`.
        let long = cmd.render_long_version();
        let details = long
            .strip_suffix('\n')
            .and_then(|line| line.strip_prefix(short.as_str()))
            .unwrap_or_else(|| panic!("unexpected --version {long:?}"));
        if !details.is_empty() {
            let inner = details
                .strip_prefix(" (")
                .and_then(|rest| rest.strip_suffix(')'))
                .unwrap_or_else(|| panic!("unexpected --version {long:?}"));
            let (hash, date) = inner.split_once(' ').unwrap_or((inner, ""));
            assert!(
                hash.len() == 9 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "{long:?}"
            );
            assert!(
                date.is_empty() || jiff::civil::Date::strptime("%Y-%m-%d", date).is_ok(),
                "{long:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_check_defaults() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(
            m.get_one::<String>("arguments").map(String::as_str),
            Some("test")
        );
        assert_eq!(m.get_one::<usize>("buffer").copied(), Some(10_485_760));
        assert_eq!(m.get_one::<bool>("clean").copied(), Some(false));
        // Resolved to ~/.config/s3m/config.yml after early exits, see start.rs
        assert_eq!(m.get_one::<PathBuf>("config"), None);
        assert_eq!(m.get_one::<usize>("throttle").copied(), Some(0));
        assert_eq!(m.get_one::<u32>("retries").copied(), Some(3));

        Ok(())
    }

    #[test]
    fn test_check_clean() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--clean"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(m.get_one::<bool>("clean").copied(), Some(true));

        Ok(())
    }

    #[test]
    fn test_check_buffer() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--buffer", "123"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(m.get_one::<usize>("buffer").copied(), Some(123));

        Ok(())
    }

    #[test]
    fn test_check_config() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--config", "test.yml"]);
        assert!(m.is_err());

        Ok(())
    }

    #[test]
    fn test_check_pipe() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--pipe"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(m.get_one::<bool>("pipe").copied(), Some(true));

        Ok(())
    }

    #[test]
    fn test_short_help_stays_compact() -> Result<()> {
        let config = get_config().unwrap();
        let mut cmd = new(config.path());
        let short_help = cmd.render_help().to_string();

        assert!(!short_help.contains("Examples:"));
        assert!(!short_help.contains("STDIN / --pipe uploads cannot be resumed"));

        Ok(())
    }

    #[test]
    fn test_long_help_contains_examples_and_notes() -> Result<()> {
        let config = get_config().unwrap();
        let mut cmd = new(config.path());
        let long_help = cmd.render_long_help().to_string();

        assert!(long_help.contains("Examples:"));
        assert!(long_help.contains("mariadb-dump db | s3m --pipe"));
        assert!(long_help.contains("STDIN / --pipe uploads cannot be resumed"));

        Ok(())
    }

    #[cfg(not(target_os = "windows"))]
    #[test]
    fn test_check_tmp_dir() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--tmp-dir", "/tmp"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(
            m.get_one::<PathBuf>("tmp-dir")
                .map(|s| s.display().to_string()),
            Some("/tmp".to_string())
        );

        Ok(())
    }

    // Regression: the default was validated on every command, before any of them ran.
    #[test]
    fn test_tmp_dir_has_no_default_to_validate() -> Result<()> {
        let config = get_config().unwrap();
        let m = new(config.path()).try_get_matches_from(vec!["s3m", "test"])?;
        assert_eq!(m.get_one::<PathBuf>("tmp-dir"), None);
        Ok(())
    }

    #[test]
    fn test_check_quiet() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--quiet"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(m.get_one::<bool>("quiet").copied(), Some(true));

        Ok(())
    }

    #[test]
    fn test_check_acl() -> Result<()> {
        let tets = vec![
            "private",
            "public-read",
            "public-read-write",
            "authenticated-read",
            "aws-exec-read",
            "bucket-owner-read",
            "bucket-owner-full-control",
        ];
        for acl in tets {
            let config = get_config().unwrap();
            let cmd = new(config.path());
            let m = cmd.try_get_matches_from(vec!["s3m", "test", "--acl", acl]);
            assert!(m.is_ok());

            // get matches
            let m = m.unwrap();
            assert_eq!(m.get_one::<String>("acl").map(String::as_str), Some(acl));
        }
        Ok(())
    }

    #[test]
    fn test_check_meta() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--meta", "key1=value1;key2=value2"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(
            m.get_one::<String>("meta").map(String::as_str),
            Some("key1=value1;key2=value2")
        );

        Ok(())
    }

    #[test]
    fn test_check_checksum() -> Result<()> {
        let tests = vec!["crc32", "crc32c", "sha1", "sha256"];
        for checksum in tests {
            let config = get_config().unwrap();
            let cmd = new(config.path());
            let m = cmd.try_get_matches_from(vec!["s3m", "test", "--checksum", checksum]);
            assert!(m.is_ok());

            // get matches
            let m = m.unwrap();
            assert_eq!(
                m.get_one::<String>("checksum").map(String::as_str),
                Some(checksum)
            );
        }
        Ok(())
    }

    #[test]
    fn test_check_number() -> Result<()> {
        let tests = vec!["1", "255"];
        for n in tests {
            let config = get_config().unwrap();
            let cmd = new(config.path());
            let m = cmd.try_get_matches_from(vec!["s3m", "test", "--number", n]);
            assert!(m.is_ok());

            // get matches
            let m = m.unwrap();
            assert_eq!(m.get_one::<u8>("number").copied(), Some(n.parse()?));
        }
        Ok(())
    }

    #[test]
    fn test_check_number_invalid() -> Result<()> {
        let tests = vec!["0", "256"];
        for n in tests {
            let config = get_config().unwrap();
            let cmd = new(config.path());
            let m = cmd.try_get_matches_from(vec!["s3m", "test", "--number", n]);
            assert!(m.is_err());
        }
        Ok(())
    }

    #[test]
    fn test_check_throttle() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--kilobytes", "1024"]);
        assert!(m.is_ok());
        let m = m.unwrap();
        assert_eq!(m.get_one::<usize>("throttle").copied(), Some(1024));

        let cmd2 = new(config.path());
        let m2 = cmd2.try_get_matches_from(vec!["s3m", "test", "-k", "500"]);
        assert!(m2.is_ok());
        let m2 = m2.unwrap();
        assert_eq!(m2.get_one::<usize>("throttle").copied(), Some(500));
        Ok(())
    }

    #[test]
    fn test_check_compress() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--compress"]);
        assert!(m.is_ok());
        let m = m.unwrap();
        assert_eq!(m.get_one::<bool>("compress").copied(), Some(true));

        let cmd2 = new(config.path());
        let m2 = cmd2.try_get_matches_from(vec!["s3m", "test", "-x"]);
        assert!(m2.is_ok());
        let m2 = m2.unwrap();
        assert_eq!(m2.get_one::<bool>("compress").copied(), Some(true));
        Ok(())
    }

    #[test]
    fn test_check_decrypt() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "--decrypt", "file.enc", "mykey"]);
        assert!(m.is_ok());
        let m = m.unwrap();
        let vals: Vec<&str> = m
            .get_many::<String>("decrypt")
            .unwrap()
            .map(std::string::String::as_str)
            .collect();
        assert_eq!(vals, vec!["file.enc", "mykey"]);
        Ok(())
    }

    #[test]
    fn test_check_verbose() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "-vvv"]);
        assert!(m.is_ok());
        let m = m.unwrap();
        assert_eq!(m.get_count("verbose"), 3);

        let cmd2 = new(config.path());
        let m2 = cmd2.try_get_matches_from(vec!["s3m", "test", "--verbose"]);
        assert!(m2.is_ok());
        let m2 = m2.unwrap();
        assert_eq!(m2.get_count("verbose"), 1);
        Ok(())
    }

    #[test]
    fn test_check_no_sign_request() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--no-sign-request"]);
        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();

        assert!(
            m.get_one::<bool>("no-sign-request")
                .copied()
                .unwrap_or(false)
        );

        Ok(())
    }

    #[test]
    fn test_check_arguments() -> Result<()> {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "/path/to/file", "s3/my-bucket/path/to/file"]);

        assert!(m.is_ok());

        // get matches
        let m = m.unwrap();
        assert_eq!(
            m.get_one::<String>("arguments").map(String::as_str),
            Some("/path/to/file")
        );
        let args: Vec<&str> = m
            .get_many::<String>("arguments")
            .unwrap_or_default()
            .map(String::as_str)
            .collect();
        assert_eq!(args, vec!["/path/to/file", "s3/my-bucket/path/to/file"]);

        Ok(())
    }

    #[test]
    fn test_retries() -> Result<()> {
        let tests = vec!["0", "10"];
        for n in tests {
            let config = get_config().unwrap();
            let cmd = new(config.path());
            let m = cmd.try_get_matches_from(vec!["s3m", "test", "--retries", n]);
            assert!(m.is_ok());

            // get matches
            let m = m.unwrap();
            assert_eq!(m.get_one::<u32>("retries").copied(), Some(n.parse()?));
        }
        Ok(())
    }

    #[test]
    fn test_conflicts_pipe_checksum() {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--pipe", "--checksum"]);
        assert!(m.is_err());
    }

    #[test]
    fn test_conflicts_compress_checksum() {
        let config = get_config().unwrap();
        let cmd = new(config.path());
        let m = cmd.try_get_matches_from(vec!["s3m", "test", "--compress", "--checksum"]);
        assert!(m.is_err());
    }
}
