use crate::{
    cli::{
        Config,
        actions::{
            Action, DeleteGroup, DuGroupBy, ObjectLockSetTarget, StreamCommand,
            monitor::{MonitorOutputFormat, prepare_checks},
        },
        age_filter::AgeFilter,
        globals::GlobalArgs,
        s3_location::{S3Location, parse_location},
        start::get_host,
        time,
    },
    s3::{ObjectLock, ObjectLockMode, S3, actions::ObjectIdentifier},
};
use anyhow::{Context, Result, anyhow};
use colored::Colorize;
use std::{
    borrow::ToOwned,
    collections::BTreeMap,
    path::{Path, PathBuf},
    string::String,
};

/// # Errors
/// Will return `Err` if the streams subcommand arguments are invalid
pub fn dispatch_streams(
    matches: &clap::ArgMatches,
    s3m_dir: PathBuf,
    config_file: PathBuf,
) -> Result<Action> {
    let streams = matches
        .subcommand_matches("streams")
        .context("streams arguments missing")?;

    let command = match streams.subcommand() {
        None | Some(("ls", _)) => StreamCommand::List,
        Some(("show", sub_m)) => StreamCommand::Show {
            id: sub_m
                .get_one::<String>("id")
                .cloned()
                .context("id missing")?,
        },
        Some(("resume", sub_m)) => StreamCommand::Resume {
            id: sub_m
                .get_one::<String>("id")
                .cloned()
                .context("id missing")?,
            no_sign_request: matches
                .get_one::<bool>("no-sign-request")
                .copied()
                .unwrap_or(false),
        },
        Some(("clean", _)) => StreamCommand::Clean,
        Some((other, _)) => return Err(anyhow!("unsupported streams subcommand: {other}")),
    };

    let json = streams.get_one::<bool>("json").copied().unwrap_or(false);
    if json && matches!(command, StreamCommand::Resume { .. }) {
        return Err(anyhow!("--json is not supported with `s3m streams resume`"));
    }

    Ok(Action::Streams {
        command,
        config_file,
        json,
        s3m_dir,
        number: requested_parallel_requests(matches),
    })
}

fn default_parallel_requests() -> u8 {
    u8::try_from(crate::s3::tools::default_concurrency().min(u8::MAX as usize)).unwrap_or(u8::MAX)
}

fn requested_parallel_requests(matches: &clap::ArgMatches) -> u8 {
    matches
        .try_get_one::<u8>("number")
        .ok()
        .flatten()
        .copied()
        .unwrap_or_else(default_parallel_requests)
}

fn subcommand_matches<'a>(
    matches: &'a clap::ArgMatches,
    subcommand: &str,
) -> Result<&'a clap::ArgMatches> {
    matches
        .subcommand_matches(subcommand)
        .context("arguments missing")
}

fn required_key(hbk: &S3Location) -> Result<String> {
    match &hbk.key {
        Some(key) => Ok(key.clone()),
        None => Err(anyhow!(
            "file name missing, <s3 provider>/<bucket>/{}, For more information try {}",
            "<file name>".red(),
            "--help".green()
        )),
    }
}

fn resolve_prefix(hbk: &S3Location, sub_m: &clap::ArgMatches) -> Result<Option<String>> {
    let flag_prefix = sub_m.get_one::<String>("prefix").cloned();
    match (hbk.key.clone(), flag_prefix) {
        (Some(_), Some(_)) => Err(anyhow!(
            "Prefix provided twice. Use either host/bucket/prefix or --prefix, not both"
        )),
        (Some(prefix), None) | (None, Some(prefix)) => Ok(Some(prefix)),
        (None, None) => Ok(None),
    }
}

fn parse_metadata(meta_str: &str) -> Result<BTreeMap<String, String>> {
    let mut metadata = BTreeMap::new();

    for item in meta_str.split(';') {
        match item.split_once('=') {
            Some((key, val)) => {
                metadata.insert(format!("x-amz-meta-{key}"), val.to_owned());
            }
            None => {
                return Err(anyhow!(
                    "Invalid metadata format: '{item}'. Expected 'key=value' pairs separated by ';'"
                ));
            }
        }
    }

    Ok(metadata)
}

fn dispatch_acl(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    let key = required_key(hbk)?;
    let sub_m = subcommand_matches(matches, "acl")?;
    let acl = sub_m.get_one("acl").cloned();

    Ok(Action::ACL { key, acl })
}

fn dispatch_get(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    let key = required_key(hbk)?;
    let sub_m = subcommand_matches(matches, "get")?;
    let metadata = sub_m.get_one("metadata").copied().unwrap_or(false);
    let args: Vec<&str> = sub_m
        .get_many::<String>("arguments")
        .unwrap_or_default()
        .map(String::as_str)
        .collect();
    let quiet = sub_m.get_one("quiet").copied().unwrap_or(false);
    let force = sub_m.get_one("force").copied().unwrap_or(false);
    let json = sub_m.get_one("json").copied().unwrap_or(false);
    let versions = sub_m.get_one("versions").copied().unwrap_or(false);
    let version = sub_m.get_one("version").cloned();

    if json && !metadata && !versions {
        return Err(anyhow!(
            "--json is only supported with `s3m get --meta` or `s3m get --versions`"
        ));
    }

    let dest = if args.len() == 2 {
        args.get(1).map(|s| (*s).to_string())
    } else {
        None
    };

    Ok(Action::GetObject {
        dest,
        force,
        json,
        key,
        metadata,
        quiet,
        versions,
        version,
    })
}

fn dispatch_du(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    let bucket = hbk
        .bucket
        .clone()
        .context("bucket name missing for du target")?;
    let prefix = hbk.key.clone();
    let sub_m = subcommand_matches(matches, "du")?;
    let group_by = sub_m
        .get_one::<String>("group-by")
        .map(|value| match value.as_str() {
            "day" => DuGroupBy::Day,
            _ => unreachable!("clap validated group-by"),
        });
    let json = sub_m.get_one("json").copied().unwrap_or(false);
    let target = prefix.as_ref().map_or_else(
        || format!("{}/{}", hbk.host, bucket),
        |prefix| format!("{}/{}/{}", hbk.host, bucket, prefix),
    );

    Ok(Action::DiskUsage {
        group_by,
        json,
        prefix,
        target,
    })
}

fn dispatch_ls(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    let sub_m = subcommand_matches(matches, "ls")?;
    let older_than = sub_m.get_one::<AgeFilter>("older-than").copied();
    let prefix = resolve_prefix(hbk, sub_m)?;
    let start_after = sub_m.get_one("start-after").cloned();
    let json = sub_m.get_one("json").copied().unwrap_or(false);
    let max_kub = sub_m
        .get_one::<usize>("max-kub")
        .map(std::string::ToString::to_string);
    let list_multipart_uploads = sub_m
        .get_one("ListMultipartUploads")
        .copied()
        .unwrap_or(false);

    if hbk.bucket.is_none() {
        if older_than.is_some() {
            return Err(anyhow!(
                "--older-than requires a bucket or prefix target, for example s3/my-bucket or s3/my-bucket/prefix"
            ));
        }
        if list_multipart_uploads {
            return Err(anyhow!(
                "--multipart requires a bucket target, for example s3/my-bucket"
            ));
        }
        if prefix.is_some() {
            return Err(anyhow!(
                "--prefix requires a bucket target, for example s3/my-bucket"
            ));
        }
        if start_after.is_some() {
            return Err(anyhow!(
                "--start-after requires a bucket target, for example s3/my-bucket"
            ));
        }
    }

    Ok(Action::ListObjects {
        bucket: hbk.bucket.clone(),
        json,
        list_multipart_uploads,
        max_kub,
        older_than,
        prefix,
        start_after,
    })
}

fn dispatch_monitor(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    if hbk.bucket.is_some() || hbk.key.is_some() {
        return Err(anyhow!(
            "monitor expects a host name only, for example `s3m monitor s3`"
        ));
    }

    let sub_m = subcommand_matches(matches, "monitor")?;
    let format = match sub_m.get_one::<String>("format").map(String::as_str) {
        Some("influxdb") => MonitorOutputFormat::Influxdb,
        _ => MonitorOutputFormat::Prometheus,
    };

    Ok(Action::Monitor {
        host: hbk.host.clone(),
        checks: Vec::new(),
        format,
        exit_on_check_failure: sub_m.get_flag("exit-on-check-failure"),
        number: requested_parallel_requests(matches),
    })
}

fn dispatch_create_bucket(matches: &clap::ArgMatches) -> Result<Action> {
    let sub_m = subcommand_matches(matches, "cb")?;
    let acl = sub_m
        .get_one("acl")
        .map_or_else(|| String::from("private"), |s: &String| s.clone());

    let object_lock = sub_m.get_flag("object-lock");

    Ok(Action::CreateBucket { acl, object_lock })
}

fn dispatch_delete(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    let sub_m = subcommand_matches(matches, "rm")?;
    let older_than = sub_m.get_one::<AgeFilter>("older-than").copied();
    let upload_id = sub_m
        .get_one("UploadId")
        .map_or_else(String::new, |s: &String| s.clone());
    let bucket = sub_m.get_one("bucket").copied().unwrap_or(false);
    let recursive = sub_m.get_one("recursive").copied().unwrap_or(false);
    let version_id = sub_m.get_one::<String>("version-id").cloned();
    let bypass_governance = sub_m.get_flag("bypass-governance");

    let key = if bucket {
        if hbk.key.is_some() {
            return Err(anyhow!(
                "--bucket deletes a whole bucket and cannot be combined with an object key or prefix; use `s3m rm <host>/<bucket>/<prefix> --recursive` to delete a prefix"
            ));
        }
        String::new()
    } else if recursive {
        if sub_m
            .get_many::<String>("arguments")
            .unwrap_or_default()
            .count()
            != 1
        {
            return Err(anyhow!("--recursive expects exactly one prefix target"));
        }
        match hbk.key.as_deref() {
            Some(prefix) if !prefix.is_empty() => prefix.to_string(),
            _ => {
                return Err(anyhow!(
                    "--recursive without --bucket requires a non-empty object prefix, for example s3/my-bucket/path/; use `-b --recursive` to delete a whole bucket"
                ));
            }
        }
    } else if older_than.is_some() {
        if sub_m
            .get_many::<String>("arguments")
            .unwrap_or_default()
            .count()
            != 1
        {
            return Err(anyhow!(
                "--older-than expects exactly one bucket or prefix target"
            ));
        }
        hbk.key.clone().unwrap_or_default()
    } else {
        required_key(hbk)?
    };

    if bucket && older_than.is_some() {
        return Err(anyhow!(
            "--older-than is not supported with bucket deletion"
        ));
    }

    if !upload_id.is_empty() && older_than.is_some() {
        return Err(anyhow!("--older-than is not supported with --abort"));
    }

    Ok(Action::DeleteObject {
        key,
        upload_id,
        bucket,
        older_than,
        recursive,
        targets: Vec::new(),
        version_id,
        bypass_governance,
    })
}

fn dispatch_share(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    let key = required_key(hbk)?;
    let sub_m = subcommand_matches(matches, "share")?;
    let expire = sub_m.get_one::<usize>("expire").map_or_else(|| 0, |s| *s);

    Ok(Action::ShareObject { key, expire })
}

/// Parse an RFC 3339 date and normalize it to an explicit UTC instant ("…Z")
/// that S3 accepts.
fn parse_retain_until(date: &str) -> Result<String> {
    let timestamp = time::parse_rfc3339(date).with_context(|| {
        format!("invalid date {date:?}, expected RFC 3339 (e.g. 2027-01-01T00:00:00Z)")
    })?;
    Ok(time::rfc3339_seconds(timestamp))
}

/// Build the [`ObjectLock`] settings from the upload-time flags, validating
/// that retention `mode` and `retain-until` are supplied together and that the
/// date parses as RFC 3339. Returns `None` when no Object Lock flag is set.
fn build_object_lock(matches: &clap::ArgMatches) -> Result<Option<ObjectLock>> {
    let mode = matches.get_one::<String>("object-lock-mode");
    let retain_until = matches.get_one::<String>("retain-until");
    let legal_hold = matches.get_flag("legal-hold");

    let retention = match (mode, retain_until) {
        (Some(mode), Some(date)) => {
            let mode: ObjectLockMode = mode.parse()?;
            Some((mode, parse_retain_until(date)?))
        }
        (None, None) => None,
        _ => {
            return Err(anyhow!(
                "{} and {} must be used together",
                "--object-lock-mode".yellow(),
                "--retain-until".yellow(),
            ));
        }
    };

    if retention.is_none() && !legal_hold {
        return Ok(None);
    }

    Ok(Some(ObjectLock {
        retention,
        legal_hold: if legal_hold { Some(true) } else { None },
    }))
}

fn dispatch_object_lock(hbk: &S3Location, matches: &clap::ArgMatches) -> Result<Action> {
    let (verb, sub) = matches
        .subcommand_matches("object-lock")
        .and_then(clap::ArgMatches::subcommand)
        .ok_or_else(|| anyhow!("object-lock requires a 'get' or 'set' subcommand"))?;

    match verb {
        "get" => {
            let version_id = sub.get_one::<String>("version-id").cloned();
            if hbk.key.is_none() && version_id.is_some() {
                return Err(anyhow!(
                    "--version-id applies to an object target (host/bucket/key), not a bucket"
                ));
            }
            Ok(Action::ObjectLockGet {
                key: hbk.key.clone(),
                version_id,
                json: sub.get_flag("json"),
            })
        }
        "set" => dispatch_object_lock_set(hbk, sub),
        other => Err(anyhow!("unknown object-lock subcommand: {other}")),
    }
}

fn dispatch_object_lock_set(hbk: &S3Location, sub: &clap::ArgMatches) -> Result<Action> {
    let mode = sub
        .get_one::<String>("mode")
        .map(|m| m.parse::<ObjectLockMode>())
        .transpose()?;
    let days = sub.get_one::<u32>("days").copied();
    let years = sub.get_one::<u32>("years").copied();
    let retain_until = sub.get_one::<String>("retain-until");
    let legal_hold = sub.get_one::<String>("legal-hold").map(|s| s == "on");
    let version_id = sub.get_one::<String>("version-id").cloned();
    let bypass_governance = sub.get_flag("bypass-governance");

    match &hbk.key {
        // Bucket-level default retention.
        None => {
            if retain_until.is_some()
                || legal_hold.is_some()
                || version_id.is_some()
                || bypass_governance
            {
                return Err(anyhow!(
                    "--retain-until/--legal-hold/--version-id/--bypass-governance apply to an object target (host/bucket/key), not a bucket"
                ));
            }
            let mode = mode
                .ok_or_else(|| anyhow!("--mode is required to set a bucket default retention"))?;
            if days.is_some() == years.is_some() {
                return Err(anyhow!(
                    "bucket default retention requires exactly one of --days or --years"
                ));
            }
            Ok(Action::ObjectLockSet(ObjectLockSetTarget::BucketDefault {
                mode,
                days,
                years,
            }))
        }
        // Per-object retention and/or legal hold.
        Some(key) => {
            if days.is_some() || years.is_some() {
                return Err(anyhow!(
                    "--days/--years apply to a bucket target; use --retain-until for an object"
                ));
            }
            let retention = match (mode, retain_until) {
                (Some(mode), Some(date)) => Some((mode, parse_retain_until(date)?)),
                (None, None) => None,
                _ => {
                    return Err(anyhow!(
                        "--mode and --retain-until must be used together for an object"
                    ));
                }
            };
            if retention.is_none() && legal_hold.is_none() {
                return Err(anyhow!(
                    "nothing to set: provide --mode with --retain-until and/or --legal-hold"
                ));
            }
            // Only PutObjectRetention accepts the bypass header; a legal hold
            // change would silently drop it.
            if bypass_governance && retention.is_none() {
                return Err(anyhow!(
                    "--bypass-governance only applies when setting object retention (--mode with --retain-until)"
                ));
            }
            Ok(Action::ObjectLockSet(ObjectLockSetTarget::Object {
                key: key.clone(),
                retention,
                legal_hold,
                version_id,
                bypass_governance,
            }))
        }
    }
}

fn dispatch_put(
    hbk: &S3Location,
    buf_size: usize,
    s3m_dir: &Path,
    matches: &clap::ArgMatches,
    global_args: &mut GlobalArgs,
) -> Result<Action> {
    let mut src: Option<String> = None;
    let args: Vec<&str> = matches
        .get_many::<String>("arguments")
        .unwrap_or_default()
        .map(String::as_str)
        .collect();

    if args.len() == 2
        && let Some(arg) = args.first()
    {
        src = Some((*arg).to_string());

        if !Path::new(arg).exists() {
            return Err(anyhow!("Source file does not exist: {}", arg.red()));
        }
    }

    log::info!(
        "Arguments: {:?}, Source file: {:?}",
        args,
        src.as_deref().unwrap_or(""),
    );

    let key = match required_key(hbk) {
        Ok(key) => key,
        Err(error) => {
            if let Some(src) = &src {
                src.clone()
            } else {
                return Err(error);
            }
        }
    };

    log::info!("Key: {key}");

    let acl = matches.get_one("acl").cloned();
    let meta = matches
        .get_one::<String>("meta")
        .map(|meta_str| parse_metadata(meta_str))
        .transpose()?;

    if !global_args.compress {
        global_args.compress = matches.get_one("compress").copied().unwrap_or(false);
    }

    if let Some(object_lock) = build_object_lock(matches)? {
        global_args.object_lock = Some(object_lock);
    }

    let pipe = matches.get_one("pipe").copied().unwrap_or(false);
    if src.is_none() && !pipe {
        return Err(anyhow!(
            "Source file missing. Expected: {} {} {}\nFor more information try {}",
            "<source file>".red(),
            "<s3 provider>/<bucket>/<file name>".cyan(),
            "[OPTIONS]".yellow(),
            "--help".green()
        ));
    }

    Ok(Action::PutObject {
        acl,
        meta,
        buf_size,
        file: src,
        host: hbk.host.clone(),
        s3m_dir: s3m_dir.to_path_buf(),
        key,
        pipe,
        quiet: matches.get_one("quiet").copied().unwrap_or(false),
        tmp_dir: matches
            .get_one::<PathBuf>("tmp-dir")
            .cloned()
            .unwrap_or_else(std::env::temp_dir),
        checksum_algorithm: matches.get_one("checksum").cloned(),
        number: matches.get_one::<u8>("number").copied().unwrap_or(1),
    })
}

// return Action based on the command or subcommand
pub fn dispatch(
    hbk: &S3Location,
    buf_size: usize,
    s3m_dir: &Path,
    matches: &clap::ArgMatches,
    global_args: &mut GlobalArgs,
) -> Result<Action> {
    match matches.subcommand_name() {
        Some("acl") => dispatch_acl(hbk, matches),
        Some("get") => dispatch_get(hbk, matches),
        Some("du") => dispatch_du(hbk, matches),
        Some("ls") => dispatch_ls(hbk, matches),
        Some("monitor") => dispatch_monitor(hbk, matches),
        Some("cb") => dispatch_create_bucket(matches),
        Some("rm") => dispatch_delete(hbk, matches),
        Some("share") => dispatch_share(hbk, matches),
        Some("object-lock") => dispatch_object_lock(hbk, matches),
        _ => dispatch_put(hbk, buf_size, s3m_dir, matches, global_args),
    }
}

/// # Errors
/// Will return an error if delete arguments are invalid or can not be resolved to hosts
pub fn finalize_action(
    action: Action,
    matches: &clap::ArgMatches,
    config: &Config,
    config_path: &Path,
) -> Result<Action> {
    let action = finalize_monitor_action(action, config)?;
    finalize_delete_action(action, matches, config, config_path)
}

fn finalize_monitor_action(action: Action, config: &Config) -> Result<Action> {
    match action {
        Action::Monitor {
            host,
            checks: _,
            format,
            exit_on_check_failure,
            number,
        } => {
            let host_config = config
                .get_host(&host)
                .with_context(|| format!("Could not find host: \"{host}\""))?;
            let checks = prepare_checks(&host, host_config)?;

            Ok(Action::Monitor {
                host,
                checks,
                format,
                exit_on_check_failure,
                number,
            })
        }
        other => Ok(other),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_delete_action(
    bucket: bool,
    key: String,
    older_than: Option<AgeFilter>,
    recursive: bool,
    upload_id: String,
    targets: Vec<DeleteGroup>,
    version_id: Option<String>,
    bypass_governance: bool,
) -> Action {
    Action::DeleteObject {
        bucket,
        key,
        older_than,
        recursive,
        targets,
        upload_id,
        version_id,
        bypass_governance,
    }
}

/// A version id names a version of one object: with more targets it
/// would be dropped, and their current objects deleted instead. An empty
/// one names nothing.
fn check_version_id(version_id: Option<&str>, targets: usize) -> Result<()> {
    if version_id == Some("") {
        return Err(anyhow!("--version-id cannot be empty"));
    }
    if version_id.is_some() && targets != 1 {
        return Err(anyhow!("--version-id expects exactly one object target"));
    }
    Ok(())
}

fn finalize_delete_action(
    action: Action,
    matches: &clap::ArgMatches,
    config: &Config,
    config_path: &Path,
) -> Result<Action> {
    let Action::DeleteObject {
        bucket,
        key,
        older_than,
        recursive,
        targets: _,
        upload_id,
        version_id,
        bypass_governance,
    } = action
    else {
        return Ok(action);
    };

    if matches.subcommand_name() != Some("rm") {
        return Ok(build_delete_action(
            bucket,
            key,
            older_than,
            recursive,
            upload_id,
            Vec::new(),
            version_id,
            bypass_governance,
        ));
    }

    let sub_m = matches
        .subcommand_matches("rm")
        .context("Subcommand arguments missing")?;
    let args: Vec<&str> = sub_m
        .get_many::<String>("arguments")
        .unwrap_or_default()
        .map(String::as_str)
        .collect();

    if bucket {
        if args.len() != 1 {
            return Err(anyhow!("Bucket deletion expects exactly one bucket target"));
        }

        return Ok(build_delete_action(
            bucket,
            key,
            older_than,
            recursive,
            upload_id,
            Vec::new(),
            version_id,
            bypass_governance,
        ));
    }

    if !upload_id.is_empty() {
        if args.len() != 1 {
            return Err(anyhow!(
                "Abort multipart upload expects exactly one object target"
            ));
        }

        return Ok(build_delete_action(
            bucket,
            key,
            older_than,
            recursive,
            upload_id,
            Vec::new(),
            version_id,
            bypass_governance,
        ));
    }

    check_version_id(version_id.as_deref(), args.len())?;

    if older_than.is_some() || recursive {
        if args.len() != 1 {
            return Err(anyhow!(
                "--older-than and --recursive expect exactly one bucket or prefix target"
            ));
        }

        return Ok(build_delete_action(
            bucket,
            key,
            older_than,
            recursive,
            upload_id,
            Vec::new(),
            version_id,
            bypass_governance,
        ));
    }

    let no_sign_request = matches
        .get_one::<bool>("no-sign-request")
        .copied()
        .unwrap_or(false);

    Ok(build_delete_action(
        bucket,
        key,
        older_than,
        recursive,
        upload_id,
        build_delete_groups(&args, config, config_path, no_sign_request)?,
        version_id,
        bypass_governance,
    ))
}

fn build_delete_groups(
    args: &[&str],
    config: &Config,
    config_path: &Path,
    no_sign_request: bool,
) -> Result<Vec<DeleteGroup>> {
    let mut groups: BTreeMap<(String, String), DeleteGroup> = BTreeMap::new();

    for arg in args {
        let location = parse_location(arg, false, false)?;
        let bucket = location.bucket.clone().ok_or_else(|| {
            anyhow!(
                "Bucket name missing, expected format: <s3 provider>/<bucket name>/<object key>"
            )
        })?;
        let key = location.key.clone().ok_or_else(|| {
            anyhow!("Object target missing key: {arg}. Expected <s3 provider>/<bucket>/<key>")
        })?;

        let group_key = (location.host.clone(), bucket.clone());

        if let Some(group) = groups.get_mut(&group_key) {
            group.objects.push(ObjectIdentifier {
                key,
                version_id: None,
            });
            continue;
        }

        let host = get_host(config, config_path, &location)?;
        let region = host.get_region()?;
        let credentials = host.credentials(&location.host, no_sign_request)?;

        groups.insert(
            group_key,
            DeleteGroup {
                objects: vec![ObjectIdentifier {
                    key,
                    version_id: None,
                }],
                s3: S3::new(&credentials, &region, Some(bucket), no_sign_request),
            },
        );
    }

    Ok(groups.into_values().collect())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::cli::{
        actions::Action,
        commands::{cmd_acl, cmd_cb, cmd_du, cmd_get, cmd_ls, cmd_monitor, cmd_rm, cmd_share, new},
        config::Config,
        globals::GlobalArgs,
        s3_location::host_bucket_key,
        start::get_host,
    };
    use clap::Command;
    use std::fs::File;
    use std::io::Write;
    use tempfile::Builder;

    const CONF: &str = r"---
hosts:
  s3:
    region: us-east-1
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket
    buckets:
      monitor-bucket:
        - prefix: logs/
  s3alt:
    endpoint: alt.example.test
    access_key: ALT
    secret_key: ZZZ";

    fn write_config_file() -> (tempfile::TempDir, PathBuf, Config) {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();
        let parsed = Config::new(config_path.clone()).unwrap();

        (tmp_dir, config_path, parsed)
    }

    #[test]
    fn test_dispatch_bad_bucket() {
        let cmd = Command::new("test").subcommand(cmd_acl::command());

        let matches = cmd.try_get_matches_from(vec!["test", "acl", "s3/b/key"]);
        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_err());

        let err = s3_location.unwrap_err().to_string();

        assert!(err.contains("Invalid bucket name"));
        assert!(err.contains("Must be 3-63"));
    }

    #[test]
    fn test_dispatch_acl() {
        let cmd = Command::new("test").subcommand(cmd_acl::command());

        let matches = cmd.try_get_matches_from(vec!["test", "acl", "s3/bucket/key"]);
        assert!(matches.is_ok());

        let mut globals = GlobalArgs::new();

        let matches = matches.unwrap();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();

        match action {
            Action::ACL { key, acl } => {
                assert_eq!(key, "key");
                assert_eq!(acl, None);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_acl_put() {
        let cmd = Command::new("test").subcommand(cmd_acl::command());

        let matches =
            cmd.try_get_matches_from(vec!["test", "acl", "-a", "private", "s3/bucket/key"]);
        assert!(matches.is_ok());

        let mut globals = GlobalArgs::new();

        let matches = matches.unwrap();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();

        match action {
            Action::ACL { key, acl } => {
                assert_eq!(key, "key");
                assert_eq!(acl, Some("private".to_string()));
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_get_1() {
        let cmd = Command::new("test").subcommand(cmd_get::command());
        let matches = cmd.try_get_matches_from(vec!["test", "get", "h/bucket/f"]);
        assert!(matches.is_ok());
        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::GetObject {
                key,
                metadata,
                dest,
                quiet,
                force,
                json,
                versions,
                version,
            } => {
                assert_eq!(key, "f");
                assert!(!metadata);
                assert_eq!(dest, None);
                assert!(!quiet);
                assert!(!force);
                assert!(!json);
                assert!(!versions);
                assert_eq!(version, None);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_get_2() {
        let cmd = Command::new("test").subcommand(cmd_get::command());
        let matches = cmd.try_get_matches_from(vec!["test", "get", "h/bucket/f", "tmp/file"]);
        assert!(matches.is_ok());
        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::GetObject {
                key,
                metadata,
                dest,
                quiet,
                force,
                json,
                versions,
                version,
            } => {
                assert_eq!(key, "f");
                assert!(!metadata);
                assert_eq!(dest, Some("tmp/file".to_string()));
                assert!(!quiet);
                assert!(!force);
                assert!(!json);
                assert!(!versions);
                assert_eq!(version, None);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_get_quiet_force() {
        let cmd = Command::new("test").subcommand(cmd_get::command());
        let matches = cmd.try_get_matches_from(vec!["test", "get", "h/bucket/key", "-q", "-f"]);
        assert!(matches.is_ok());
        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::GetObject {
                key,
                metadata,
                dest,
                quiet,
                force,
                json,
                versions,
                version,
            } => {
                assert_eq!(key, "key");
                assert!(!metadata);
                assert_eq!(dest, None);
                assert!(quiet);
                assert!(force);
                assert!(!json);
                assert!(!versions);
                assert_eq!(version, None);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_ls() {
        let cmd = Command::new("test").subcommand(cmd_ls::command());

        let matches = cmd.try_get_matches_from(vec!["test", "ls", "h/bucket/file"]);
        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::ListObjects {
                bucket,
                json,
                list_multipart_uploads,
                max_kub,
                older_than,
                prefix,
                start_after,
            } => {
                assert_eq!(bucket, Some("bucket".to_string()));
                assert!(!json);
                assert!(!list_multipart_uploads);
                assert_eq!(older_than, None);
                assert_eq!(prefix, Some("file".to_string()));
                assert_eq!(start_after, None);
                assert_eq!(max_kub, None);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_du_bucket() {
        let cmd = Command::new("test").subcommand(cmd_du::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "du", "s3/my-bucket"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::DiskUsage {
                group_by,
                json,
                prefix,
                target,
            } => {
                assert_eq!(group_by, None);
                assert!(!json);
                assert_eq!(prefix, None);
                assert_eq!(target, "s3/my-bucket");
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_du_prefix() {
        let cmd = Command::new("test").subcommand(cmd_du::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "du", "s3/my-bucket/backups/2026"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::DiskUsage {
                group_by,
                json,
                prefix,
                target,
            } => {
                assert_eq!(group_by, None);
                assert!(!json);
                assert_eq!(prefix.as_deref(), Some("backups/2026"));
                assert_eq!(target, "s3/my-bucket/backups/2026");
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_du_group_by_day() {
        let cmd = Command::new("test").subcommand(cmd_du::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "du", "s3/my-bucket", "--group-by", "day"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::DiskUsage {
                group_by,
                json,
                prefix,
                target,
            } => {
                assert_eq!(group_by, Some(DuGroupBy::Day));
                assert!(!json);
                assert_eq!(prefix, None);
                assert_eq!(target, "s3/my-bucket");
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_cb_1() {
        let cmd = Command::new("test").subcommand(cmd_cb::command());
        let matches = cmd.try_get_matches_from(vec!["test", "cb", "h/bucket/f"]);
        assert!(matches.is_ok());
        let matches = matches.unwrap();
        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::CreateBucket { acl, object_lock } => {
                assert_eq!(acl, "private");
                assert!(!object_lock);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_build_object_lock() {
        use clap::{Arg, ArgAction};

        fn cmd() -> Command {
            Command::new("t")
                .arg(
                    Arg::new("object-lock-mode")
                        .long("object-lock-mode")
                        .num_args(1),
                )
                .arg(Arg::new("retain-until").long("retain-until").num_args(1))
                .arg(
                    Arg::new("legal-hold")
                        .long("legal-hold")
                        .action(ArgAction::SetTrue),
                )
        }

        // nothing set
        let m = cmd().try_get_matches_from(["t"]).unwrap();
        assert!(build_object_lock(&m).unwrap().is_none());

        // retention is normalized to a trailing-Z UTC instant
        let m = cmd()
            .try_get_matches_from([
                "t",
                "--object-lock-mode",
                "COMPLIANCE",
                "--retain-until",
                "2027-01-01T00:00:00+00:00",
            ])
            .unwrap();
        let ol = build_object_lock(&m).unwrap().unwrap();
        assert_eq!(
            ol.retention.unwrap(),
            (
                ObjectLockMode::Compliance,
                "2027-01-01T00:00:00Z".to_string()
            )
        );
        assert_eq!(ol.legal_hold, None);

        // legal hold on its own
        let m = cmd().try_get_matches_from(["t", "--legal-hold"]).unwrap();
        let ol = build_object_lock(&m).unwrap().unwrap();
        assert_eq!(ol.legal_hold, Some(true));
        assert!(ol.retention.is_none());

        // mode without a date is rejected
        let m = cmd()
            .try_get_matches_from(["t", "--object-lock-mode", "GOVERNANCE"])
            .unwrap();
        assert!(build_object_lock(&m).is_err());

        // unparseable date is rejected
        let m = cmd()
            .try_get_matches_from([
                "t",
                "--object-lock-mode",
                "GOVERNANCE",
                "--retain-until",
                "not-a-date",
            ])
            .unwrap();
        assert!(build_object_lock(&m).is_err());
    }

    #[test]
    fn test_dispatch_object_lock_set_validation() {
        use crate::cli::{commands::cmd_object_lock, s3_location::S3Location};

        fn set_matches(args: &[&str]) -> clap::ArgMatches {
            let full = std::iter::once("object-lock")
                .chain(std::iter::once("set"))
                .chain(args.iter().copied())
                .collect::<Vec<_>>();
            let m = cmd_object_lock::command()
                .try_get_matches_from(full)
                .expect("parse object-lock set");
            m.subcommand_matches("set").expect("set matches").clone()
        }

        let bucket = S3Location {
            host: "h".to_string(),
            bucket: Some("b".to_string()),
            key: None,
        };
        let object = S3Location {
            host: "h".to_string(),
            bucket: Some("b".to_string()),
            key: Some("k".to_string()),
        };

        // Bucket default: requires exactly one of --days/--years.
        assert!(
            dispatch_object_lock_set(
                &bucket,
                &set_matches(&["b", "--mode", "GOVERNANCE", "--days", "1"])
            )
            .is_ok()
        );
        assert!(
            dispatch_object_lock_set(&bucket, &set_matches(&["b", "--mode", "GOVERNANCE"]))
                .is_err(),
            "bucket default needs a duration"
        );
        // Object-only flags on a bucket target are rejected.
        assert!(
            dispatch_object_lock_set(
                &bucket,
                &set_matches(&["b", "--retain-until", "2099-01-01T00:00:00Z"])
            )
            .is_err()
        );

        // Object: --mode + --retain-until together; --days rejected.
        assert!(
            dispatch_object_lock_set(
                &object,
                &set_matches(&[
                    "b/k",
                    "--mode",
                    "GOVERNANCE",
                    "--retain-until",
                    "2099-01-01T00:00:00Z"
                ])
            )
            .is_ok()
        );
        assert!(
            dispatch_object_lock_set(&object, &set_matches(&["b/k", "--mode", "GOVERNANCE"]))
                .is_err(),
            "object retention needs a date"
        );
        assert!(
            dispatch_object_lock_set(&object, &set_matches(&["b/k", "--days", "1"])).is_err(),
            "--days is a bucket flag"
        );
        // Legal hold alone on an object is valid.
        assert!(
            dispatch_object_lock_set(&object, &set_matches(&["b/k", "--legal-hold", "on"])).is_ok()
        );
    }

    #[test]
    fn test_dispatch_cb_object_lock() {
        let cmd = Command::new("test").subcommand(cmd_cb::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "cb", "h/bucket", "--object-lock"])
            .unwrap();
        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::CreateBucket { acl, object_lock } => {
                assert_eq!(acl, "private");
                assert!(object_lock);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_cb_2() {
        let cmd = Command::new("test").subcommand(cmd_cb::command());
        let matches = cmd.try_get_matches_from(vec!["test", "cb", "h"]);
        assert!(matches.is_ok());
        let matches = matches.unwrap();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_err());

        let err = s3_location.unwrap_err().to_string();

        println!("{err}");

        assert!(err.contains("Bucket name missing"));
    }

    #[test]
    fn test_dispatch_rm_key() {
        let cmd = Command::new("test").subcommand(cmd_rm::command());
        let matches = cmd.try_get_matches_from(vec!["test", "rm", "h/bucket/key"]);

        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::DeleteObject {
                key,
                upload_id,
                bucket,
                older_than,
                recursive,
                targets,
                ..
            } => {
                assert_eq!(key, "key");
                assert_eq!(upload_id, "");
                assert!(!bucket);
                assert_eq!(older_than, None);
                assert!(!recursive);
                assert!(targets.is_empty());
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_rm_bucket() {
        let cmd = Command::new("test").subcommand(cmd_rm::command());
        let matches = cmd.try_get_matches_from(vec!["test", "rm", "-b", "h/bucket"]);
        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::DeleteObject {
                key,
                upload_id,
                bucket,
                older_than,
                recursive,
                targets,
                ..
            } => {
                assert_eq!(key, "");
                assert_eq!(upload_id, "");
                assert!(bucket);
                assert_eq!(older_than, None);
                assert!(!recursive);
                assert!(targets.is_empty());
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_rm_bucket_recursive() {
        let cmd = Command::new("test").subcommand(cmd_rm::command());
        let matches = cmd.try_get_matches_from(vec!["test", "rm", "-b", "--recursive", "h/bucket"]);
        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::DeleteObject {
                key,
                upload_id,
                bucket,
                older_than,
                recursive,
                targets,
                ..
            } => {
                assert_eq!(key, "");
                assert_eq!(upload_id, "");
                assert!(bucket);
                assert_eq!(older_than, None);
                assert!(recursive);
                assert!(targets.is_empty());
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    fn dispatch_rm(args: &[&str]) -> Result<Action> {
        let (tmp_dir, config_path, config) = write_config_file();
        let filepath = config_path.as_os_str().to_str().unwrap();
        let mut full_args = vec!["test", "--config", filepath, "rm"];
        full_args.extend_from_slice(args);
        let matches = new(tmp_dir.path()).try_get_matches_from(full_args).unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();
        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals)?;
        finalize_action(action, &matches, &config, &config_path)
    }

    #[test]
    fn test_dispatch_rm_prefix_recursive_preserves_trailing_slash() {
        let action = dispatch_rm(&["s3/bucket/integration/18/", "--recursive"]).unwrap();
        match action {
            Action::DeleteObject {
                key,
                bucket,
                recursive,
                targets,
                older_than,
                ..
            } => {
                assert_eq!(key, "integration/18/");
                assert!(!bucket);
                assert!(recursive);
                assert!(targets.is_empty());
                assert_eq!(older_than, None);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_rm_prefix_without_recursive_is_exact_key() {
        let action = dispatch_rm(&["s3/bucket/integration/18/"]).unwrap();
        match action {
            Action::DeleteObject {
                key,
                bucket,
                recursive,
                targets,
                ..
            } => {
                assert_eq!(key, "integration/18/");
                assert!(!bucket);
                assert!(!recursive);
                assert_eq!(targets.len(), 1);
                assert_eq!(
                    targets.first().unwrap().objects.first().unwrap().key,
                    "integration/18/"
                );
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_rm_recursive_rejects_empty_prefix() {
        for target in ["s3/bucket", "s3/bucket/"] {
            let err = dispatch_rm(&[target, "--recursive"])
                .unwrap_err()
                .to_string();
            assert!(err.contains("non-empty object prefix"), "{target}: {err}");
        }
    }

    #[test]
    fn test_dispatch_rm_bucket_rejects_prefix_target() {
        for args in [
            // Literal key with trailing slash
            vec!["-b", "--recursive", "s3/bucket/integration/18/"],
            vec!["-b", "s3/bucket/integration/18/", "--bypass-governance"],
            vec!["-b", "s3/bucket/integration/18/"],
            // Single object file key (no trailing slash)
            vec!["-b", "s3/bucket/file.txt"],
            vec!["--bucket", "s3/bucket/file.txt"],
            vec!["-b", "--recursive", "s3/bucket/file.txt"],
            vec!["-b", "-r", "s3/bucket/file.txt"],
            // Deeply nested key
            vec!["-b", "s3/bucket/deep/nested/path/to/object.dat"],
            vec![
                "-b",
                "--recursive",
                "s3/bucket/deep/nested/path/to/object.dat",
            ],
            // Flag positioned after target
            vec!["s3/bucket/file.txt", "-b"],
            vec!["s3/bucket/file.txt", "--bucket"],
            vec!["s3/bucket/integration/18/", "-r", "-b"],
            vec!["s3/bucket/integration/18/", "--recursive", "--bucket"],
        ] {
            let err = dispatch_rm(&args).unwrap_err().to_string();
            assert!(
                err.contains("cannot be combined with an object key"),
                "{args:?}: expected rejection message, got: {err}"
            );
        }
    }

    #[test]
    fn test_dispatch_rm_bucket_multi_target_safety() {
        for args in [
            vec!["-b", "s3/bucket", "s3/bucket/key"],
            vec!["-b", "-r", "s3/bucket", "s3/bucket/key"],
            vec!["-b", "s3/bucket", "s3/bucket-other"],
        ] {
            let err = dispatch_rm(&args).unwrap_err().to_string();
            assert!(
                err.contains("Bucket deletion expects exactly one bucket target"),
                "{args:?}: expected one bucket target rejection, got: {err}"
            );
        }

        for args in [
            vec!["-b", "s3/bucket/key", "s3/bucket"],
            vec!["-b", "-r", "s3/bucket/key", "s3/bucket"],
        ] {
            let err = dispatch_rm(&args).unwrap_err().to_string();
            assert!(
                err.contains("cannot be combined with an object key"),
                "{args:?}: expected cannot be combined rejection, got: {err}"
            );
        }
    }

    #[test]
    fn test_dispatch_rm_recursive_rejects_multiple_targets() {
        let err = dispatch_rm(&["s3/bucket/a/", "s3/bucket/b/", "--recursive"])
            .unwrap_err()
            .to_string();
        assert!(err.contains("exactly one prefix target"), "{err}");
    }

    #[test]
    fn test_finalize_action_single_object_builds_single_group() {
        let (tmp_dir, config_path, config) = write_config_file();
        let filepath = config_path.as_os_str().to_str().unwrap();
        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec!["test", "--config", filepath, "rm", "s3/bucket/key"])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        let action = finalize_action(action, &matches, &config, &config_path).unwrap();

        match action {
            Action::DeleteObject {
                key,
                upload_id,
                bucket,
                older_than,
                recursive,
                targets,
                ..
            } => {
                let target = targets.first().unwrap();
                let object = target.objects.first().unwrap();
                assert_eq!(key, "key");
                assert_eq!(upload_id, "");
                assert!(!bucket);
                assert_eq!(older_than, None);
                assert!(!recursive);
                assert_eq!(targets.len(), 1);
                assert_eq!(target.objects.len(), 1);
                assert_eq!(object.key, "key");
                assert!(target.s3.endpoint().unwrap().as_str().contains("/bucket"));
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_finalize_action_groups_multiple_objects_by_bucket() {
        let (tmp_dir, config_path, config) = write_config_file();
        let filepath = config_path.as_os_str().to_str().unwrap();
        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "test",
                "--config",
                filepath,
                "rm",
                "s3/bucket-a/a.txt",
                "s3/bucket-a/b.txt",
                "s3alt/bucket-b/c.txt",
            ])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        let action = finalize_action(action, &matches, &config, &config_path).unwrap();

        match action {
            Action::DeleteObject { targets, .. } => {
                let first = targets.first().unwrap();
                let second = targets.get(1).unwrap();
                let first_object = first.objects.first().unwrap();
                let second_object = first.objects.get(1).unwrap();
                let third_object = second.objects.first().unwrap();
                assert_eq!(targets.len(), 2);
                assert_eq!(first.objects.len(), 2);
                assert_eq!(second.objects.len(), 1);
                assert_eq!(first_object.key, "a.txt");
                assert_eq!(second_object.key, "b.txt");
                assert_eq!(third_object.key, "c.txt");
                assert!(first.s3.endpoint().unwrap().as_str().contains("/bucket-a"));
                assert!(second.s3.endpoint().unwrap().as_str().contains("/bucket-b"));
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_ls_older_than_from_prefix_target() {
        let cmd = Command::new("test").subcommand(cmd_ls::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "ls", "h/bucket/logs/", "--older-than", "30d"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();
        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();

        match action {
            Action::ListObjects {
                bucket,
                older_than,
                prefix,
                ..
            } => {
                assert_eq!(bucket.as_deref(), Some("bucket"));
                assert_eq!(prefix.as_deref(), Some("logs/"));
                assert_eq!(
                    older_than.map(crate::cli::age_filter::AgeFilter::duration),
                    Some(jiff::SignedDuration::from_hours(30 * 24))
                );
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_ls_rejects_duplicate_prefix_sources() {
        let cmd = Command::new("test").subcommand(cmd_ls::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "ls", "h/bucket/logs/", "--prefix", "alt/"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();
        let err = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals)
            .unwrap_err()
            .to_string();

        assert!(err.contains("Prefix provided twice"));
    }

    #[test]
    fn test_dispatch_ls_rejects_older_than_without_bucket() {
        let cmd = Command::new("test").subcommand(cmd_ls::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "ls", "h", "--older-than", "30d"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();
        let err = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals)
            .unwrap_err()
            .to_string();

        assert!(err.contains("--older-than requires a bucket or prefix target"));
    }

    #[test]
    fn test_dispatch_rm_older_than_bucket_root() {
        let cmd = Command::new("test").subcommand(cmd_rm::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "rm", "h/bucket", "--older-than", "90d"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();
        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();

        match action {
            Action::DeleteObject {
                key,
                older_than,
                bucket,
                ..
            } => {
                assert_eq!(key, "");
                assert!(!bucket);
                assert_eq!(
                    older_than.map(crate::cli::age_filter::AgeFilter::duration),
                    Some(jiff::SignedDuration::from_hours(90 * 24))
                );
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_rm_older_than_prefix() {
        let cmd = Command::new("test").subcommand(cmd_rm::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "rm", "h/bucket/logs/", "--older-than", "12h"])
            .unwrap();

        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();
        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();

        match action {
            Action::DeleteObject {
                key,
                older_than,
                bucket,
                ..
            } => {
                assert_eq!(key, "logs/");
                assert!(!bucket);
                assert_eq!(
                    older_than.map(crate::cli::age_filter::AgeFilter::duration),
                    Some(jiff::SignedDuration::from_hours(12))
                );
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_finalize_action_keeps_older_than_runtime_listing_path() {
        let (tmp_dir, config_path, config) = write_config_file();
        let filepath = config_path.as_os_str().to_str().unwrap();
        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "test",
                "--config",
                filepath,
                "rm",
                "s3/bucket/logs/",
                "--older-than",
                "30d",
            ])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        let action = finalize_action(action, &matches, &config, &config_path).unwrap();

        match action {
            Action::DeleteObject {
                key,
                older_than,
                targets,
                ..
            } => {
                assert_eq!(key, "logs/");
                assert!(targets.is_empty());
                assert_eq!(
                    older_than.map(crate::cli::age_filter::AgeFilter::duration),
                    Some(jiff::SignedDuration::from_hours(30 * 24))
                );
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_finalize_action_rejects_multiple_older_than_targets() {
        let (tmp_dir, config_path, _config) = write_config_file();
        let filepath = config_path.as_os_str().to_str().unwrap();
        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "test",
                "--config",
                filepath,
                "rm",
                "s3/bucket-a/logs/",
                "s3/bucket-b/logs/",
                "--older-than",
                "30d",
            ])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals)
            .unwrap_err()
            .to_string();
        assert!(action.contains("--older-than expects exactly one bucket or prefix target"));
    }

    #[test]
    fn test_finalize_action_rejects_bucket_and_object_mix() {
        let (tmp_dir, config_path, config) = write_config_file();
        let filepath = config_path.as_os_str().to_str().unwrap();
        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "test",
                "--config",
                filepath,
                "rm",
                "s3/bucket-a/a.txt",
                "s3/bucket-b",
            ])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        let err = finalize_action(action, &matches, &config, &config_path)
            .unwrap_err()
            .to_string();

        assert!(err.contains("Object target missing key"));
    }

    #[test]
    fn test_dispatch_share() {
        let cmd = Command::new("test").subcommand(cmd_share::command());
        let matches = cmd.try_get_matches_from(vec!["test", "share", "h/bucket/share_file"]);
        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut GlobalArgs::new(),
        )
        .unwrap();
        match action {
            Action::ShareObject { key, expire } => {
                assert_eq!(key, "share_file");
                assert_eq!(expire, 43200);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_default_put_1() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd.try_get_matches_from(vec![
            "test",
            "--config",
            filepath,
            filepath,
            "s3/bucket/key",
        ]);

        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches).unwrap();

        // assert!(s3_location.is_ok());

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::PutObject {
                acl,
                meta,
                buf_size,
                file,
                host,
                s3m_dir,
                key,
                pipe,
                quiet,
                tmp_dir,
                checksum_algorithm,
                number,
            } => {
                assert_eq!(acl, None);
                assert_eq!(meta, None);
                assert_eq!(buf_size, 0);
                assert_eq!(file, Some(filepath.to_string()));
                assert_eq!(host, "s3");
                assert_eq!(s3m_dir, PathBuf::new());
                assert_eq!(key, "key");
                assert!(!pipe);
                assert!(!quiet);
                assert_eq!(tmp_dir, std::env::temp_dir());
                assert_eq!(checksum_algorithm, None);
                assert_eq!(
                    number,
                    u8::try_from(crate::s3::tools::default_concurrency()).unwrap_or(u8::MAX)
                );
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_default_put_2() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches =
            cmd.try_get_matches_from(vec!["test", "--config", filepath, "foo", "s3/bucket/key"]);

        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals);
        assert!(action.is_err());

        let err = action.unwrap_err().to_string();
        assert!(err.contains("Source file does not exist"));
    }

    #[test]
    fn test_dispatch_default_put_3() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches =
            cmd.try_get_matches_from(vec!["test", "--config", filepath, filepath, "s3/bucket/"]);

        assert!(matches.is_ok());

        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::PutObject {
                acl,
                meta,
                buf_size,
                file,
                host,
                s3m_dir,
                key,
                pipe,
                quiet,
                tmp_dir,
                checksum_algorithm,
                number,
            } => {
                assert_eq!(acl, None);
                assert_eq!(meta, None);
                assert_eq!(buf_size, 0);
                assert_eq!(file, Some(filepath.to_string()));
                assert_eq!(host, "s3");
                assert_eq!(s3m_dir, PathBuf::new());
                assert_eq!(key, filepath.to_string());
                assert!(!pipe);
                assert!(!quiet);
                assert_eq!(tmp_dir, std::env::temp_dir());
                assert_eq!(checksum_algorithm, None);
                assert_eq!(
                    number,
                    u8::try_from(crate::s3::tools::default_concurrency()).unwrap_or(u8::MAX)
                );
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_default_put_acl() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();
        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd.try_get_matches_from(vec![
            "test",
            "--config",
            filepath,
            filepath,
            "s3/bucket/key",
            "--acl",
            "public-read",
            "--number",
            "32",
        ]);

        assert!(matches.is_ok());
        let matches = matches.unwrap();
        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches).unwrap();

        let config = Config::new(config_path.clone()).unwrap();

        let host = get_host(&config, &config_path, &s3_location);
        assert!(host.is_ok());

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::PutObject {
                acl,
                meta,
                buf_size,
                file,
                host,
                s3m_dir,
                key,
                pipe,
                quiet,
                tmp_dir,
                checksum_algorithm,
                number,
            } => {
                assert_eq!(acl, Some("public-read".to_string()));
                assert_eq!(meta, None);
                assert_eq!(buf_size, 0);
                assert_eq!(file, Some(filepath.to_string()));
                assert_eq!(host, "s3");
                assert_eq!(s3m_dir, PathBuf::new());
                assert_eq!(key, "key");
                assert!(!pipe);
                assert!(!quiet);
                assert_eq!(tmp_dir, std::env::temp_dir());
                assert_eq!(checksum_algorithm, None);
                assert_eq!(number, 32);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_default_put_meta() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();
        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd.try_get_matches_from(vec![
            "test",
            "--config",
            filepath,
            filepath,
            "s3/bucket/f",
            "--meta",
            "key1=val1;key2=val2",
            "--checksum",
            "sha256",
            "-n",
            "4",
        ]);
        assert!(matches.is_ok());

        let matches = matches.unwrap();
        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches).unwrap();

        let config = Config::new(config_path.clone()).unwrap();

        let host = get_host(&config, &config_path, &s3_location);
        assert!(host.is_ok());

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::PutObject {
                acl,
                meta,
                buf_size,
                file,
                host,
                s3m_dir,
                key,
                pipe,
                quiet,
                tmp_dir,
                checksum_algorithm,
                number,
            } => {
                assert_eq!(acl, None);
                assert_eq!(
                    meta,
                    Some(
                        [
                            ("x-amz-meta-key1".to_string(), "val1".to_string()),
                            ("x-amz-meta-key2".to_string(), "val2".to_string())
                        ]
                        .iter()
                        .cloned()
                        .collect()
                    )
                );
                assert_eq!(buf_size, 0);
                assert_eq!(file, Some(filepath.to_string()));
                assert_eq!(host, "s3");
                assert_eq!(s3m_dir, PathBuf::new());
                assert_eq!(key, "f");
                assert!(!pipe);
                assert!(!quiet);
                assert_eq!(tmp_dir, std::env::temp_dir());
                assert_eq!(checksum_algorithm, Some("sha256".to_string()));
                assert_eq!(number, 4);
                assert!(!globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_put_x() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();
        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd.try_get_matches_from(vec![
            "test",
            "--config",
            filepath,
            filepath,
            "s3/bucket/f",
            "-x",
        ]);
        assert!(matches.is_ok());
        let matches = matches.unwrap();

        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches).unwrap();

        let config = Config::new(config_path.clone()).unwrap();

        let host = get_host(&config, &config_path, &s3_location);
        assert!(host.is_ok());

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::PutObject {
                acl,
                meta,
                buf_size,
                file,
                host,
                s3m_dir,
                key,
                pipe,
                quiet,
                tmp_dir,
                checksum_algorithm,
                number,
            } => {
                assert_eq!(acl, None);
                assert_eq!(meta, None);
                assert_eq!(buf_size, 0);
                assert_eq!(file, Some(filepath.to_string()));
                assert_eq!(host, "s3");
                assert_eq!(s3m_dir, PathBuf::new());
                assert_eq!(key, "f");
                assert!(!pipe);
                assert!(!quiet);
                assert_eq!(tmp_dir, std::env::temp_dir());
                assert_eq!(checksum_algorithm, None);
                assert_eq!(
                    number,
                    u8::try_from(crate::s3::tools::default_concurrency()).unwrap_or(u8::MAX)
                );
                assert!(globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_dispatch_put_compress() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();
        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd.try_get_matches_from(vec![
            "test",
            "--config",
            filepath,
            filepath,
            "s3/bucket/f",
            "--compress",
        ]);
        assert!(matches.is_ok());
        let matches = matches.unwrap();
        let mut globals = GlobalArgs::new();

        let s3_location = host_bucket_key(&matches);

        assert!(s3_location.is_ok());

        let action = dispatch(
            &s3_location.unwrap(),
            0,
            Path::new(""),
            &matches,
            &mut globals,
        )
        .unwrap();
        match action {
            Action::PutObject {
                acl,
                meta,
                buf_size,
                file,
                host,
                s3m_dir,
                key,
                pipe,
                quiet,
                tmp_dir,
                checksum_algorithm,
                number,
            } => {
                assert_eq!(acl, None);
                assert_eq!(meta, None);
                assert_eq!(buf_size, 0);
                assert_eq!(file, Some(filepath.to_string()));
                assert_eq!(host, "s3");
                assert_eq!(s3m_dir, PathBuf::new());
                assert_eq!(key, "f");
                assert!(!pipe);
                assert!(!quiet);
                assert_eq!(tmp_dir, std::env::temp_dir());
                assert_eq!(checksum_algorithm, None);
                assert_eq!(
                    number,
                    u8::try_from(crate::s3::tools::default_concurrency()).unwrap_or(u8::MAX)
                );
                assert!(globals.compress);
            }
            _ => panic!("wrong action"),
        }
    }

    #[test]
    fn test_metadata_parsing_valid() {
        // Test the metadata parsing logic directly
        let meta_str = "key1=value1;key2=value2;key3=value3";
        let mut metadata = BTreeMap::new();

        for item in meta_str.split(';') {
            match item.split_once('=') {
                Some((key, val)) => {
                    metadata.insert(format!("x-amz-meta-{key}"), val.to_owned());
                }
                None => {
                    panic!("Should not reach here with valid input");
                }
            }
        }

        assert_eq!(metadata.len(), 3);
        assert_eq!(metadata.get("x-amz-meta-key1"), Some(&"value1".to_string()));
        assert_eq!(metadata.get("x-amz-meta-key2"), Some(&"value2".to_string()));
        assert_eq!(metadata.get("x-amz-meta-key3"), Some(&"value3".to_string()));
    }

    #[test]
    fn test_metadata_parsing_invalid() {
        // Test that invalid format is properly detected
        let meta_str = "key1=value1;invalid_without_equals;key3=value3";
        let mut has_error = false;

        for item in meta_str.split(';') {
            if item.split_once('=').is_none() {
                has_error = true;
                assert_eq!(item, "invalid_without_equals");
                break;
            }
        }

        assert!(has_error, "Should detect invalid metadata format");
    }

    #[test]
    fn test_metadata_parsing_empty() {
        // Test empty metadata string
        let meta_str = "";
        let mut metadata = BTreeMap::new();

        for item in meta_str.split(';').filter(|s| !s.is_empty()) {
            match item.split_once('=') {
                Some((key, val)) => {
                    metadata.insert(format!("x-amz-meta-{key}"), val.to_owned());
                }
                None => {
                    panic!("Should not have invalid entries");
                }
            }
        }

        assert_eq!(metadata.len(), 0);
    }

    #[test]
    fn test_dispatch_missing_source_file() {
        // Test that missing source file without pipe flag returns error
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yaml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let filepath = config_path.as_os_str().to_str().unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd.try_get_matches_from(vec!["test", "--config", filepath, "s3/bucket/key"]);

        assert!(matches.is_ok());

        let matches = matches.unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals);

        assert!(action.is_err());
        let err = action.unwrap_err().to_string();
        assert!(err.contains("Source file missing"));
    }

    #[test]
    fn test_dispatch_streams_defaults_to_list() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "s3m",
                "--config",
                config_path.to_str().unwrap(),
                "streams",
            ])
            .unwrap();

        let action = dispatch_streams(&matches, tmp_dir.path().to_path_buf(), config_path).unwrap();
        match action {
            Action::Streams {
                command: StreamCommand::List,
                ..
            } => {}
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn test_dispatch_streams_resume_uses_requested_number() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "s3m",
                "--config",
                config_path.to_str().unwrap(),
                "--number",
                "7",
                "streams",
                "resume",
                "stream-1",
            ])
            .unwrap();

        let action = dispatch_streams(&matches, tmp_dir.path().to_path_buf(), config_path).unwrap();
        match action {
            Action::Streams {
                command:
                    StreamCommand::Resume {
                        id,
                        no_sign_request: false,
                    },
                number,
                ..
            } => {
                assert_eq!(id, "stream-1");
                assert_eq!(number, 7);
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn test_dispatch_get_json_requires_metadata_or_versions() {
        let cmd = Command::new("test").subcommand(cmd_get::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "get", "h/bucket/key", "--json"])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let err = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals)
            .unwrap_err()
            .to_string();
        assert!(err.contains("--json is only supported"));
    }

    #[test]
    fn test_dispatch_ls_json() {
        let cmd = Command::new("test").subcommand(cmd_ls::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "ls", "s3/bucket/prefix", "--json"])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::ListObjects { json, .. } => assert!(json),
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn test_dispatch_du_json() {
        let cmd = Command::new("test").subcommand(cmd_du::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "du", "s3/my-bucket", "--json"])
            .unwrap();
        let mut globals = GlobalArgs::new();
        let s3_location = host_bucket_key(&matches).unwrap();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        match action {
            Action::DiskUsage { json, .. } => assert!(json),
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn test_dispatch_streams_json() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "s3m",
                "--config",
                config_path.to_str().unwrap(),
                "streams",
                "ls",
                "--json",
            ])
            .unwrap();

        let action = dispatch_streams(&matches, tmp_dir.path().to_path_buf(), config_path).unwrap();
        match action {
            Action::Streams { json, .. } => assert!(json),
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn test_dispatch_streams_resume_rejects_json() {
        let tmp_dir = Builder::new().prefix("test-s3m-").tempdir().unwrap();
        let config_path = tmp_dir.path().join("config.yml");
        let mut config = File::create(&config_path).unwrap();
        config.write_all(CONF.as_bytes()).unwrap();

        let cmd = new(tmp_dir.path());
        let matches = cmd
            .try_get_matches_from(vec![
                "s3m",
                "--config",
                config_path.to_str().unwrap(),
                "streams",
                "resume",
                "stream-1",
                "--json",
            ])
            .unwrap();

        let err = dispatch_streams(&matches, tmp_dir.path().to_path_buf(), config_path)
            .unwrap_err()
            .to_string();
        assert!(err.contains("--json is not supported"));
    }

    #[test]
    fn test_dispatch_monitor_defaults() {
        let (_tmp_dir, config_path, parsed) = write_config_file();
        let cmd = Command::new("test").subcommand(cmd_monitor::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "monitor", "s3"])
            .unwrap();
        let s3_location = host_bucket_key(&matches).unwrap();
        let mut globals = GlobalArgs::new();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        let action = finalize_action(action, &matches, &parsed, &config_path).unwrap();
        match action {
            Action::Monitor {
                host,
                checks,
                format,
                exit_on_check_failure,
                ..
            } => {
                assert_eq!(host, "s3");
                assert_eq!(checks.len(), 1);
                assert_eq!(format, MonitorOutputFormat::Prometheus);
                assert!(!exit_on_check_failure);
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn test_dispatch_monitor_influxdb_and_failure_flag() {
        let (_tmp_dir, config_path, parsed) = write_config_file();
        let cmd = new(std::path::Path::new("."));
        let matches = cmd
            .try_get_matches_from(vec![
                "s3m",
                "--config",
                config_path.to_str().unwrap(),
                "--no-sign-request",
                "monitor",
                "s3",
                "--format",
                "influxdb",
                "--exit-on-check-failure",
            ])
            .unwrap();
        let s3_location = host_bucket_key(&matches).unwrap();
        let mut globals = GlobalArgs::new();

        let action = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals).unwrap();
        let action = finalize_action(action, &matches, &parsed, &config_path).unwrap();
        match action {
            Action::Monitor {
                host,
                format,
                exit_on_check_failure,
                checks,
                ..
            } => {
                assert_eq!(host, "s3");
                assert_eq!(format, MonitorOutputFormat::Influxdb);
                assert!(exit_on_check_failure);
                assert_eq!(checks.len(), 1);
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn test_dispatch_monitor_rejects_bucket_target() {
        let (_tmp_dir, config_path, parsed) = write_config_file();
        let cmd = Command::new("test").subcommand(cmd_monitor::command());
        let matches = cmd
            .try_get_matches_from(vec!["test", "monitor", "s3/bucket"])
            .unwrap();
        let s3_location = host_bucket_key(&matches).unwrap();
        let mut globals = GlobalArgs::new();

        let err = dispatch(&s3_location, 0, Path::new(""), &matches, &mut globals)
            .and_then(|action| finalize_action(action, &matches, &parsed, &config_path))
            .unwrap_err()
            .to_string();
        assert!(err.contains("monitor expects a host name only"));
    }
}
