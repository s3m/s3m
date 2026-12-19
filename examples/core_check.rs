//! Checks of the `s3m-core` API against a real provider, run by `scripts/aws-check.sh`
//! and `scripts/r2-check.sh`.
//!
//! `core_check <aws|r2> <config.yml> <host> <bucket> <run-prefix>`
//!
//! It reads the same `config.yml` and host name as the scripts and writes only under
//! `<run-prefix>`, which has to be the `ci/<UTC stamp>-<run id>-<suffix>` the scripts
//! generate. It prints one line per check (`ok`, `note`, `skip`, `FAIL`) and exits
//! non-zero when a check failed. A line carries fixed text, an HTTP status, and an S3
//! error code only when it is one of the few the checks expect (`<other code>` for
//! anything else): never the message a provider writes, a checksum it answered, or an
//! error chain.
//!
//! On AWS the bucket's Object Lock configuration is read before the first write: a
//! COMPLIANCE default, or one longer than a day, refuses the run without writing
//! anything. Every version it creates carries its own GOVERNANCE retention of ten
//! minutes and is deleted by its version ID, and a legal hold is released as soon as
//! its own check is done. Held keys are named `hold-...`, which the calling script's
//! exit trap also releases. Before the first create the example lists its own keys and
//! refuses to write when any of them exists; after its cleanup it lists them again
//! (versions and delete markers, and open multipart uploads), deletes by version ID
//! and aborts what a lost answer left, and fails if anything remains. A data version
//! that no create of the run recorded fails the run too.
//!
//! Remaining window: a request already in flight when this process is killed can still
//! be committed after the calling script's exit trap has listed and cleaned the prefix,
//! and no listing can see a write that has not committed yet. Its version carries the
//! ten-minute GOVERNANCE retention, and a held one also its legal hold. The stale-prefix
//! sweep of the next run of the script is what removes it, the same as for the script's
//! own held object.

use anyhow::Result;
use jiff::{SignedDuration, Timestamp, Unit};
use s3m_core::{
    ObjectLock, ObjectLockMode, RequestOptions, S3,
    config::Config,
    s3::{
        Error as S3Error,
        actions::{
            AbortMultipartUpload, CompleteMultipartUpload, CreateMultipartUpload, DeleteObject,
            GetBucketVersioning, GetObjectLegalHold, GetObjectLockConfiguration,
            GetObjectRetention, HeadObject, ListMultipartUploads, ListObjectVersions,
            ListObjectsV2, Part, PutObjectLegalHold, PutObjectReader, UploadPartReader,
        },
        checksum::{Checksum, ChecksumAlgorithm},
        responses::{DefaultRetention, ObjectLockConfiguration, ObjectRetention, VersioningStatus},
        tools,
    },
};
use std::{
    collections::BTreeMap,
    io::{Cursor, Write},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

const USAGE: &str = "usage: core_check <aws|r2> <config.yml> <host> <bucket> <run-prefix>";

// Every create on AWS is locked for ten minutes from now: a run that stops early
// outlives it, and nothing it writes inherits the bucket's default retention.
const RETENTION_MINUTES: i64 = 10;

// The only keys this run writes, under the run prefix: the claim before the first
// create and the final inventory look at these and nothing else.
const KEYS: [&str; 6] = [
    "core-put.bin",
    "core-create.bin",
    "core-retention.bin",
    "hold-core-legal.bin",
    "hold-core-merge.bin",
    "core-parts.bin",
];

// The S3 error codes the checks expect. Any other code is printed as `<other code>`:
// a provider or an intermediary writes it, and it can hold a value that is not a code.
const EXPECTED_CODES: [&str; 7] = [
    "PreconditionFailed",
    "InvalidRequest",
    "NotImplemented",
    "ObjectLockConfigurationNotFoundError",
    "AccessDenied",
    "NoSuchKey",
    "NoSuchUpload",
];

// R2 answers this to an API operation or a feature it does not implement (#79, #80),
// which Cloudflare's compatibility page lists for GetBucketVersioning and
// GetObjectLockConfiguration, and for the full-object SHA-256 of a single PUT. It is
// the only refusal these checks take as a known limitation; any other answer fails the
// run with its status and code, so a run records what R2 really answers.
//
// <https://developers.cloudflare.com/r2/api/s3/api/>
fn r2_limitation(error: &S3Error) -> bool {
    error.status() == Some(501) && error.code() == Some("NotImplemented")
}

// R2's real answer to the bucket-level reads GetBucketVersioning and
// GetObjectLockConfiguration, seen in the first run against it (2026-12-19), is
// 403 AccessDenied, not 501: the API token of an R2 bucket cannot use them. Either
// refusal is taken as R2 not offering the call; anything else fails the run.
fn r2_bucket_refusal(error: &S3Error) -> bool {
    r2_limitation(error) || (error.status() == Some(403) && error.code() == Some("AccessDenied"))
}

#[tokio::main]
async fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().collect();
    let arguments = match parse_arguments(&arguments) {
        Ok(arguments) => arguments,
        Err(message) => {
            eprintln!("core_check: {message}");
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match run(arguments).await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(_) => {
            // One fixed sentence: the error a config read gives can echo a value of
            // the file, and its chain is never printed.
            eprintln!("FAIL core_check  the config file or the host could not be read");
            ExitCode::from(1)
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Provider {
    Aws,
    R2,
}

struct Arguments {
    provider: Provider,
    config: PathBuf,
    host: String,
    bucket: String,
    prefix: String,
}

fn parse_arguments(argv: &[String]) -> std::result::Result<Arguments, &'static str> {
    let [_, provider, config, host, bucket, prefix] = argv else {
        return Err("expected 5 arguments");
    };
    let provider = match provider.as_str() {
        "aws" => Provider::Aws,
        "r2" => Provider::R2,
        _ => return Err("unknown provider, expected aws or r2"),
    };
    if !single_segment(host) {
        return Err("the host is not a single name");
    }
    if !single_segment(bucket) {
        return Err("the bucket is not a single name");
    }
    if !run_prefix(prefix) {
        return Err("the run prefix is not ci/<UTC stamp>-<run id>-<suffix>");
    }
    Ok(Arguments {
        provider,
        config: PathBuf::from(config),
        host: host.clone(),
        bucket: bucket.clone(),
        prefix: prefix.clone(),
    })
}

fn single_segment(value: &str) -> bool {
    !value.is_empty() && !value.contains('/') && !value.chars().any(char::is_control)
}

// The shape the wrappers generate (provider-scenarios.sh `run_prefix`):
// `ci/` + YYYYMMDDTHHMMSSZ as a real UTC instant + `-` + a run id + `-` + eight
// lowercase hex digits. Nothing else is taken: a shorter or reused prefix would
// escape the stale-run sweep of the scripts.
fn run_prefix(value: &str) -> bool {
    let Some(rest) = value.strip_prefix("ci/") else {
        return false;
    };
    let Some((stamp, rest)) = split_at(rest, 16) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('-') else {
        return false;
    };
    let Some((run_id, suffix)) = rest.rsplit_once('-') else {
        return false;
    };
    utc_stamp(stamp)
        && !run_id.is_empty()
        && run_id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
        && suffix.len() == 8
        && suffix
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn split_at(text: &str, at: usize) -> Option<(&str, &str)> {
    Some((text.get(..at)?, text.get(at..)?))
}

// Exactly `YYYYMMDDTHHMMSSZ`, a real calendar instant: the stamp the stale-run sweep
// of the scripts reads back from the name. The `T` is checked in place, a leap second
// is not a time `date` reads, and a day the month does not have is refused.
fn utc_stamp(stamp: &str) -> bool {
    let Some((date, rest)) = split_at(stamp, 8) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix('T') else {
        return false;
    };
    let Some((time, zone)) = split_at(rest, 6) else {
        return false;
    };
    if zone != "Z"
        || !date
            .bytes()
            .chain(time.bytes())
            .all(|byte| byte.is_ascii_digit())
        || time.get(4..) == Some("60")
    {
        return false;
    }
    let field =
        |text: &str, from: usize, to: usize| text.get(from..to).unwrap_or_default().to_string();
    format!(
        "{}-{}-{}T{}:{}:{}Z",
        field(date, 0, 4),
        field(date, 4, 6),
        field(date, 6, 8),
        field(time, 0, 2),
        field(time, 2, 4),
        field(time, 4, 6)
    )
    .parse::<Timestamp>()
    .is_ok()
}

// The length of a body is sent as Content-Length and signed: it has to be the
// length of the bytes the reader gives, so both travel together.
struct Body {
    bytes: Vec<u8>,
    length: u64,
}

impl Body {
    fn new(length: usize) -> Result<Self> {
        let bytes = (0..length)
            .map(|at| u8::try_from(at % 251).unwrap_or_default())
            .collect();
        Ok(Self {
            bytes,
            length: u64::try_from(length)?,
        })
    }

    fn digest(&self) -> [u8; 32] {
        tools::sha256_digest(&self.bytes)
    }

    // The same digest in base64, which is what x-amz-checksum-sha256 carries.
    fn checksum(&self) -> std::result::Result<String, S3Error> {
        let mut checksum = Checksum::new(ChecksumAlgorithm::Sha256);
        checksum.digest(&self.bytes)
    }

    fn reader(&self) -> Cursor<Vec<u8>> {
        Cursor::new(self.bytes.clone())
    }
}

struct Stored {
    key: String,
    version: Option<String>,
    hold: bool,
}

enum Verdict {
    Pass(String),
    Note(String),
    Skip(String),
    Fail(String),
}

struct Checks {
    s3: S3,
    provider: Provider,
    options: RequestOptions,
    prefix: String,
    stored: Vec<Stored>,
    open: Vec<(String, String)>,
    // Set once the run's own keys were listed and none existed: only then are the
    // keys under the prefix this run's to delete in the final inventory.
    owned: bool,
    failed: bool,
}

impl Checks {
    fn new(s3: S3, provider: Provider, prefix: &str) -> Self {
        Self {
            s3,
            provider,
            options: RequestOptions::new(),
            prefix: prefix.to_string(),
            stored: Vec::new(),
            open: Vec::new(),
            owned: false,
            failed: false,
        }
    }

    fn key(&self, name: &str) -> String {
        format!("{}/{}", self.prefix, name)
    }

    fn own_keys(&self) -> Vec<String> {
        KEYS.iter().map(|name| self.key(name)).collect()
    }

    // Refuse to write when a key of this run already exists: a create on an
    // unversioned bucket would overwrite it, and the final inventory would delete
    // what is not this run's.
    async fn claim(&mut self) -> bool {
        let verdict = match take_inventory(&self.s3, self.provider, &self.own_keys()).await {
            Err(error) => Verdict::Fail(format!(
                "the keys of this run could not be listed: {}",
                server_detail(&error)
            )),
            Ok(found) if found.count() > 0 => Verdict::Fail(String::from(
                "a key of this run already exists, nothing was written",
            )),
            Ok(_) => Verdict::Pass(String::from("no key of this run exists yet")),
        };
        self.owned = matches!(verdict, Verdict::Pass(_));
        self.report("inventory-before", Ok(verdict));
        self.owned
    }

    // List the run's own keys once more (every version, delete marker and open
    // multipart upload), delete by version ID and abort what is found, and fail if
    // anything is still there. A removal that fails shows as what remains.
    async fn inventory_final(&mut self) {
        if !self.owned {
            return;
        }
        let keys = self.own_keys();
        let verdict = match take_inventory(&self.s3, self.provider, &keys).await {
            Err(error) => Verdict::Fail(format!(
                "the keys of this run could not be listed: {}",
                server_detail(&error)
            )),
            Ok(found) => {
                let swept = found.count();
                let unrecorded = found
                    .items
                    .iter()
                    .filter(|item| {
                        !item.marker
                            && !self.stored.iter().any(|stored| {
                                stored.key == item.key
                                    && (self.provider == Provider::R2
                                        || stored.version == item.version)
                            })
                    })
                    .count();
                for (key, upload_id) in &found.uploads {
                    let _ = abort_upload(&self.s3, key, upload_id).await;
                }
                for item in found.items {
                    if self.provider == Provider::Aws && !item.marker {
                        let _ = release_hold(&self.s3, &item.key, item.version.clone()).await;
                    }
                    let stored = Stored {
                        key: item.key,
                        version: item.version,
                        hold: false,
                    };
                    let _ = delete_stored(&self.s3, self.provider, &stored).await;
                }
                match take_inventory(&self.s3, self.provider, &keys).await {
                    Err(error) => Verdict::Fail(format!(
                        "the keys of this run could not be listed again: {}",
                        server_detail(&error)
                    )),
                    Ok(left) if left.count() > 0 => Verdict::Fail(format!(
                        "{} versions, delete markers or uploads of this run remain",
                        left.count()
                    )),
                    Ok(_) if unrecorded > 0 => Verdict::Fail(format!(
                        "{unrecorded} data versions were found that no create of this run recorded"
                    )),
                    Ok(_) if swept > 0 => Verdict::Note(format!(
                        "{swept} versions, delete markers or uploads left behind were removed"
                    )),
                    Ok(_) => Verdict::Pass(String::from("nothing of this run remains")),
                }
            }
        };
        self.report("inventory-after", Ok(verdict));
    }

    // Record the version an answer named, and say which one it was. On AWS the
    // bucket is versioned and the answer has to name exactly one version: without
    // it the check fails and nothing is deleted by key alone, so the script's
    // inventory finds the version and deletes it with the id its listing gives.
    fn record(
        &mut self,
        name: &str,
        answer: &BTreeMap<&'static str, String>,
        hold: bool,
    ) -> std::result::Result<Option<String>, &'static str> {
        let version =
            one_version(answer.get("Version ID").map(String::as_str)).map(ToString::to_string);
        self.stored.push(Stored {
            key: self.key(name),
            version: version.clone(),
            hold,
        });
        if self.provider == Provider::Aws && version.is_none() {
            Err("the create was answered without one version ID")
        } else {
            Ok(version)
        }
    }

    // A legal hold is released before the object is deleted: it does not expire.
    fn hold_released(&mut self, name: &str) {
        let key = self.key(name);
        for stored in &mut self.stored {
            if stored.key == key {
                stored.hold = false;
            }
        }
    }

    // On AWS a version is only ever deleted by its version ID: a delete without one
    // adds a delete marker instead of removing data. An answer that named no
    // version leaves the object to the script's inventory.
    fn removable(&self, stored: &Stored) -> bool {
        self.provider != Provider::Aws || stored.version.is_some()
    }

    fn report(&mut self, check: &str, result: Result<Verdict>) {
        let (mark, line, failed) = match result {
            Ok(Verdict::Pass(detail)) => ("ok", detail, false),
            Ok(Verdict::Note(detail)) => ("note", detail, false),
            Ok(Verdict::Skip(detail)) => ("skip", detail, false),
            Ok(Verdict::Fail(detail)) => ("FAIL", detail, true),
            Err(error) => (
                "FAIL",
                format!("could not finish: {}", detail(&error)),
                true,
            ),
        };
        if failed {
            self.failed = true;
        }
        println!("{mark:<4} {check}  {line}");
    }

    // Release every legal hold, abort every open multipart upload and delete every
    // version this run recorded. What a lost answer left unknown here is not
    // touched: the script that called this inventories the whole run prefix.
    async fn cleanup(&mut self) {
        let mut failure: Option<String> = None;
        let mut left = false;
        for stored in &self.stored {
            if stored.hold
                && self.removable(stored)
                && let Err(detail) =
                    release_hold(&self.s3, &stored.key, stored.version.clone()).await
                && failure.is_none()
            {
                failure = Some(detail);
            }
        }
        while let Some((key, upload_id)) = self.open.pop() {
            if let Err(detail) = abort_upload(&self.s3, &key, &upload_id).await
                && failure.is_none()
            {
                failure = Some(detail);
            }
        }
        for stored in &self.stored {
            if !self.removable(stored) {
                left = true;
            } else if let Err(detail) = delete_stored(&self.s3, self.provider, stored).await
                && failure.is_none()
            {
                failure = Some(detail);
            }
        }
        match (failure, left) {
            (Some(detail), _) => {
                self.failed = true;
                println!("FAIL cleanup  the recorded objects could not all be removed: {detail}");
            }
            (None, true) => println!(
                "note cleanup  objects without a version ID were left to the final inventory"
            ),
            (None, false) => println!(
                "ok   cleanup  every recorded object was deleted and every legal hold released"
            ),
        }
    }
}

async fn run(arguments: Arguments) -> Result<bool> {
    let s3 = connect(&arguments)?;
    let mut checks = Checks::new(s3, arguments.provider, &arguments.prefix);
    match arguments.provider {
        Provider::Aws => aws_checks(&mut checks).await,
        Provider::R2 => r2_checks(&mut checks).await,
    }
    checks.cleanup().await;
    checks.inventory_final().await;
    Ok(!checks.failed)
}

fn connect(arguments: &Arguments) -> Result<S3> {
    let config = Config::new(&arguments.config)?;
    let host = config.get_host(&arguments.host)?;
    let credentials = host.credentials(&arguments.host, false)?;
    // A strict client takes only the documented success status as done: a create
    // answered 201 or 202 says it was received, not stored.
    Ok(S3::new(
        &credentials,
        &host.get_region()?,
        Some(arguments.bucket.clone()),
        false,
    )
    .strict_status())
}

// The retain-until date of every object this run locks: minutes ahead, so a run that
// stops early still outlives it, and GOVERNANCE only, which cleanup can remove.
fn retain_until() -> Result<Timestamp> {
    let until = Timestamp::now().checked_add(SignedDuration::from_mins(RETENTION_MINUTES))?;
    let until = until.round(Unit::Second)?;
    Ok(until)
}

fn governance(until: &Timestamp) -> ObjectLock {
    ObjectLock {
        retention: Some((ObjectLockMode::Governance, until.to_string())),
        legal_hold: None,
    }
}

// The hold-only object gets the same retention of its own (#132): it must not
// inherit the bucket's default either.
fn hold_with_retention(until: &Timestamp) -> ObjectLock {
    ObjectLock {
        retention: Some((ObjectLockMode::Governance, until.to_string())),
        legal_hold: Some(true),
    }
}

const LEGAL_HOLD: ObjectLock = ObjectLock {
    retention: None,
    legal_hold: Some(true),
};

enum Gate {
    Write,
    Refuse,
}

// Read the bucket's Object Lock configuration before anything is written
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html): a
// default retention is inherited by every version created without one of its own,
// and a COMPLIANCE one cannot be deleted before it expires. The gate is closed unless
// the answer is the exact no-lock one or a configuration whose every field was read
// and is bounded: a COMPLIANCE default, one longer than a day, one with a field the
// parser did not read, or a root that is not an Object Lock configuration refuses the
// run before the first upload.
//
// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectLockConfiguration.html>
// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html>
async fn object_lock_gate(checks: &mut Checks) -> Gate {
    let configuration = match GetObjectLockConfiguration::new().request(&checks.s3).await {
        Ok(configuration) => configuration,
        // A bucket without Object Lock answers 404: no default can be inherited
        // there, and the checks that need a lock fail on their own.
        Err(error) if error.status() == Some(404) && no_object_lock(&error) => {
            checks.report(
                "bucket-object-lock",
                Ok(Verdict::Skip(String::from(
                    "the bucket has no Object Lock configuration",
                ))),
            );
            return Gate::Write;
        }
        Err(error) => {
            checks.report(
                "bucket-object-lock",
                Ok(Verdict::Fail(format!(
                    "the bucket Object Lock configuration could not be read: {}",
                    server_detail(&error)
                ))),
            );
            return Gate::Refuse;
        }
    };
    let verdict = match bounded_default(&configuration) {
        Ok(true) => Verdict::Pass(String::from(
            "the default retention is GOVERNANCE for at most one day",
        )),
        Ok(false) => Verdict::Pass(String::from("the bucket has no default retention")),
        Err(reason) => {
            checks.report(
                "bucket-object-lock",
                Ok(Verdict::Fail(String::from(reason))),
            );
            return Gate::Refuse;
        }
    };
    checks.report("bucket-object-lock", Ok(verdict));
    Gate::Write
}

// Whether the configuration carries a default retention, and an error when anything
// of it is not understood: an Object Lock bucket always reads `Enabled`, a rule has
// to hold a default retention, and the default has to be GOVERNANCE with Days only.
fn bounded_default(
    configuration: &ObjectLockConfiguration,
) -> std::result::Result<bool, &'static str> {
    if configuration.object_lock_enabled.as_deref() != Some("Enabled") {
        return Err("the bucket Object Lock configuration is not the expected one");
    }
    let Some(rule) = &configuration.rule else {
        return Ok(false);
    };
    let Some(default) = &rule.default_retention else {
        return Err("the bucket Object Lock rule could not be read");
    };
    match unsafe_default(default) {
        Some(reason) => Err(reason),
        None => Ok(true),
    }
}

// The documented answer of a bucket without S3 Object Lock: the AWS documentation
// says the request returns an error then, and this is its code.
fn no_object_lock(error: &S3Error) -> bool {
    error.code() == Some("ObjectLockConfigurationNotFoundError")
}

// A default the run must not write under: COMPLIANCE cannot be deleted at all, and
// a retention of days or years outlives the run and everything it left behind.
fn unsafe_default(default: &DefaultRetention) -> Option<&'static str> {
    if default.mode.as_deref() == Some("COMPLIANCE") {
        return Some("the bucket default retention is COMPLIANCE");
    }
    if default.mode.as_deref() != Some("GOVERNANCE") {
        return Some("the bucket default retention is in another mode");
    }
    match (default.days, default.years) {
        (Some(1), None) => None,
        (None, None) => Some("the bucket default retention has no readable duration"),
        _ => Some("the bucket default retention is longer than one day"),
    }
}

async fn aws_checks(checks: &mut Checks) {
    if matches!(object_lock_gate(checks).await, Gate::Refuse) {
        return;
    }
    if !checks.claim().await {
        return;
    }
    let until = match retain_until() {
        Ok(until) => until,
        Err(error) => {
            checks.report("retain-until", Err(error));
            return;
        }
    };
    let check = "core-put.bin";
    let result = put_with_checksum(checks, check, &until).await;
    checks.report(check, result);
    let check = "core-create.bin";
    let result = conditional_create(checks, check, &until).await;
    checks.report(check, result);
    let check = "core-retention.bin";
    let result = retained(checks, check, &until).await;
    checks.report(check, result);
    let check = "hold-core-legal.bin";
    let result = held(checks, check, &until).await;
    checks.report(check, result);
    let check = "hold-core-merge.bin";
    let result = merged_lock(checks, check, &until).await;
    checks.report(check, result);
    let check = "core-parts.bin";
    let result = multipart(checks, check, &until).await;
    checks.report(check, result);
    let check = "bucket-versioning";
    let result = bucket_versioning(checks).await;
    checks.report(check, result);
    // A create without its own retention could inherit a bucket default, so the
    // negative control (a bare upload refused with 400 InvalidRequest) is never sent.
    checks.report(
        "default-retention",
        Ok(Verdict::Skip(String::from(
            "a bare upload could inherit a bucket default retention, so it is not sent",
        ))),
    );
}

// PutObjectReader::checksum_sha256() (#130) sends the SHA-256 of the body as
// x-amz-checksum-sha256 on a signed request too, and object_lock() (#132) gives the
// object its own GOVERNANCE retention. The stored checksum has to read back and be
// the one computed here: a missing or different value fails.
async fn put_with_checksum(checks: &mut Checks, name: &str, until: &Timestamp) -> Result<Verdict> {
    let body = Body::new(4096)?;
    let key = checks.key(name);
    let encoded = body.checksum()?;
    let report = PutObjectReader::new(&key, body.reader(), body.length, body.digest())
        .checksum_sha256()
        .object_lock(governance(until))
        .request(&checks.s3, &checks.options)
        .await?;
    let version = match checks.record(name, &report, false) {
        Ok(version) => version,
        Err(reason) => return Ok(Verdict::Fail(String::from(reason))),
    };
    let headers = HeadObject::new(&key, version).request(&checks.s3).await?;
    Ok(stored_sha256(&headers, &encoded, "SHA-256 checksum"))
}

// A conditional create (If-None-Match: *) with checksum_sha256() (#130) stores the
// object once; the same create at the same key is refused with 412 PreconditionFailed.
async fn conditional_create(checks: &mut Checks, name: &str, until: &Timestamp) -> Result<Verdict> {
    let body = Body::new(2048)?;
    let key = checks.key(name);
    let digest = body.digest();
    let first = PutObjectReader::new(&key, body.reader(), body.length, digest)
        .if_none_match()
        .checksum_sha256()
        .object_lock(governance(until))
        .request(&checks.s3, &checks.options)
        .await?;
    let version = match checks.record(name, &first, false) {
        Ok(version) => version,
        Err(reason) => return Ok(Verdict::Fail(String::from(reason))),
    };
    HeadObject::new(&key, version).request(&checks.s3).await?;
    let second = PutObjectReader::new(&key, body.reader(), body.length, digest)
        .if_none_match()
        .checksum_sha256()
        .object_lock(governance(until))
        .request(&checks.s3, &checks.options)
        .await;
    match second {
        Err(error) if error.is_precondition_failed() && error.status() == Some(412) => {
            Ok(Verdict::Pass(String::from(
                "created once, the second create was refused with 412",
            )))
        }
        Err(error) => Ok(Verdict::Fail(format!(
            "the second create was not refused with 412: {}",
            server_detail(&error)
        ))),
        Ok(report) => {
            // Recorded whatever the verdict: it was stored and has to be removed.
            let _ = checks.record(name, &report, false);
            Ok(Verdict::Fail(String::from(
                "the second create was stored over the first",
            )))
        }
    }
}

// PutObjectReader::object_lock() (#132) gives the object a GOVERNANCE retention of
// its own; GetObjectRetention reads back the mode and the same instant.
async fn retained(checks: &mut Checks, name: &str, until: &Timestamp) -> Result<Verdict> {
    let body = Body::new(2048)?;
    let key = checks.key(name);
    let report = PutObjectReader::new(&key, body.reader(), body.length, body.digest())
        .object_lock(governance(until))
        .request(&checks.s3, &checks.options)
        .await?;
    let version = match checks.record(name, &report, false) {
        Ok(version) => version,
        Err(reason) => return Ok(Verdict::Fail(String::from(reason))),
    };
    HeadObject::new(&key, version.clone())
        .request(&checks.s3)
        .await?;
    let retention = GetObjectRetention::new(&key, version)
        .request(&checks.s3)
        .await?;
    Ok(read_retention(&retention, until))
}

// PutObjectReader::object_lock() (#132) gives the object a legal hold of its own,
// which GetObjectLegalHold reads back as ON. The hold is released as soon as this
// check is done, not at the end of the run: it never expires on its own.
async fn held(checks: &mut Checks, name: &str, until: &Timestamp) -> Result<Verdict> {
    let body = Body::new(2048)?;
    let key = checks.key(name);
    let report = PutObjectReader::new(&key, body.reader(), body.length, body.digest())
        .object_lock(hold_with_retention(until))
        .request(&checks.s3, &checks.options)
        .await?;
    let version = match checks.record(name, &report, true) {
        Ok(version) => version,
        Err(reason) => return Ok(Verdict::Fail(String::from(reason))),
    };
    let hold = GetObjectLegalHold::new(&key, version.clone())
        .request(&checks.s3)
        .await?;
    if hold.status.as_deref() != Some("ON") {
        return Ok(Verdict::Fail(String::from("the legal hold is not ON")));
    }
    let retention = GetObjectRetention::new(&key, version.clone())
        .request(&checks.s3)
        .await?;
    if !retained_as_set(&retention, until) {
        return Ok(Verdict::Fail(String::from(
            "the retention differs from the one set",
        )));
    }
    if let Err(detail) = release_hold(&checks.s3, &key, version.clone()).await {
        return Ok(Verdict::Fail(format!(
            "the legal hold could not be released: {detail}"
        )));
    }
    let released = GetObjectLegalHold::new(&key, version)
        .request(&checks.s3)
        .await?;
    if released.status.as_deref() == Some("OFF") {
        // Marked released only once the server says so: a release that was
        // acknowledged but had no effect is tried again by the cleanup.
        checks.hold_released(name);
        Ok(Verdict::Pass(String::from(
            "the legal hold reads ON and is released in the run",
        )))
    } else {
        Ok(Verdict::Fail(String::from(
            "the legal hold is not OFF after its release",
        )))
    }
}

// A later object_lock() (#132) merges into the earlier one field by field: a
// retention and then a legal hold are both sent, both read back, and the hold is
// released as soon as this check is done.
async fn merged_lock(checks: &mut Checks, name: &str, until: &Timestamp) -> Result<Verdict> {
    let body = Body::new(2048)?;
    let key = checks.key(name);
    let report = PutObjectReader::new(&key, body.reader(), body.length, body.digest())
        .object_lock(governance(until))
        .object_lock(LEGAL_HOLD)
        .request(&checks.s3, &checks.options)
        .await?;
    let version = match checks.record(name, &report, true) {
        Ok(version) => version,
        Err(reason) => return Ok(Verdict::Fail(String::from(reason))),
    };
    let retention = GetObjectRetention::new(&key, version.clone())
        .request(&checks.s3)
        .await?;
    if !retained_as_set(&retention, until) {
        return Ok(Verdict::Fail(String::from(
            "the retention differs from the one set",
        )));
    }
    let hold = GetObjectLegalHold::new(&key, version.clone())
        .request(&checks.s3)
        .await?;
    if hold.status.as_deref() != Some("ON") {
        return Ok(Verdict::Fail(String::from("the legal hold is not ON")));
    }
    if let Err(detail) = release_hold(&checks.s3, &key, version.clone()).await {
        return Ok(Verdict::Fail(format!(
            "the legal hold could not be released: {detail}"
        )));
    }
    let released = GetObjectLegalHold::new(&key, version)
        .request(&checks.s3)
        .await?;
    if released.status.as_deref() == Some("OFF") {
        checks.hold_released(name);
        Ok(Verdict::Pass(String::from(
            "the retention and the legal hold both read back, and the hold is released in the run",
        )))
    } else {
        Ok(Verdict::Fail(String::from(
            "the legal hold is not OFF after its release",
        )))
    }
}

// A multipart upload created with ChecksumAlgorithm::Sha256 and an Object Lock
// (#130, #132), its parts sent by UploadPartReader::checksum_sha256() (#130) and
// completed with each part's checksum. The composite checksum of the two parts,
// with its -2 suffix, has to read back and be the one computed here.
async fn multipart(checks: &mut Checks, name: &str, until: &Timestamp) -> Result<Verdict> {
    let key = checks.key(name);
    let created = CreateMultipartUpload::new(
        &key,
        None,
        None,
        Some(Checksum::new(ChecksumAlgorithm::Sha256)),
        Some(governance(until)),
    )
    .request(&checks.s3)
    .await?;
    let upload_id = created.upload_id;
    checks.open.push((key.clone(), upload_id.clone()));
    let mut parts = BTreeMap::new();
    for (number, length) in [(1_u16, 5 * 1024 * 1024), (2_u16, 4096)] {
        let body = Body::new(length)?;
        let etag = UploadPartReader::new(
            &key,
            &upload_id,
            number,
            body.reader(),
            body.length,
            body.digest(),
        )
        .checksum_sha256()
        .request(&checks.s3, &checks.options)
        .await?;
        let mut checksum = Checksum::new(ChecksumAlgorithm::Sha256);
        checksum.digest(&body.bytes)?;
        parts.insert(
            number,
            Part {
                etag,
                number,
                checksum: Some(checksum),
            },
        );
    }
    let complete = CompleteMultipartUpload::new(
        &key,
        &upload_id,
        parts,
        Some(Checksum::new(ChecksumAlgorithm::Sha256)),
    );
    let Some(composite) = complete.checksum()? else {
        return Ok(Verdict::Fail(String::from(
            "the composite checksum of the parts was not computed",
        )));
    };
    if !composite.checksum.ends_with("-2") {
        return Ok(Verdict::Fail(String::from(
            "the composite checksum has no two-part suffix",
        )));
    }
    let done = complete.request(&checks.s3).await?;
    checks
        .open
        .retain(|(open, id)| open.as_str() != key || id.as_str() != upload_id);
    let version = match checks.record(name, &done.headers, false) {
        Ok(version) => version,
        Err(reason) => return Ok(Verdict::Fail(String::from(reason))),
    };
    let retention = GetObjectRetention::new(&key, version.clone())
        .request(&checks.s3)
        .await?;
    if !retained_as_set(&retention, until) {
        return Ok(Verdict::Fail(String::from(
            "the retention differs from the one set",
        )));
    }
    let headers = HeadObject::new(&key, version).request(&checks.s3).await?;
    Ok(stored_sha256(
        &headers,
        &composite.checksum,
        "composite checksum",
    ))
}

// GetBucketVersioning (#131) reads Enabled on a bucket that keeps earlier versions.
async fn bucket_versioning(checks: &mut Checks) -> Result<Verdict> {
    let versioning = GetBucketVersioning::new().request(&checks.s3).await?;
    match versioning.status {
        Some(VersioningStatus::Enabled) => Ok(Verdict::Pass(String::from(
            "GetBucketVersioning reads Enabled",
        ))),
        Some(VersioningStatus::Suspended) => Ok(Verdict::Fail(String::from(
            "GetBucketVersioning reads Suspended",
        ))),
        None => Ok(Verdict::Fail(String::from(
            "GetBucketVersioning says versioning was never set",
        ))),
    }
}

async fn r2_checks(checks: &mut Checks) {
    if !checks.claim().await {
        return;
    }
    let check = "core-put.bin";
    let result = r2_put_with_checksum(checks, check).await;
    checks.report(check, result);
    let check = "bucket-versioning";
    let result = r2_bucket_versioning(checks).await;
    checks.report(check, result);
    let check = "object-lock-configuration";
    let result = r2_object_lock_configuration(checks).await;
    checks.report(check, result);
}

// PutObjectReader::checksum_sha256() (#130) on a single PUT to R2. R2 takes a single
// PUT with a SHA-256 checksum and reads it back (scripts/r2-check.sh does the same
// with the CLI), and refuses what it does not implement with 501 NotImplemented
// (#80), which the compatibility page lists for the full-object SHA-256 checksum.
// Any other answer is a failure, not a limitation.
async fn r2_put_with_checksum(checks: &mut Checks, name: &str) -> Result<Verdict> {
    let body = Body::new(4096)?;
    let key = checks.key(name);
    let encoded = body.checksum()?;
    register_for_script(&key)?;
    let sent = PutObjectReader::new(&key, body.reader(), body.length, body.digest())
        .checksum_sha256()
        .request(&checks.s3, &checks.options)
        .await;
    let report = match sent {
        Ok(report) => report,
        Err(error) if r2_limitation(&error) => {
            return Ok(Verdict::Note(format!(
                "R2 refused checksum_sha256() as a known limitation: {}",
                server_detail(&error)
            )));
        }
        Err(error) => {
            return Ok(Verdict::Fail(format!(
                "the upload was refused: {}",
                server_detail(&error)
            )));
        }
    };
    if let Err(reason) = checks.record(name, &report, false) {
        return Ok(Verdict::Fail(String::from(reason)));
    }
    let headers = HeadObject::new(&key, None).request(&checks.s3).await?;
    Ok(
        match stored_sha256(&headers, &encoded, "SHA-256 checksum") {
            Verdict::Pass(_) => Verdict::Note(String::from(
                "R2 accepted the single PUT and the SHA-256 checksum reads back",
            )),
            verdict => verdict,
        },
    )
}

// The calling script deletes the keys of this file directly when it cannot list the
// prefix. The key is added after the occupancy check passed and before the PUT, so a
// refused check never makes the script delete a key that existed before.
fn register_for_script(key: &str) -> Result<()> {
    if let Some(file) = std::env::var_os("S3M_CORE_CHECK_CREATED") {
        let mut file = std::fs::OpenOptions::new().append(true).open(file)?;
        writeln!(file, "{key}")?;
    }
    Ok(())
}

// GetBucketVersioning (#131) on R2: Cloudflare lists it as unimplemented, and the
// only answer accepted for that is R2's refusal of what it does not implement.
async fn r2_bucket_versioning(checks: &mut Checks) -> Result<Verdict> {
    match GetBucketVersioning::new().request(&checks.s3).await {
        Err(error) if r2_bucket_refusal(&error) => Ok(Verdict::Note(format!(
            "R2 does not offer GetBucketVersioning: {}",
            server_detail(&error)
        ))),
        Err(error) => Ok(Verdict::Fail(format!(
            "GetBucketVersioning was refused: {}",
            server_detail(&error)
        ))),
        Ok(_) => Ok(Verdict::Fail(String::from(
            "R2 answered GetBucketVersioning instead of the documented refusal",
        ))),
    }
}

// GetObjectLockConfiguration on R2: Cloudflare lists it as unimplemented. The answer
// is recorded either way, pinned to the same refusal: a tool that reads R2's Object
// Lock support from this call needs to know what R2 really answers.
async fn r2_object_lock_configuration(checks: &mut Checks) -> Result<Verdict> {
    match GetObjectLockConfiguration::new().request(&checks.s3).await {
        Err(error) if r2_bucket_refusal(&error) => Ok(Verdict::Note(format!(
            "R2 does not offer GetObjectLockConfiguration: {}",
            server_detail(&error)
        ))),
        Err(error) => Ok(Verdict::Fail(format!(
            "GetObjectLockConfiguration was refused: {}",
            server_detail(&error)
        ))),
        Ok(_) => Ok(Verdict::Fail(String::from(
            "R2 answered GetObjectLockConfiguration instead of the documented refusal",
        ))),
    }
}

// The stored checksum has to be there and be the one computed here: a missing value
// is as much a failure as a different one (AWS HeadObject).
//
// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html>
fn stored_sha256(headers: &BTreeMap<String, String>, expected: &str, what: &str) -> Verdict {
    match headers.get("x-amz-checksum-sha256") {
        Some(stored) if stored == expected => {
            Verdict::Pass(format!("stored, the {what} reads back"))
        }
        Some(_) => Verdict::Fail(format!("the stored {what} differs")),
        None => Verdict::Fail(format!("the stored {what} is missing")),
    }
}

// The retention has to be the GOVERNANCE one this run set: a bucket's default
// retention would show here instead, and a longer one is what the gate refuses.
fn retained_as_set(retention: &ObjectRetention, until: &Timestamp) -> bool {
    retention.mode.as_deref() == Some("GOVERNANCE") && read_until(retention) == Some(*until)
}

fn read_retention(retention: &ObjectRetention, until: &Timestamp) -> Verdict {
    match read_until(retention) {
        Some(read) if retention.mode.as_deref() == Some("GOVERNANCE") && read == *until => {
            Verdict::Pass(String::from("the GOVERNANCE retention reads back as set"))
        }
        Some(_) => Verdict::Fail(String::from("the retention differs from the one set")),
        None => Verdict::Fail(String::from(
            "the retain-until date is missing or unreadable",
        )),
    }
}

// A retain-until date is compared as a parsed instant, not as text: the server may
// format the same instant with another UTC offset or precision.
fn read_until(retention: &ObjectRetention) -> Option<Timestamp> {
    retention
        .retain_until_date
        .as_deref()?
        .parse::<Timestamp>()
        .ok()
}

// The one version an answer named. A repeated header is joined with ", " and names
// no one version; a value with a space or a control character is not taken either.
fn one_version(value: Option<&str>) -> Option<&str> {
    let value = value?;
    if value.is_empty()
        || value
            .chars()
            .any(|character| character.is_control() || character == ',')
    {
        return None;
    }
    Some(value)
}

async fn release_hold(s3: &S3, key: &str, version: Option<String>) -> Result<(), String> {
    let mut last = String::from("the release was never sent");
    for attempt in 0..3 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        match PutObjectLegalHold::new(key, false, version.clone())
            .request(s3)
            .await
        {
            Ok(()) => return Ok(()),
            Err(error) => last = server_detail(&error),
        }
    }
    Err(last)
}

async fn abort_upload(s3: &S3, key: &str, upload_id: &str) -> Result<(), String> {
    let mut last = String::from("the abort was never sent");
    for attempt in 0..3 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        match AbortMultipartUpload::new(key, upload_id)
            .request_if_open(s3)
            .await
        {
            Ok(()) => return Ok(()),
            Err(error) => last = server_detail(&error),
        }
    }
    Err(last)
}

// A delete on AWS always names the version it removes. R2 has no versions: it
// answers a delete that names one with 501 NotImplemented (seen in the first run
// against it), so a delete there names only the key. The GOVERNANCE bypass is sent
// on AWS only, where a retention can be GOVERNANCE: Cloudflare lists the header as
// unsupported on R2's DeleteObject.
//
// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html>
// <https://developers.cloudflare.com/r2/api/s3/api/>
async fn delete_stored(s3: &S3, provider: Provider, stored: &Stored) -> Result<(), String> {
    let bypass = provider == Provider::Aws;
    let version = if provider == Provider::Aws {
        stored.version.clone()
    } else {
        None
    };
    let mut last = String::from("the delete was never sent");
    for attempt in 0..3 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        match DeleteObject::new(&stored.key)
            .version_id(version.clone())
            .bypass_governance(bypass)
            .request(s3)
            .await
        {
            Ok(answer) => {
                // A delete without a version ID can answer with the delete marker
                // it created: that marker is removed again, by its own version ID.
                if answer.delete_marker
                    && let Some(marker) = answer.version_id
                {
                    DeleteObject::new(&stored.key)
                        .version_id(Some(marker))
                        .bypass_governance(bypass)
                        .request(s3)
                        .await
                        .map_err(|error| server_detail(&error))?;
                }
                return Ok(());
            }
            Err(error) => last = server_detail(&error),
        }
    }
    Err(last)
}

// What an error may say in a line: a fixed sentence, the HTTP status, and an S3
// error code of letters alone. The server's Message is never printed: a provider or
// an intermediary writes it, and it can hold an access key, a signed URL or a
// signature value.
fn server_detail(error: &S3Error) -> String {
    match error {
        S3Error::Api(answer) => format!(
            "status={} code={}",
            answer.status,
            error_code(answer.code.as_deref())
        ),
        error => format!("no server answer ({})", error_kind(error)),
    }
}

// Only a code the checks expect is named; any other is `<other code>`.
fn error_code(code: Option<&str>) -> &'static str {
    EXPECTED_CODES
        .iter()
        .find(|expected| Some(**expected) == code)
        .copied()
        .unwrap_or("<other code>")
}

type Listing<T> = std::result::Result<T, S3Error>;

struct Leftover {
    key: String,
    version: Option<String>,
    marker: bool,
}

#[derive(Default)]
struct Inventory {
    items: Vec<Leftover>,
    uploads: Vec<(String, String)>,
}

impl Inventory {
    fn count(&self) -> usize {
        self.items.len() + self.uploads.len()
    }
}

fn truncated_without_marker() -> S3Error {
    S3Error::Other(String::from("a truncated page named no next marker"))
}

// What is stored under each of `keys`, and nothing else: every version and delete
// marker through ListObjectVersions on AWS (R2 has no versions: ListObjectsV2), and
// every open multipart upload through ListMultipartUploads. Each key is its own
// prefix and a row of another key is dropped, so the keys of the calling script are
// never in it.
//
// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html>
// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html>
async fn take_inventory(s3: &S3, provider: Provider, keys: &[String]) -> Listing<Inventory> {
    let mut found = Inventory::default();
    for key in keys {
        match provider {
            Provider::Aws => list_versions(s3, key, &mut found).await?,
            Provider::R2 => list_objects(s3, key, &mut found).await?,
        }
        list_uploads(s3, key, &mut found).await?;
    }
    Ok(found)
}

async fn list_versions(s3: &S3, key: &str, found: &mut Inventory) -> Listing<()> {
    let mut action = ListObjectVersions::new(key);
    loop {
        let page = action.request(s3).await?;
        let versions = page.versions.iter().filter(|row| row.key == key);
        found.items.extend(versions.map(|row| Leftover {
            key: key.to_string(),
            version: Some(row.version_id.clone()),
            marker: false,
        }));
        let markers = page.delete_markers.iter().filter(|row| row.key == key);
        found.items.extend(markers.map(|row| Leftover {
            key: key.to_string(),
            version: Some(row.version_id.clone()),
            marker: true,
        }));
        if !page.is_truncated {
            return Ok(());
        }
        action.key_marker = page.next_key_marker;
        action.version_id_marker = page.next_version_id_marker;
        if action.key_marker.is_none() {
            return Err(truncated_without_marker());
        }
    }
}

async fn list_objects(s3: &S3, key: &str, found: &mut Inventory) -> Listing<()> {
    let mut action = ListObjectsV2::new(Some(key.to_string()), None, None);
    loop {
        let page = action.request(s3).await?;
        let objects = page.contents.iter().filter(|row| row.key == key);
        found.items.extend(objects.map(|row| Leftover {
            key: row.key.clone(),
            version: None,
            marker: false,
        }));
        if !page.is_truncated {
            return Ok(());
        }
        action.continuation_token = page.next_continuation_token;
        if action.continuation_token.is_none() {
            return Err(truncated_without_marker());
        }
    }
}

async fn list_uploads(s3: &S3, key: &str, found: &mut Inventory) -> Listing<()> {
    let mut action = ListMultipartUploads::new(None);
    action.prefix = Some(key.to_string());
    loop {
        let page = action.request(s3).await?;
        let uploads = page.upload.iter().flatten().filter(|row| row.key == key);
        found
            .uploads
            .extend(uploads.map(|row| (key.to_string(), row.upload_id.clone())));
        if !page.is_truncated {
            return Ok(());
        }
        action.key_marker = page.next_key_marker;
        action.upload_id_marker = page.next_upload_id_marker;
        if action.key_marker.is_none() {
            return Err(truncated_without_marker());
        }
    }
}

fn error_kind(error: &S3Error) -> &'static str {
    match error {
        S3Error::Api(_) => "api",
        S3Error::Http(_) => "http",
        S3Error::Transport { .. } => "transport",
        S3Error::ResponseTimeout { .. } => "timeout",
        S3Error::Io(_) => "io",
        S3Error::Xml(_) | S3Error::XmlSerialize(_) => "xml",
        S3Error::Header(_) | S3Error::HeaderName(_) | S3Error::HeaderValue(_) => "header",
        S3Error::Method(_) => "method",
        S3Error::Url(_) => "url",
        S3Error::Other(_) => "other",
    }
}

// The kind of a local failure, never its chain: that chain can echo a value of the
// config file or of a server answer.
fn detail(error: &anyhow::Error) -> String {
    match error.downcast_ref::<S3Error>() {
        Some(error) => server_detail(error),
        None => String::from("a local error"),
    }
}
