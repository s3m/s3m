//! E2E tests for `rm` (delete object) command

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::uninlined_format_args,
    clippy::missing_panics_doc
)]

mod common;

use common::{RustFSContext, create_config_file, owned_bucket::OwnedBucket, run_s3m_with_rustfs};
use mockito::{Matcher, Server};
use s3m::s3::{Credentials, Region, S3, actions::CreateMultipartUpload};
use secrecy::SecretString;
use std::fmt::Write as _;
use std::io::Write;
use std::process::Output;
use tempfile::NamedTempFile;

fn payload_file(content: &[u8]) -> NamedTempFile {
    let mut file = NamedTempFile::new().expect("temp file");
    file.write_all(content).expect("write");
    file.flush().expect("flush");
    file
}

fn upload_keys(rustfs: &RustFSContext, bucket: &str, path: &str, keys: &[&str]) {
    for key in keys {
        let out = run_s3m_with_rustfs(rustfs, &[path, &format!("s3/{bucket}/{key}")]);
        assert!(out.status.success(), "upload {key}: {:?}", out);
    }
}

#[tokio::test]
async fn test_e2e_delete_object() {
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "single").await;

    let file = payload_file(b"File to be deleted");
    let path = file.path().to_str().expect("Invalid path");
    upload_keys(&rustfs, &bucket.name, path, &["to-delete.txt", "keep.txt"]);

    let delete_output = run_s3m_with_rustfs(
        &rustfs,
        &["rm", &format!("s3/{}/to-delete.txt", bucket.name)],
    );
    assert!(delete_output.status.success(), "{:?}", delete_output);
    assert_eq!(
        String::from_utf8_lossy(&delete_output.stdout),
        "to-delete.txt: deleted\n"
    );
    assert_eq!(listed_keys(&rustfs, &bucket.name), vec!["keep.txt"]);
}

/// `dir/./file` and `dir/../file` are refused, and `dir/file`, which the
/// URL would have made of them, is still there (#113).
#[tokio::test]
async fn test_e2e_rm_never_deletes_the_key_a_dot_segment_would_name() {
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "dots").await;

    let file = payload_file(b"kept");
    let path = file.path().to_str().expect("Invalid path");
    upload_keys(&rustfs, &bucket.name, path, &["dir/file"]);

    for key in ["dir/./file", "dir/../file"] {
        let out = run_s3m_with_rustfs(&rustfs, &["rm", &format!("s3/{}/{key}", bucket.name)]);
        assert_eq!(out.status.code(), Some(1), "{key}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("cannot be sent as it is"),
            "{key}: {out:?}"
        );
    }
    assert_eq!(listed_keys(&rustfs, &bucket.name), vec!["dir/file"]);
}

fn listed_keys(rustfs: &RustFSContext, bucket: &str) -> Vec<String> {
    let out = run_s3m_with_rustfs(rustfs, &["ls", &format!("s3/{bucket}")]);
    assert!(out.status.success(), "ls should succeed");
    let mut keys: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| line.split_once("] "))
        .filter_map(|(_, rest)| rest.split_whitespace().last().map(str::to_string))
        .collect();
    keys.sort();
    keys
}

#[tokio::test]
async fn test_e2e_delete_prefix_recursive_is_literal_and_keeps_bucket() {
    let rustfs = RustFSContext::get_or_start().await;
    let owned = OwnedBucket::create(&rustfs, "prefix").await;
    let bucket = owned.name.as_str();

    let file = payload_file(b"x");
    let path = file.path().to_str().expect("path");

    upload_keys(
        &rustfs,
        bucket,
        path,
        &[
            "integration/18/",
            "integration/18/file1.rpm",
            "integration/18/el9/file2.rpm",
            "integration/18/el10/file3.rpm",
            "integration/19/file4.rpm",
            "integration/180/file5.rpm",
            "integration/18-other/file6.rpm",
            "integration/18",
        ],
    );

    let out = run_s3m_with_rustfs(
        &rustfs,
        &["rm", &format!("s3/{bucket}/integration/18/"), "--recursive"],
    );
    assert!(out.status.success(), "{:?}", out);

    let remaining = listed_keys(&rustfs, bucket);
    assert_eq!(
        remaining,
        vec![
            "integration/18",
            "integration/18-other/file6.rpm",
            "integration/180/file5.rpm",
            "integration/19/file4.rpm",
        ]
    );
    // The bucket must still exist: uploading into it (without recreating it) works.
    let out = run_s3m_with_rustfs(&rustfs, &[path, &format!("s3/{bucket}/after-delete.txt")]);
    assert!(out.status.success(), "bucket must still exist: {:?}", out);
    let out = run_s3m_with_rustfs(&rustfs, &["rm", &format!("s3/{bucket}/after-delete.txt")]);
    assert!(out.status.success(), "{:?}", out);

    // Nonexistent prefix is a successful no-op.
    let out = run_s3m_with_rustfs(
        &rustfs,
        &["rm", &format!("s3/{bucket}/nothing/here/"), "--recursive"],
    );
    assert!(out.status.success(), "{:?}", out);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "No objects found under prefix 'nothing/here/'; nothing deleted.\n"
    );
    assert_eq!(listed_keys(&rustfs, bucket).len(), 4);

    // Empty prefix and prefix + --bucket are rejected without deleting anything.
    for args in [
        vec!["rm", &format!("s3/{bucket}"), "--recursive"],
        vec![
            "rm",
            "-b",
            "--recursive",
            &format!("s3/{bucket}/integration/19/"),
        ],
    ] {
        let out = run_s3m_with_rustfs(&rustfs, &args);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {:?}", out);
    }
    assert_eq!(listed_keys(&rustfs, bucket).len(), 4);
}

#[tokio::test]
async fn test_e2e_recursive_short_alias_matches_exact_prefix_only() {
    let rustfs = RustFSContext::get_or_start().await;
    let owned = OwnedBucket::create(&rustfs, "alias").await;
    let bucket = owned.name.as_str();

    let file = payload_file(b"log line");
    let path = file.path().to_str().expect("path");
    upload_keys(
        &rustfs,
        bucket,
        path,
        &[
            "logs/",
            "logs/app.log",
            "logs/2026/11/app.log",
            "logs-old/app.log",
            "logsx/app.log",
        ],
    );

    let out = run_s3m_with_rustfs(&rustfs, &["rm", "-r", &format!("s3/{bucket}/logs/")]);
    assert!(out.status.success(), "{:?}", out);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "Deleted 3 objects under prefix 'logs/'.\n"
    );
    assert_eq!(
        listed_keys(&rustfs, bucket),
        vec!["logs-old/app.log", "logsx/app.log"]
    );
}

#[tokio::test]
async fn test_e2e_multiple_targets_delete_exact_keys_across_buckets() {
    let rustfs = RustFSContext::get_or_start().await;
    let first = OwnedBucket::create(&rustfs, "multi-a").await;
    let second = OwnedBucket::create(&rustfs, "multi-b").await;

    let file = payload_file(b"multi");
    let path = file.path().to_str().expect("path");
    upload_keys(&rustfs, &first.name, path, &["a1", "a2", "a-keep"]);
    upload_keys(&rustfs, &second.name, path, &["b1", "b-keep"]);

    let out = run_s3m_with_rustfs(
        &rustfs,
        &[
            "rm",
            &format!("s3/{}/a1", first.name),
            &format!("s3/{}/b1", second.name),
            &format!("s3/{}/a2", first.name),
        ],
    );
    assert!(out.status.success(), "{:?}", out);

    assert_eq!(listed_keys(&rustfs, &first.name), vec!["a-keep"]);
    assert_eq!(listed_keys(&rustfs, &second.name), vec!["b-keep"]);
}

/// Abort through the CLI; aborting an upload that does not exist is refused
/// by the service, so a successful abort proves the upload was live.
fn abort(rustfs: &RustFSContext, target: &str, flag: &str, upload_id: &str) -> Output {
    run_s3m_with_rustfs(rustfs, &["rm", target, flag, upload_id])
}

fn assert_no_such_upload(output: &Output) {
    assert_eq!(output.status.code(), Some(1), "{:?}", output);
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("NoSuchUpload"),
        "{:?}",
        output
    );
}

#[tokio::test]
async fn test_e2e_abort_multipart_upload_long_and_short_flags() {
    let rustfs = RustFSContext::get_or_start().await;
    let owned = OwnedBucket::create(&rustfs, "abort").await;
    let bucket = owned.name.as_str();

    let s3 = S3::new(
        &Credentials::new(
            rustfs.access_key(),
            &SecretString::new(rustfs.secret_key().to_string().into()),
        ),
        &Region::Custom {
            name: String::new(),
            endpoint: rustfs.endpoint().to_string(),
        },
        Some(bucket.to_string()),
        false,
    );
    let first = CreateMultipartUpload::new("big-1.bin", None, None, None, None)
        .request(&s3)
        .await
        .unwrap()
        .upload_id;
    let second = CreateMultipartUpload::new("big-2.bin", None, None, None, None)
        .request(&s3)
        .await
        .unwrap()
        .upload_id;
    let first_target = format!("s3/{bucket}/big-1.bin");
    let second_target = format!("s3/{bucket}/big-2.bin");

    let out = abort(&rustfs, &first_target, "--abort", &first);
    assert!(out.status.success(), "{:?}", out);
    assert!(out.stdout.is_empty(), "{:?}", out);
    assert_no_such_upload(&abort(&rustfs, &first_target, "--abort", &first));

    // The other upload was untouched until its own abort (short flag).
    let out = abort(&rustfs, &second_target, "-a", &second);
    assert!(out.status.success(), "{:?}", out);
    assert_no_such_upload(&abort(&rustfs, &second_target, "-a", &second));
}

#[tokio::test]
async fn test_e2e_bucket_delete_requires_empty_bucket_unless_recursive() {
    let rustfs = RustFSContext::get_or_start().await;
    let empty = OwnedBucket::create(&rustfs, "empty").await;
    let full = OwnedBucket::create(&rustfs, "full").await;

    let out = run_s3m_with_rustfs(&rustfs, &["rm", "--bucket", &format!("s3/{}", empty.name)]);
    assert!(out.status.success(), "{:?}", out);
    let gone = run_s3m_with_rustfs(&rustfs, &["ls", &format!("s3/{}", empty.name)]);
    assert_eq!(gone.status.code(), Some(1), "{:?}", gone);
    assert!(String::from_utf8_lossy(&gone.stderr).contains("NoSuchBucket"));

    let file = payload_file(b"keep me");
    let path = file.path().to_str().expect("path");
    upload_keys(&rustfs, &full.name, path, &["a.txt", "nested/b.txt"]);

    let refused = run_s3m_with_rustfs(&rustfs, &["rm", "-b", &format!("s3/{}", full.name)]);
    assert_eq!(refused.status.code(), Some(1), "{:?}", refused);
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("BucketNotEmpty"),
        "{:?}",
        refused
    );
    assert_eq!(
        listed_keys(&rustfs, &full.name),
        vec!["a.txt", "nested/b.txt"]
    );

    let out = run_s3m_with_rustfs(&rustfs, &["rm", "-b", "-r", &format!("s3/{}", full.name)]);
    assert!(out.status.success(), "{:?}", out);
    let gone = run_s3m_with_rustfs(&rustfs, &["ls", &format!("s3/{}", full.name)]);
    assert_eq!(gone.status.code(), Some(1), "{:?}", gone);
    assert!(String::from_utf8_lossy(&gone.stderr).contains("NoSuchBucket"));
}

#[tokio::test]
async fn test_e2e_bucket_delete_with_key_is_rejected_and_preserves_data() {
    let rustfs = RustFSContext::get_or_start().await;
    let owned = OwnedBucket::create(&rustfs, "key-safety").await;
    let bucket = owned.name.as_str();

    let file = payload_file(b"safety-check");
    let path = file.path().to_str().expect("path");

    upload_keys(
        &rustfs,
        bucket,
        path,
        &["file.txt", "keep.txt", "nested/a.dat", "nested/b.dat"],
    );
    assert_eq!(listed_keys(&rustfs, bucket).len(), 4);

    // Test rejection across various invocations combining -b with a key
    let target_file = format!("s3/{bucket}/file.txt");
    let target_nested_dir = format!("s3/{bucket}/nested/");
    let target_nested_file = format!("s3/{bucket}/nested/a.dat");
    let target_bucket = format!("s3/{bucket}");

    let attempts: [&[&str]; 5] = [
        &["rm", "-b", &target_file],
        &["rm", "--bucket", &target_file],
        &["rm", "-b", "--recursive", &target_nested_dir],
        &["rm", "-b", "-r", &target_nested_file],
        &["rm", &target_file, "-b"],
    ];
    for args in attempts {
        let out = run_s3m_with_rustfs(&rustfs, args);
        assert!(
            !out.status.success(),
            "{args:?}: command should fail when -b is combined with a key"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("cannot be combined with an object key or prefix"),
            "{args:?}: expected safety error on stderr, got:\n{stderr}"
        );
    }

    // Multi-target attempt: bucket root first, key second
    let multi_out = run_s3m_with_rustfs(&rustfs, &["rm", "-b", &target_bucket, &target_file]);
    assert!(!multi_out.status.success());
    let multi_stderr = String::from_utf8_lossy(&multi_out.stderr);
    assert!(
        multi_stderr.contains("Bucket deletion expects exactly one bucket target"),
        "multi_stderr: {multi_stderr}"
    );

    // Critical assertion: ALL objects must still exist (nothing was deleted)
    let remaining = listed_keys(&rustfs, bucket);
    assert_eq!(
        remaining,
        vec!["file.txt", "keep.txt", "nested/a.dat", "nested/b.dat"],
        "All objects must survive rejected -b commands"
    );

    // Critical assertion: bucket must still be intact and functional
    let check = run_s3m_with_rustfs(&rustfs, &["ls", &format!("s3/{bucket}")]);
    assert!(
        check.status.success(),
        "bucket must still exist and be readable"
    );
}

// ---------------------------------------------------------------------------
// Request-shape and rejection tests against a local mock service
// ---------------------------------------------------------------------------

fn run_against(server: &Server, args: &[&str]) -> Output {
    let config = create_config_file(&server.url(), "rustfsadmin", "rustfsadmin");
    let output = common::s3m_command()
        .arg("--config")
        .arg(config.path())
        .args(args)
        .output()
        .expect("run s3m");
    drop(config);
    output
}

/// Mocks that fail the test (on `assert`) if the binary sends any request.
fn forbid_requests(server: &mut Server) -> Vec<mockito::Mock> {
    ["GET", "HEAD", "PUT", "POST", "DELETE"]
        .into_iter()
        .map(|method| {
            server
                .mock(method, Matcher::Any)
                .with_status(500)
                .expect(0)
                .create()
        })
        .collect()
}

fn requested_keys(body: &str) -> Vec<String> {
    body.split("<Key>")
        .skip(1)
        .filter_map(|rest| rest.split_once("</Key>").map(|(key, _)| key.to_string()))
        .collect()
}

fn delete_body_is(expected: &'static [&'static str]) -> impl Fn(&mockito::Request) -> bool {
    move |request| {
        let body = request.utf8_lossy_body().unwrap_or_default();
        requested_keys(&body) == expected
    }
}

#[test]
fn test_rm_rejects_invalid_targets_and_mode_combinations_without_requests() {
    let mut server = Server::new();
    let none = forbid_requests(&mut server);

    let cases: &[(&[&str], i32, &str)] = &[
        (&["rm", "s3/bucket"], 1, "file name missing"),
        (
            &["rm", "s3/bucket/p/", "-r", "--abort", "id"],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "s3/bucket/p/", "-r", "--version-id", "v1"],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "s3/bucket/p/", "-r", "--older-than", "1d"],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "s3/bucket/k", "--version-id", "v1", "-b"],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "s3/bucket/k", "--version-id", "v1", "--abort", "id"],
            2,
            "cannot be used with",
        ),
        (
            &[
                "rm",
                "s3/bucket/k",
                "--version-id",
                "v1",
                "--older-than",
                "1d",
            ],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "s3/bucket/k", "--bypass-governance", "-a", "id"],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "-b", "s3/bucket", "--older-than", "1d"],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "s3/bucket/k", "--abort", "id", "--older-than", "1d"],
            2,
            "cannot be used with",
        ),
        (
            &["rm", "s3/bucket/a/", "s3/bucket/b/", "--older-than", "1d"],
            1,
            "--older-than expects exactly one bucket or prefix target",
        ),
        (
            &["rm", "s3/bucket/a/", "s3/bucket/b/", "-r"],
            1,
            "--recursive expects exactly one prefix target",
        ),
        (
            &["rm", "s3/bucket/k", "s3/bucket"],
            1,
            "Object target missing key: s3/bucket",
        ),
        (
            &["rm", "s3/bucket/a", "s3/bucket/b", "--abort", "id"],
            1,
            "Abort multipart upload expects exactly one object target",
        ),
        (
            &["rm", "s3/bucket/k", "--older-than", "0d"],
            2,
            "Duration must be greater than zero",
        ),
        (
            &["rm", "s3/bucket/k", "--older-than", "999999999999999d"],
            2,
            "Duration is too large",
        ),
    ];

    for (args, code, message) in cases {
        let out = run_against(&server, args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(*code), "{args:?}: {stderr}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
        assert!(out.stdout.is_empty(), "{args:?}: {:?}", out.stdout);
    }
    for mock in none {
        mock.assert();
    }
}

/// A key that the URL would rewrite (a `.` or `..` segment, a tab, a line
/// break) is refused before any request, never sent as another key: `rm`
/// would delete `dir/file` for `dir/./file` (#113).
#[test]
fn test_rm_a_key_that_cannot_be_sent_as_it_is_sends_nothing() {
    let mut server = Server::new();
    let none = forbid_requests(&mut server);
    for key in ["dir/./file", "dir/../file", "dir/a\tb", "dir/a\nb"] {
        let target = format!("s3/bucket/{key}");
        for args in [
            vec!["rm", target.as_str()],
            vec!["rm", target.as_str(), "--version-id", "v1"],
            vec!["share", target.as_str()],
        ] {
            let out = run_against(&server, &args);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{args:?}: {stderr}");
            assert!(
                stderr.contains("cannot be sent as it is"),
                "{args:?}: {stderr}"
            );
            assert!(out.stdout.is_empty(), "{args:?}: {:?}", out.stdout);
        }
    }
    // The bucket too: `myb<TAB>` would be sent as `myb`.
    for args in [
        vec!["rm", "s3/myb\t/file"],
        vec!["rm", "-b", "s3/myb\n"],
        vec!["rm", "s3/my\rb/file", "--version-id", "v1"],
    ] {
        let out = run_against(&server, &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(
            stderr.contains("cannot be sent as it is"),
            "{args:?}: {stderr}"
        );
    }
    for mock in none {
        mock.assert();
    }
}

/// A version id names a version of one object: with more targets `rm`
/// refuses before sending anything, instead of dropping the version id and
/// deleting the current objects (#111).
#[test]
fn test_rm_version_id_takes_one_target_without_requests() {
    let mut server = Server::new();
    let none = forbid_requests(&mut server);
    for args in [
        ["rm", "s3/bucket/a", "s3/bucket/b", "--version-id", "v1"],
        ["rm", "s3/bucket/a", "s3/other/b", "--version-id", "v1"],
    ] {
        let out = run_against(&server, &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(
            stderr.contains("--version-id expects exactly one object target"),
            "{args:?}: {stderr}"
        );
        assert!(out.stdout.is_empty(), "{args:?}: {:?}", out.stdout);
    }
    for mock in none {
        mock.assert();
    }
}

const OLD: &str = "2000-01-01T00:00:00.000Z";
const FUTURE: &str = "2999-01-01T00:00:00.000Z";

fn list_page(entries: &[(&str, &str)]) -> String {
    let contents = entries.iter().fold(String::new(), |mut out, (key, modified)| {
        let _ = write!(
            out,
            "<Contents><Key>{key}</Key><LastModified>{modified}</LastModified><ETag>\"e\"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>"
        );
        out
    });
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bucket</Name><Prefix>logs/</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"#
    )
}

fn logs_listing(server: &mut Server, entries: &[(&str, &str)]) -> mockito::Mock {
    server
        .mock("GET", "/bucket")
        .match_query(Matcher::AllOf(vec![
            Matcher::UrlEncoded("list-type".into(), "2".into()),
            Matcher::UrlEncoded("prefix".into(), "logs/".into()),
            Matcher::UrlEncoded("max-keys".into(), "1000".into()),
        ]))
        .with_status(200)
        .with_header("content-type", "application/xml")
        .with_body(list_page(entries))
        .expect(1)
        .create()
}

#[test]
fn test_rm_older_than_deletes_only_aged_objects_in_one_batch() {
    let mut server = Server::new();
    let list = logs_listing(
        &mut server,
        &[
            ("logs/old-1", OLD),
            ("logs/fresh", FUTURE),
            ("logs/old-2", OLD),
        ],
    );
    let delete = server
        .mock("POST", "/bucket")
        .match_query(Matcher::UrlEncoded("delete".into(), String::new()))
        .match_request(delete_body_is(&["logs/old-1", "logs/old-2"]))
        .with_status(200)
        .with_body(r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult></DeleteResult>"#)
        .expect(1)
        .create();

    let out = run_against(&server, &["rm", "s3/bucket/logs/", "--older-than", "1d"]);

    assert!(out.status.success(), "{:?}", out);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "Matched 2 objects; deleted 2 objects.\n"
    );
    list.assert();
    delete.assert();
}

#[test]
fn test_rm_older_than_beyond_supported_dates_matches_nothing() {
    let mut server = Server::new();
    let list = logs_listing(&mut server, &[("logs/old-1", OLD)]);
    let delete = server
        .mock("POST", "/bucket")
        .match_query(Matcher::Any)
        .expect(0)
        .create();

    let out = run_against(
        &server,
        &["rm", "s3/bucket/logs/", "--older-than", "100000000d"],
    );

    assert!(out.status.success(), "{:?}", out);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "Matched 0 objects; deleted 0 objects.\n"
    );
    list.assert();
    delete.assert();
}

#[test]
fn test_rm_partial_delete_failure_names_failed_keys_and_stops() {
    let mut server = Server::new();
    let first = server
        .mock("POST", "/bucket-a")
        .match_query(Matcher::UrlEncoded("delete".into(), String::new()))
        .match_request(delete_body_is(&["k1", "k2"]))
        .with_status(200)
        .with_body(
            r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult><Deleted><Key>k1</Key></Deleted><Error><Key>k2</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error></DeleteResult>"#,
        )
        .expect(1)
        .create();
    let second = server
        .mock("POST", "/bucket-b")
        .match_query(Matcher::Any)
        .expect(0)
        .create();

    let out = run_against(
        &server,
        &["rm", "s3/bucket-a/k1", "s3/bucket-b/k3", "s3/bucket-a/k2"],
    );

    assert_eq!(out.status.code(), Some(1), "{:?}", out);
    assert!(out.stdout.is_empty(), "{:?}", out);
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(
            "DeleteObjects returned 1 object error(s):\n - k2: Access Denied (AccessDenied)"
        ),
        "{:?}",
        out
    );
    first.assert();
    second.assert();
}

/// `rm --version-id` looks the version up before deleting it, because a
/// delete of a version the key does not have is answered with success and
/// removes nothing (#109).
mod delete_version {
    use super::*;

    fn version(id: &str) -> Matcher {
        Matcher::UrlEncoded("versionId".into(), id.into())
    }

    /// The lookup of version `v1`, answered with `status` and `headers`.
    /// It never asks for the checksum.
    fn head(server: &mut Server, status: usize, headers: &[(&str, &str)]) -> mockito::Mock {
        let mut mock = server
            .mock("HEAD", "/bucket/dir/file.iso")
            .match_query(version("v1"))
            .match_header("x-amz-checksum-mode", Matcher::Missing)
            .with_status(status)
            .with_header("content-length", "3");
        for &(name, value) in headers {
            mock = mock.with_header(name, value);
        }
        mock.expect(1).create()
    }

    const NAMED: &[(&str, &str)] = &[("x-amz-version-id", "v1")];
    const MARKER: &[(&str, &str)] = &[("x-amz-version-id", "v1"), ("x-amz-delete-marker", "true")];

    fn delete(server: &mut Server, marker: bool, expect: usize) -> mockito::Mock {
        let mut mock = server
            .mock("DELETE", "/bucket/dir/file.iso")
            .match_query(version("v1"))
            .with_status(204)
            .with_header("x-amz-version-id", "v1");
        if marker {
            mock = mock.with_header("x-amz-delete-marker", "true");
        }
        mock.expect(expect).create()
    }

    /// The delete of version `v1`, answered with `204` and no version named.
    fn delete_unnamed(server: &mut Server, expect: usize) -> mockito::Mock {
        server
            .mock("DELETE", "/bucket/dir/file.iso")
            .match_query(version("v1"))
            .with_status(204)
            .expect(expect)
            .create()
    }

    fn rm(server: &Server) -> Output {
        run_against(
            server,
            &["rm", "s3/bucket/dir/file.iso", "--version-id", "v1"],
        )
    }

    /// The command fails with `message` and sends no delete.
    fn refused(status: usize, headers: &[(&str, &str)], message: &str) {
        let mut server = Server::new();
        let head = head(&mut server, status, headers);
        let delete = delete(&mut server, false, 0);
        let out = rm(&server);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{status} {headers:?}: {stderr}");
        assert!(stderr.contains(message), "{status} {headers:?}: {stderr}");
        assert!(out.stdout.is_empty(), "{:?}", out.stdout);
        head.assert();
        delete.assert();
    }

    /// The command deletes and prints `stdout`.
    fn deleted(status: usize, headers: &[(&str, &str)], marker: bool, stdout: &str) {
        let mut server = Server::new();
        let head = head(&mut server, status, headers);
        let delete = delete(&mut server, marker, 1);
        let out = rm(&server);
        assert!(
            out.status.success(),
            "{status} {headers:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout), stdout);
        head.assert();
        delete.assert();
    }

    #[test]
    fn a_version_the_key_does_not_have_is_not_reported_deleted() {
        refused(
            404,
            &[],
            "dir/file.iso: version v1 not found by a lookup; nothing deleted",
        );
    }

    #[test]
    fn a_version_that_is_there_is_deleted() {
        deleted(200, NAMED, false, "dir/file.iso: deleted version v1\n");
    }

    #[test]
    fn a_delete_marker_is_deleted_as_one() {
        deleted(
            405,
            MARKER,
            true,
            "dir/file.iso: deleted delete marker v1\n",
        );
        deleted(
            405,
            &[("x-amz-delete-marker", "true")],
            true,
            "dir/file.iso: deleted delete marker v1\n",
        );
    }

    /// An answer that does not name the version asked for may come from a
    /// server that did not look it up (one without versioning that ignores
    /// the version id): its delete could remove the current object.
    #[test]
    fn a_lookup_that_does_not_name_the_version_deletes_nothing() {
        let unnamed = "the lookup of version v1 answered";
        refused(200, &[], unnamed);
        refused(200, &[("x-amz-version-id", "v2")], unnamed);
        refused(200, MARKER, unnamed);
        refused(405, &[], unnamed);
        refused(405, &[("x-amz-version-id", "v1")], unnamed);
        refused(
            405,
            &[("x-amz-version-id", "v2"), ("x-amz-delete-marker", "true")],
            unnamed,
        );
    }

    /// No permission to look (403), or an SSE-C object that a HEAD without
    /// its key cannot see (400): the delete is sent, and says itself
    /// whether it may be done, but nothing confirms that it removed anything.
    #[test]
    fn a_version_that_cannot_be_looked_up_is_not_confirmed() {
        for status in [403, 400] {
            deleted(
                status,
                &[],
                false,
                "dir/file.iso: delete of version v1 sent; not confirmed (the version could not be looked up)\n",
            );
        }
    }

    #[test]
    fn a_failed_lookup_deletes_nothing() {
        for status in [202, 409] {
            refused(
                status,
                &[],
                &format!("could not look up version v1 (HTTP {status}); nothing deleted"),
            );
        }
    }

    /// Two different versions, or delete marker flags, in one answer name
    /// no one version.
    #[test]
    fn a_lookup_with_two_versions_deletes_nothing() {
        refused(
            200,
            &[("x-amz-version-id", "other"), ("x-amz-version-id", "v1")],
            "HeadObject answered with more than one x-amz-version-id",
        );
        refused(
            405,
            &[
                ("x-amz-version-id", "v1"),
                ("x-amz-delete-marker", "true"),
                ("x-amz-delete-marker", "false"),
            ],
            "HeadObject answered with more than one x-amz-delete-marker",
        );
    }

    /// A version or a flag that is there and cannot be read, or is blank,
    /// is not one that is absent: the `null` version is not taken from it.
    #[test]
    fn a_lookup_with_an_unreadable_version_deletes_nothing() {
        refused(
            200,
            &[("x-amz-version-id", "")],
            "HeadObject answered with an unreadable x-amz-version-id",
        );
        refused(
            405,
            &[
                ("x-amz-version-id", "v1"),
                ("x-amz-delete-marker", "true, false"),
            ],
            "HeadObject answered with an unreadable x-amz-delete-marker",
        );
    }

    /// The version found holding data cannot be a delete marker when it is
    /// deleted: such an answer confirms nothing.
    #[test]
    fn a_delete_that_contradicts_the_lookup_is_not_reported_done() {
        let mut server = Server::new();
        let head = head(&mut server, 200, NAMED);
        let delete = delete(&mut server, true, 1);
        let out = rm(&server);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("found holding data, answered for a delete marker; not confirmed"),
            "{stderr}"
        );
        assert!(out.stdout.is_empty(), "{:?}", out.stdout);
        head.assert();
        delete.assert();
    }

    /// A version found as a delete marker and deleted as one holding data
    /// (replaced in between, as the `null` version of a suspended bucket
    /// can be) is not reported as a delete marker deleted. A delete that
    /// gives no flag is taken as the lookup found it.
    #[test]
    fn a_marker_deleted_as_data_is_not_reported_done() {
        let mut server = Server::new();
        let head = head(&mut server, 405, MARKER);
        let delete = server
            .mock("DELETE", "/bucket/dir/file.iso")
            .match_query(version("v1"))
            .with_status(204)
            .with_header("x-amz-version-id", "v1")
            .with_header("x-amz-delete-marker", "false")
            .expect(1)
            .create();
        let out = rm(&server);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains(
                "found as a delete marker, answered for a version holding data; not confirmed"
            ),
            "{stderr}"
        );
        assert!(out.stdout.is_empty(), "{:?}", out.stdout);
        head.assert();
        delete.assert();

        deleted(
            405,
            MARKER,
            false,
            "dir/file.iso: deleted delete marker v1\n",
        );
    }

    /// A delete answered for another version says nothing of this one.
    #[test]
    fn a_delete_answered_for_another_version_is_not_reported_done() {
        let mut server = Server::new();
        let head = head(&mut server, 200, NAMED);
        let delete = server
            .mock("DELETE", "/bucket/dir/file.iso")
            .match_query(version("v1"))
            .with_status(204)
            .with_header("x-amz-version-id", "v2")
            .expect(1)
            .create();
        let out = rm(&server);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("the delete of version v1 answered for version v2; not confirmed"),
            "{stderr}"
        );
        assert!(out.stdout.is_empty(), "{:?}", out.stdout);
        head.assert();
        delete.assert();
    }

    /// An answer that names no version says only that something was deleted:
    /// `rm` reports the delete and does not claim the version it asked for
    /// (#135). A server that does not name the version it removed is not
    /// refused: the lookup found it before the delete was sent.
    #[test]
    fn a_delete_that_names_no_version_does_not_claim_it() {
        for (status, headers, message) in [
            (200, NAMED, "deleted, not confirmed as version v1"),
            (405, MARKER, "deleted, not confirmed as delete marker v1"),
        ] {
            let mut server = Server::new();
            let head = head(&mut server, status, headers);
            let delete = delete_unnamed(&mut server, 1);
            let out = rm(&server);
            assert!(out.status.success(), "{status} {headers:?}: {out:?}");
            assert_eq!(
                String::from_utf8_lossy(&out.stdout).as_ref(),
                format!("dir/file.iso: {message} (the answer named no version)\n").as_str(),
                "{status} {headers:?}"
            );
            head.assert();
            delete.assert();
        }
    }

    #[test]
    fn an_empty_version_id_sends_nothing() {
        let mut server = Server::new();
        let none = forbid_requests(&mut server);
        let out = run_against(
            &server,
            &["rm", "s3/bucket/dir/file.iso", "--version-id", ""],
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("--version-id cannot be empty"), "{stderr}");
        for mock in none {
            mock.assert();
        }
    }
}
