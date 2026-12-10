#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::unnecessary_wraps
)]

use super::tests::on_next_body_open;
use super::*;
use crate::{
    s3::{Credentials, Region},
    stream::{
        db::Db,
        upload_default::{UploadRequest, upload},
    },
};
use base64ct::{Base64, Encoding};
use mockito::Matcher;
use secrecy::SecretString;
use std::{
    fs, io,
    path::PathBuf,
    time::{Duration, UNIX_EPOCH},
};

#[tokio::test]
async fn put_object_checks_the_source_after_a_server_digest_rejection() {
    for (code, checked, rewrite) in [
        ("BadDigest", false, true),
        ("BadDigest", true, false),
        ("XAmzContentSHA256Mismatch", true, false),
    ] {
        assert_digest_rejection(code, checked, rewrite).await;
    }
}

async fn assert_digest_rejection(code: &str, checked: bool, rewrite: bool) {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("body");
    fs::write(&file, "original").unwrap();
    let reject = server
        .mock("PUT", "/bucket/key")
        .match_header(
            "content-md5",
            Base64::encode_string(&md5::compute(b"original").0).as_str(),
        )
        .match_body(if rewrite { "changed!" } else { "original" })
        .with_status(400)
        .with_body(format!("<Error><Code>{code}</Code></Error>"))
        .create_async()
        .await;

    if rewrite {
        let path = file.clone();
        on_next_body_open(move || fs::write(path, "changed!").unwrap());
    }
    let action = PutObject::new("key", &file, None, None, None, None, None);
    let options = RequestOptions::default();
    let result = if checked {
        let digest = blake3::hash(b"original").to_hex();
        action
            .request_checked(&s3, options, 8, digest.as_str(), &mut false)
            .await
            .map(|(headers, _)| headers)
    } else {
        action.request(&s3, options).await
    };

    reject.assert_async().await;
    let error = result.unwrap_err();
    assert_eq!(error.code(), Some(code));
}

fn loopback_s3(endpoint: String) -> S3 {
    loopback_s3_with_signing(endpoint, false)
}

fn loopback_s3_with_signing(endpoint: String, no_sign_request: bool) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        no_sign_request,
    )
}

fn sha256_of(bytes: &[u8]) -> Checksum {
    let mut checksum = Checksum::new(ChecksumAlgorithm::Sha256);
    checksum.digest(bytes).unwrap();
    checksum
}

fn unsigned_upload<'a>(
    s3: &'a S3,
    file: &'a Path,
    db: &'a Db,
    blake3: &'a str,
    checksum: Checksum,
) -> UploadRequest<'a> {
    UploadRequest {
        s3,
        key: "key",
        file,
        file_size: 8,
        file_mtime: None,
        file_blake3: blake3,
        sdb: db,
        acl: None,
        meta: None,
        quiet: true,
        additional_checksum: Some(checksum),
        globals: RequestOptions {
            retries: 2,
            ..RequestOptions::default()
        },
    }
}

#[tokio::test]
async fn unsigned_put_derives_its_checksum_from_the_verified_read_on_every_attempt() {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3_with_signing(server.url(), true);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("body");
    fs::write(&file, "original").unwrap();
    let blake3 = blake3::hash(b"original").to_hex();
    let db = Db::new(&s3, "key", blake3.as_str(), 0, dir.path()).unwrap();
    let expected = sha256_of(b"original");
    let response = |server: &mut mockito::Server, status| {
        server
            .mock("PUT", "/bucket/key")
            .match_header("authorization", Matcher::Missing)
            .match_header("content-md5", Matcher::Missing)
            .match_header("x-amz-content-sha256", Matcher::Missing)
            .match_header("x-amz-checksum-sha256", expected.checksum.as_str())
            .match_body("original")
            .with_status(status)
            .with_header("ETag", "\"original\"")
            .expect(1)
    };
    let throttled = response(&mut server, 503).create_async().await;
    let stored = response(&mut server, 200).create_async().await;

    let request = unsigned_upload(&s3, &file, &db, blake3.as_str(), sha256_of(b"changed!"));
    let report = upload(request)
        .await
        .expect("both attempts must send SHA-256 from the BLAKE3-verified read");
    assert!(report.contains(&expected.report()), "{report}");
    assert_eq!(db.cached_etag().unwrap().as_deref(), Some("\"original\""));
    throttled.assert_async().await;
    stored.assert_async().await;
}

#[tokio::test]
async fn unsigned_put_with_checksum_rejects_a_flip_after_signing_without_caching() {
    assert_unsigned_flip_is_rejected(true).await;
}

#[tokio::test]
async fn unsigned_put_rejects_a_flip_even_when_the_peer_ignores_checksum_headers() {
    assert_unsigned_flip_is_rejected(false).await;
}

async fn assert_unsigned_flip_is_rejected(validates_checksum: bool) {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3_with_signing(server.url(), true);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("body");
    let blake3 = blake3::hash(b"original").to_hex();
    let db = Db::new(&s3, "key", blake3.as_str(), 0, dir.path()).unwrap();
    let mtime = UNIX_EPOCH + Duration::from_secs(10);

    // Reproduce the old extra-checksum read seeing different bytes from BLAKE3.
    fs::write(&file, "changed!").unwrap();
    let mut checksum = Checksum::new(ChecksumAlgorithm::Sha256);
    checksum.calculate(&file).await.unwrap();
    let match_checksum = if validates_checksum {
        Matcher::Exact(checksum.checksum.clone())
    } else {
        Matcher::Any
    };
    let otherwise_accepted = server
        .mock("PUT", "/bucket/key")
        .match_header("authorization", Matcher::Missing)
        .match_header("x-amz-checksum-sha256", match_checksum)
        .match_body("changed!")
        .with_status(200)
        .with_header("ETag", "\"changed\"")
        .expect(0)
        .create_async()
        .await;
    let bad_digest = if validates_checksum {
        Some(
            server
                .mock("PUT", "/bucket/key")
                .match_header(
                    "x-amz-checksum-sha256",
                    sha256_of(b"original").checksum.as_str(),
                )
                .match_body("changed!")
                .with_status(400)
                .with_body("<Error><Code>BadDigest</Code></Error>")
                .expect(0)
                .create_async()
                .await,
        )
    } else {
        None
    };

    fs::write(&file, "original").unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    let path = file.clone();
    on_next_body_open(move || {
        fs::write(&path, "changed!").unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
    });

    let request = unsigned_upload(&s3, &file, &db, blake3.as_str(), checksum);
    let error = upload(request)
        .await
        .expect_err("an unsigned PUT must fail when the body flips after signing");
    assert!(
        error.to_string().contains(
            "the file changed during the upload: BLAKE3 checksum changed since it was read"
        ),
        "{error}"
    );
    assert!(db.cached_etag().unwrap().is_none());
    otherwise_accepted.assert_async().await;
    if let Some(bad_digest) = bad_digest {
        bad_digest.assert_async().await;
    }
}

#[tokio::test]
async fn a_short_body_is_a_local_read_error_and_is_never_retried() {
    assert_local_read_failure(io::ErrorKind::UnexpectedEof, |path| {
        fs::write(path, "part").unwrap();
    })
    .await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_local_body_read_error_is_never_retried() {
    assert_local_read_failure(io::ErrorKind::IsADirectory, |path| {
        fs::remove_file(&path).unwrap();
        fs::create_dir(path).unwrap();
    })
    .await;
}

async fn assert_local_read_failure(
    expected: io::ErrorKind,
    change_after_signing: impl FnOnce(PathBuf) + 'static,
) {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("body");
    fs::write(&file, "original").unwrap();
    let file_blake3 = blake3::hash(b"original").to_hex();
    let db = Db::new(&s3, "key", file_blake3.as_str(), 0, dir.path()).unwrap();
    let unexpected = server
        .mock("PUT", "/bucket/key")
        .with_header("etag", "\"wrong\"")
        .expect(0)
        .create_async()
        .await;

    let path = file.clone();
    on_next_body_open(move || change_after_signing(path));
    let request = UploadRequest {
        s3: &s3,
        key: "key",
        file: &file,
        file_size: 8,
        file_mtime: None,
        file_blake3: file_blake3.as_str(),
        sdb: &db,
        acl: None,
        meta: None,
        quiet: true,
        additional_checksum: None,
        globals: RequestOptions {
            retries: 2,
            ..RequestOptions::default()
        },
    };
    let error = tokio::time::timeout(Duration::from_secs(10), upload(request))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Io(error))
            if error.kind() == expected),
        "{error:?}"
    );
    assert!(db.cached_etag().unwrap().is_none());
    unexpected.assert_async().await;
}
