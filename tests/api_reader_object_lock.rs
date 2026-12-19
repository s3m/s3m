//! Library-API tests of uploads from readers into buckets with Object Lock,
//! through the public `s3m_core` API alone, against `RustFS`. AWS requires a
//! checksum on an upload that gets a retention; `RustFS` does not enforce that
//! rule, so these tests show that the requests are taken and the objects
//! protected, not that AWS takes them.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::missing_panics_doc
)]

mod common;

use common::{RustFSContext, owned_bucket::OwnedBucket};
use s3m_core::{
    Credentials, ObjectLock, ObjectLockMode, Region, RequestOptions, S3,
    s3::{
        actions::{
            CompleteMultipartUpload, CreateBucket, CreateMultipartUpload, GetObjectLegalHold,
            GetObjectRetention, Part, PutObjectLegalHold, PutObjectLockConfiguration,
            PutObjectReader, UploadPartReader,
        },
        checksum::{Checksum, ChecksumAlgorithm},
    },
};
use secrecy::SecretString;
use std::{collections::BTreeMap, io::Cursor};

fn client(rustfs: &RustFSContext, bucket: &str) -> S3 {
    let credentials = Credentials::new(
        rustfs.access_key(),
        &SecretString::new(rustfs.secret_key().to_string().into()),
    );
    let region = Region::custom("us-east-1", rustfs.endpoint().to_string());
    S3::new(&credentials, &region, Some(bucket.to_string()), false)
}

/// Bytes that are not text, of `len` bytes.
fn content(len: usize) -> Vec<u8> {
    (0..len).map(|at| u8::try_from(at % 251).unwrap()).collect()
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes);
    digest.as_ref().try_into().unwrap()
}

/// A new bucket with Object Lock, on the disposable service that owns its
/// COMPLIANCE data.
async fn locked_bucket<'a>(rustfs: &'a RustFSContext, label: &str) -> (OwnedBucket<'a>, S3) {
    let bucket = OwnedBucket::retained(rustfs, label);
    let s3 = client(rustfs, &bucket.name);
    CreateBucket::new("private", true)
        .request(&s3)
        .await
        .expect("create a bucket with Object Lock");
    (bucket, s3)
}

async fn retention_of(s3: &S3, key: &str) -> (Option<String>, Option<String>) {
    let retention = GetObjectRetention::new(key, None)
        .request(s3)
        .await
        .expect("get the object's retention");
    (retention.mode, retention.retain_until_date)
}

/// On a bucket with a COMPLIANCE default retention, an upload from a reader
/// that sends its checksum is stored and takes the retention: by a single PUT,
/// also as a create (`If-None-Match: *`), and in parts of an upload created for
/// SHA-256 checksums (#130).
#[tokio::test]
async fn a_reader_upload_with_its_checksum_takes_the_default_retention() {
    let rustfs = RustFSContext::get_or_start().await;
    let (_bucket, s3) = locked_bucket(&rustfs, "reader-default-retention").await;
    PutObjectLockConfiguration::new(ObjectLockMode::Compliance, Some(1), None)
        .request(&s3)
        .await
        .expect("set a COMPLIANCE default retention");
    let options = RequestOptions::default();
    let bytes = content(1000);
    let digest = sha256(&bytes);

    PutObjectReader::new("single", Cursor::new(bytes.clone()), 1000, digest)
        .checksum_sha256()
        .request(&s3, &options)
        .await
        .expect("put with a checksum");
    PutObjectReader::new("created", Cursor::new(bytes.clone()), 1000, digest)
        .if_none_match()
        .checksum_sha256()
        .request(&s3, &options)
        .await
        .expect("create with a checksum");

    let sha256_upload = || Some(Checksum::new(ChecksumAlgorithm::Sha256));
    let upload_id = CreateMultipartUpload::new("parts", None, None, sha256_upload(), None)
        .request(&s3)
        .await
        .expect("create an upload for SHA-256 checksums")
        .upload_id;
    let etag = UploadPartReader::new(
        "parts",
        &upload_id,
        1,
        Cursor::new(bytes.clone()),
        1000,
        digest,
    )
    .checksum_sha256()
    .request(&s3, &options)
    .await
    .expect("upload a part with its checksum");
    let mut checksum = Checksum::new(ChecksumAlgorithm::Sha256);
    checksum.digest(&bytes).expect("the part's checksum");
    let part = Part {
        etag,
        number: 1,
        checksum: Some(checksum),
    };
    CompleteMultipartUpload::new(
        "parts",
        &upload_id,
        BTreeMap::from([(1, part)]),
        sha256_upload(),
    )
    .request(&s3)
    .await
    .expect("complete the upload");

    for key in ["single", "created", "parts"] {
        let (mode, until) = retention_of(&s3, key).await;
        assert_eq!(mode.as_deref(), Some("COMPLIANCE"), "{key}");
        assert!(until.is_some_and(|date| !date.is_empty()), "{key}");
    }
}

/// An upload from a reader carries an Object Lock of its own: a COMPLIANCE
/// retention, read back with its mode and the same instant, and, with a
/// create, a governance retention and then a legal hold, merged into one lock
/// and kept by an empty lock given after them: both read back, the hold as on
/// and then released (#132).
#[tokio::test]
async fn a_reader_upload_carries_its_own_object_lock() {
    // A whole second a day from now, in UTC: always in the future, short.
    let until = jiff::Timestamp::now()
        .checked_add(jiff::SignedDuration::from_hours(24))
        .and_then(|until| until.round(jiff::Unit::Second))
        .expect("a retain-until date");
    let rustfs = RustFSContext::get_or_start().await;
    let (_bucket, s3) = locked_bucket(&rustfs, "reader-object-lock").await;
    let options = RequestOptions::default();
    let bytes = content(1000);
    let digest = sha256(&bytes);

    let retention = ObjectLock {
        retention: Some((ObjectLockMode::Compliance, until.to_string())),
        legal_hold: None,
    };
    PutObjectReader::new("retained", Cursor::new(bytes.clone()), 1000, digest)
        .object_lock(retention)
        .request(&s3, &options)
        .await
        .expect("put with a retention");
    let (mode, until_read) = retention_of(&s3, "retained").await;
    assert_eq!(mode.as_deref(), Some("COMPLIANCE"));
    let read = until_read.expect("a retain-until date");
    assert_eq!(
        read.parse::<jiff::Timestamp>().expect("an RFC 3339 date"),
        until,
        "{read}"
    );

    let governance = ObjectLock {
        retention: Some((ObjectLockMode::Governance, until.to_string())),
        legal_hold: None,
    };
    let hold = ObjectLock {
        retention: None,
        legal_hold: Some(true),
    };
    PutObjectReader::new("held", Cursor::new(bytes), 1000, digest)
        .object_lock(governance)
        .object_lock(hold)
        .object_lock(ObjectLock::default())
        .if_none_match()
        .request(&s3, &options)
        .await
        .expect("create with a legal hold");
    let status = GetObjectLegalHold::new("held", None)
        .request(&s3)
        .await
        .expect("get the legal hold")
        .status;
    assert_eq!(status.as_deref(), Some("ON"));
    let (mode, until_read) = retention_of(&s3, "held").await;
    assert_eq!(mode.as_deref(), Some("GOVERNANCE"));
    let read = until_read.expect("the retention kept next to the hold");
    assert_eq!(
        read.parse::<jiff::Timestamp>().expect("an RFC 3339 date"),
        until,
        "{read}"
    );
    PutObjectLegalHold::new("held", false, None)
        .request(&s3)
        .await
        .expect("release the legal hold");
}
