//! Library-API tests of object writes and reads through the public `s3m_core`
//! API alone, against `RustFS`: what a program that stores objects of its own
//! (as the `backup` tool does) relies on.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::missing_panics_doc)]

mod common;

use common::{RustFSContext, owned_bucket::OwnedBucket};
use futures::TryStreamExt;
use s3m_core::{
    Credentials, Region, RequestOptions, S3,
    s3::actions::{GetObject, PutObjectReader},
};
use secrecy::SecretString;
use std::io::{Cursor, Seek, Write};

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
    let digest = ring::digest::digest(&ring::digest::SHA256, bytes);
    digest.as_ref().try_into().unwrap()
}

async fn object(s3: &S3, key: &str) -> Vec<u8> {
    let response = GetObject::new(key, None)
        .request(s3, &RequestOptions::default())
        .await
        .expect("get the object");
    response
        .bytes_stream()
        .try_fold(Vec::new(), |mut all, chunk| async move {
            all.extend_from_slice(&chunk);
            Ok(all)
        })
        .await
        .expect("read the object")
}

/// An object is uploaded from memory, and from a file that has no name (an
/// unlinked temporary file, which no path leads to), read once as it is sent.
#[tokio::test]
async fn an_object_is_uploaded_from_a_reader() {
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "reader").await;
    let s3 = client(&rustfs, &bucket.name);

    let small = content(1000);
    PutObjectReader::new("small", Cursor::new(small.clone()), 1000, sha256(&small))
        .request(&s3, &RequestOptions::default())
        .await
        .expect("upload from memory");
    assert_eq!(object(&s3, "small").await, small);

    let large = content(5 * 1024 * 1024 + 3);
    let mut unnamed = tempfile::tempfile().unwrap();
    unnamed.write_all(&large).unwrap();
    unnamed.rewind().unwrap();
    let length = u64::try_from(large.len()).unwrap();
    PutObjectReader::new(
        "dir/large",
        tokio::fs::File::from_std(unnamed),
        length,
        sha256(&large),
    )
    .request(&s3, &RequestOptions::default())
    .await
    .expect("upload from an unnamed file");
    assert_eq!(object(&s3, "dir/large").await, large);
}

/// A body whose SHA-256 is not the one it was signed with is refused, and
/// nothing is stored under its key.
#[tokio::test]
async fn a_body_that_is_not_its_digest_is_refused() {
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "digest").await;
    let s3 = client(&rustfs, &bucket.name);

    let body = content(4096);
    let error = PutObjectReader::new("key", Cursor::new(body), 4096, sha256(b"another"))
        .request(&s3, &RequestOptions::default())
        .await
        .expect_err("a body of another digest is stored");
    // AWS answers `XAmzContentSHA256Mismatch`; RustFS `BadDigest`, which the
    // path-based `PutObject` takes for the same refusal.
    assert!(
        matches!(
            error.code(),
            Some("XAmzContentSHA256Mismatch" | "BadDigest")
        ),
        "{error}"
    );
    let missing = GetObject::new("key", None)
        .request(&s3, &RequestOptions::default())
        .await
        .expect_err("an object was stored");
    assert!(missing.is_not_found(), "{missing}");
}
