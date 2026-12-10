//! Library-API tests of object writes and reads through the public `s3m_core`
//! API alone, against `RustFS`: what a program that stores objects of its own
//! (as the `backup` tool does) relies on.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::missing_panics_doc
)]

mod common;

use common::{RustFSContext, owned_bucket::OwnedBucket};
use futures::TryStreamExt;
use s3m_core::{
    Credentials, Region, RequestOptions, S3,
    s3::actions::{
        AbortMultipartUpload, CompleteMultipartUpload, CreateMultipartUpload, GetObject, ListParts,
        Part, PutObject, PutObjectReader, UploadPartReader,
    },
};
use secrecy::SecretString;
use std::{
    collections::BTreeMap,
    io::{Cursor, Seek, Write},
};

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

async fn object(s3: &S3, key: &str) -> Vec<u8> {
    let response = GetObject::new(key, None)
        .request(s3, &RequestOptions::default())
        .await
        .expect("get the object");
    body_of(response).await
}

async fn body_of(response: reqwest::Response) -> Vec<u8> {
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

/// A create succeeds where no object is, and is refused, with nothing changed,
/// where one is: from a reader and from a path alike.
#[tokio::test]
async fn an_object_is_created_only_where_none_is() {
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "create").await;
    let s3 = client(&rustfs, &bucket.name);
    let options = RequestOptions::default();

    let first = content(2048);
    PutObjectReader::new("key", Cursor::new(first.clone()), 2048, sha256(&first))
        .if_none_match()
        .request(&s3, &options)
        .await
        .expect("create where nothing is");

    let second = content(100);
    let error = PutObjectReader::new("key", Cursor::new(second.clone()), 100, sha256(&second))
        .if_none_match()
        .request(&s3, &options)
        .await
        .expect_err("a second create from a reader replaced the object");
    assert!(error.is_precondition_failed(), "{error}");

    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &second).unwrap();
    let error = PutObject::new("key", file.path(), None, None, None, None, None)
        .if_none_match()
        .request(&s3, options.clone())
        .await
        .expect_err("a second create from a path replaced the object");
    assert!(error.is_precondition_failed(), "{error}");
    assert_eq!(object(&s3, "key").await, first);

    // Without the condition, an upload replaces the object, as before.
    PutObject::new("key", file.path(), None, None, None, None, None)
        .request(&s3, options)
        .await
        .expect("replace without the condition");
    assert_eq!(object(&s3, "key").await, second);
}

/// A range gives exactly its bytes, at the start, in the middle and at the end
/// of an object, up to its end when it is open or ends past it; one that starts
/// past its end is `416` / `InvalidRange`.
#[tokio::test]
async fn a_range_of_an_object_is_read() {
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "range").await;
    let s3 = client(&rustfs, &bucket.name);
    let options = RequestOptions::default();
    let all = content(300 * 1024 + 5);
    let length = u64::try_from(all.len()).unwrap();
    PutObjectReader::new("key", Cursor::new(all.clone()), length, sha256(&all))
        .request(&s3, &options)
        .await
        .expect("upload");

    for range in [0..1, 0..10, 1000..200_000, length - 7..length, 0..length] {
        let response = GetObject::new("key", None)
            .range(range.clone())
            .unwrap()
            .request(&s3, &options)
            .await
            .expect("get a range");
        let wanted = all
            .get(usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap())
            .unwrap();
        assert_eq!(body_of(response).await, wanted, "{range:?}");
    }
    let tail = all.get(all.len() - 7..).unwrap();
    for get in [
        GetObject::new("key", None).range(length - 7..),
        GetObject::new("key", None).range(length - 7..length + 100),
    ] {
        let response = get
            .unwrap()
            .request(&s3, &options)
            .await
            .expect("get the tail");
        assert_eq!(body_of(response).await, tail);
    }

    let error = GetObject::new("key", None)
        .range(length..length + 10)
        .unwrap()
        .request(&s3, &options)
        .await
        .expect_err("a range past the end was read");
    assert_eq!(error.status(), Some(416), "{error}");
    assert_eq!(error.code(), Some("InvalidRange"), "{error}");
}

/// Upload `all` under `key` in parts of `part` bytes, each from a reader of a
/// known length and digest, and complete it, only where no object is when
/// `create` is set. Gives the completion's result, with the upload id.
async fn multipart(
    s3: &S3,
    key: &str,
    all: &[u8],
    part: usize,
    create: bool,
) -> (String, Result<(), s3m_core::Error>) {
    let options = RequestOptions::default();
    let upload_id = CreateMultipartUpload::new(key, None, None, None, None)
        .request(s3)
        .await
        .expect("create the upload")
        .upload_id;
    let mut parts = BTreeMap::new();
    for (index, bytes) in all.chunks(part).enumerate() {
        let number = u16::try_from(index + 1).unwrap();
        let length = u64::try_from(bytes.len()).unwrap();
        let etag = UploadPartReader::new(
            key,
            &upload_id,
            number,
            Cursor::new(bytes.to_vec()),
            length,
            sha256(bytes),
        )
        .request(s3, &options)
        .await
        .expect("upload a part");
        parts.insert(
            number,
            Part {
                etag,
                number,
                checksum: None,
            },
        );
    }
    let mut complete = CompleteMultipartUpload::new(key, &upload_id, parts, None);
    if create {
        complete = complete.if_none_match();
    }
    let completed = complete.request(s3).await.map(|_| ());
    (upload_id, completed)
}

/// An object is uploaded in parts, each from a reader, and completed only
/// where no object is: a second completion at its key is refused with `412`
/// and leaves the first object as it was.
#[tokio::test]
async fn a_multipart_object_is_created_only_where_none_is() {
    const PART: usize = 5 << 20;
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "multipart").await;
    let s3 = client(&rustfs, &bucket.name);

    let first = content(2 * PART + 1000);
    let (_, completed) = multipart(&s3, "key", &first, PART, true).await;
    completed.expect("complete the first upload");
    assert_eq!(object(&s3, "key").await, first);

    let mut second = content(PART + 10);
    second.reverse();
    let (upload_id, completed) = multipart(&s3, "key", &second, PART, true).await;
    let error = completed.expect_err("a second object was completed at the key");
    assert!(error.is_precondition_failed(), "{error}");
    assert_eq!(object(&s3, "key").await, first);
    // Its parts are dropped; an upload the server aborted already is fine.
    AbortMultipartUpload::new("key", &upload_id)
        .request_if_open(&s3)
        .await
        .expect("abort the refused upload");
}

/// The parts of an upload are listed with no object data sent, a page at a
/// time; an upload the server does not have is `NoSuchUpload` (#116).
#[tokio::test]
async fn the_parts_of_an_upload_are_listed() {
    const PART: usize = 5 << 20;
    let rustfs = RustFSContext::get_or_start().await;
    let bucket = OwnedBucket::create(&rustfs, "listparts").await;
    let s3 = client(&rustfs, &bucket.name);
    let options = RequestOptions::default();
    let key = "dir/key";
    let upload_id = CreateMultipartUpload::new(key, None, None, None, None)
        .request(&s3)
        .await
        .expect("create the upload")
        .upload_id;
    let all = content(PART + 10);
    for (index, bytes) in all.chunks(PART).enumerate() {
        UploadPartReader::new(
            key,
            &upload_id,
            u16::try_from(index + 1).unwrap(),
            Cursor::new(bytes.to_vec()),
            u64::try_from(bytes.len()).unwrap(),
            sha256(bytes),
        )
        .request(&s3, &options)
        .await
        .expect("upload a part");
    }

    let mut first = ListParts::new(key, &upload_id);
    first.max_parts = Some("1".to_string());
    let page = first.request(&s3).await.expect("list the first part");
    assert_eq!(page.upload_id, upload_id);
    assert!(page.is_truncated);
    let parts = page.part.expect("a part");
    let [part] = parts.as_slice() else {
        panic!("{parts:?}")
    };
    assert_eq!((part.part_number, part.size), (1, PART as u64));

    let mut rest = ListParts::new(key, &upload_id);
    rest.part_number_marker = page.next_part_number_marker;
    let page = rest.request(&s3).await.expect("list the other parts");
    assert!(!page.is_truncated);
    let parts = page.part.expect("a part");
    let [part] = parts.as_slice() else {
        panic!("{parts:?}")
    };
    assert_eq!((part.part_number, part.size), (2, 10));

    AbortMultipartUpload::new(key, &upload_id)
        .request_if_open(&s3)
        .await
        .expect("abort the upload");
    let error = ListParts::new(key, &upload_id)
        .request(&s3)
        .await
        .expect_err("an aborted upload was listed");
    assert_eq!(error.status(), Some(404), "{error}");
    assert_eq!(error.code(), Some("NoSuchUpload"), "{error}");
}
