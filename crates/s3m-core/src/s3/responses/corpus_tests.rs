#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

//! Answers as the services send them (AWS documentation examples, Backblaze B2
//! examples, the R2 page of #78, `RustFS` captures), each with the result that
//! d03086a (before the vocabulary of a document was resolved) gave for it.
//! The `language-r2` and `local-s3-*` regressions instead use 0.29.0 (41b11bd). Every
//! `.xml` under `tests/fixtures/responses/<type>/` has the Debug form of its
//! result in the `.expected` file next to it.

use super::*;
use std::path::PathBuf;

type Fixture = (fn(&str) -> String, PathBuf, String);

fn read<T: serde::de::DeserializeOwned + std::fmt::Debug>(
    body: &str,
    root: Option<&str>,
) -> String {
    let read = match root {
        Some(root) => from_xml_root::<T>(body, root),
        None => from_s3_xml::<T>(body),
    };
    match read {
        Ok(read) => format!("Ok({read:?})"),
        // quick-xml 0.43 gave these two a variant of their own; the message is
        // the one recorded.
        Err(
            error @ (quick_xml::DeError::MissingField(_) | quick_xml::DeError::DuplicateField(_)),
        ) => format!("Err({:?})", quick_xml::DeError::Custom(error.to_string())),
        Err(error) => format!("Err({error:?})"),
    }
}

/// The reader of a fixtures directory, as the action that uses it calls it.
fn reader(directory: &str) -> fn(&str) -> String {
    match directory {
        "ListBucketResult" => |body| read::<ListBucketResult>(body, Some("ListBucketResult")),
        "ListVersionsResult" => |body| read::<ListVersionsResult>(body, Some("ListVersionsResult")),
        "ListPartsResult" => |body| read::<ListPartsResult>(body, Some("ListPartsResult")),
        "ListMultipartUploadsResult" => {
            |body| read::<ListMultipartUploadsResult>(body, Some("ListMultipartUploadsResult"))
        }
        "InitiateMultipartUploadResult" => |body| {
            read::<InitiateMultipartUploadResult>(body, Some("InitiateMultipartUploadResult"))
        },
        "CompleteMultipartUploadResult" => |body| {
            read::<CompleteMultipartUploadResult>(body, Some("CompleteMultipartUploadResult"))
        },
        "ErrorResponse" => |body| read::<ErrorResponse>(body, Some("Error")),
        "ObjectRetention" => |body| read::<ObjectRetention>(body, None),
        "ObjectLegalHold" => |body| read::<ObjectLegalHold>(body, None),
        "ObjectLockConfiguration" => |body| read::<ObjectLockConfiguration>(body, None),
        "ListAllMyBucketsResult" => |body| read::<ListAllMyBucketsResult>(body, None),
        "DeleteObjectsResult" => |body| read::<DeleteObjectsResult>(body, None),
        other => panic!("no reader for the fixtures directory {other}"),
    }
}

/// Every fixture: its reader, its path without extension and its body, read as
/// the actions read one (lossy UTF-8).
fn fixtures() -> Vec<Fixture> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/responses");
    let mut all = Vec::new();
    for directory in std::fs::read_dir(&root).unwrap() {
        let directory = directory.unwrap().path();
        let read = reader(directory.file_name().unwrap().to_str().unwrap());
        for file in std::fs::read_dir(&directory).unwrap() {
            let path = file.unwrap().path();
            if path.extension().is_some_and(|extension| extension == "xml") {
                let body = String::from_utf8_lossy(&std::fs::read(&path).unwrap()).into_owned();
                all.push((read, path.with_extension(""), body));
            }
        }
    }
    all.sort_by(|a, b| a.1.cmp(&b.1));
    all
}

#[test]
fn answers_of_the_services_read_as_they_did_before_the_vocabulary() {
    let all = fixtures();
    assert!(
        all.len() >= 60,
        "the corpus is missing: {} files",
        all.len()
    );
    for (read, path, body) in all {
        let expected = std::fs::read_to_string(path.with_extension("expected"))
            .unwrap_or_else(|error| panic!("{}: no expected result: {error}", path.display()));
        assert_eq!(
            read(&body),
            expected.trim_end(),
            "{} reads differently",
            path.display()
        );
    }
}

const UNFINISHED_COMMENT: &str = "<!--end";

#[test]
fn unnamed_readers_keep_0290_trailing_byte_behavior() {
    // Full results recorded from the direct readers in 0.29.0 (41b11bd).
    let cases = [
        (
            "ObjectRetention",
            "<Retention><Mode>COMPLIANCE</Mode></Retention>",
            r#"Ok(ObjectRetention { mode: Some("COMPLIANCE"), retain_until_date: None })"#,
        ),
        (
            "ObjectLegalHold",
            "<LegalHold><Status>ON</Status></LegalHold>",
            r#"Ok(ObjectLegalHold { status: Some("ON") })"#,
        ),
        (
            "ObjectLockConfiguration",
            "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
            r#"Ok(ObjectLockConfiguration { object_lock_enabled: Some("Enabled"), rule: None })"#,
        ),
        (
            "ListAllMyBucketsResult",
            "<ListAllMyBucketsResult><Buckets/></ListAllMyBucketsResult>",
            r"Ok(ListAllMyBucketsResult { owner: None, buckets: Buckets { bucket: [] }, continuation_token: None })",
        ),
        (
            "DeleteObjectsResult",
            "<DeleteResult/>",
            r"Ok(DeleteObjectsResult { deleted: [], errors: [] })",
        ),
    ];
    let mut failures = Vec::new();
    for (kind, body, expected) in cases {
        let read = reader(kind);
        for suffix in ["", "<!--end-->", UNFINISHED_COMMENT, "trailing text"] {
            let actual = read(&format!("{body}{suffix}"));
            if actual != expected {
                failures.push(format!(
                    "{kind} with suffix {suffix:?}: {actual} != {expected}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn unnamed_corpus_answers_keep_0290_results_with_an_unfinished_trailing_comment() {
    // The review replayed these exact responses with the same seven-byte suffix.
    let cases = [
        ("ObjectRetention", "GetObjectRetention-1"),
        ("ObjectLegalHold", "GetObjectLegalHold-1"),
        ("ObjectLockConfiguration", "GetObjectLockConfiguration-1"),
        ("ListAllMyBucketsResult", "ListBuckets-11"),
        ("DeleteObjectsResult", "DeleteObjects-16"),
    ];
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/responses");
    let mut failures = Vec::new();
    for (kind, name) in cases {
        let path = root.join(kind).join(name);
        let mut bytes = std::fs::read(path.with_extension("xml")).unwrap();
        bytes.extend_from_slice(UNFINISHED_COMMENT.as_bytes());
        let expected = std::fs::read_to_string(path.with_extension("expected")).unwrap();
        let actual = reader(kind)(&String::from_utf8_lossy(&bytes));
        if actual != expected.trim_end() {
            failures.push(format!(
                "{name} with suffix {UNFINISHED_COMMENT:?}: {actual} != {}",
                expected.trim_end()
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
