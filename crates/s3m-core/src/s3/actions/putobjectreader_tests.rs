use super::PutObjectReader;
use crate::s3::{
    Credentials, Region, RequestOptions, S3,
    actions::Action,
    object_lock::{ObjectLock, ObjectLockMode},
};
use anyhow::{Result, ensure};
use base64ct::{Base64, Encoding};
use secrecy::SecretString;
use std::{collections::BTreeMap, fmt::Write as _, io::Cursor};
use tokio::io::{AsyncRead, AsyncReadExt as _};

fn loopback_s3(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

/// Bytes that are not text, longer than several chunks of the framing size.
fn body(len: usize) -> Vec<u8> {
    (0..len)
        .map(|at| u8::try_from(at % 251).unwrap_or_default())
        .collect()
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes);
    let mut out = [0; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

#[tokio::test]
async fn sends_the_body_once_signed_with_the_given_length_and_digest() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let bytes = body(300 * 1024 + 7);
    let digest = sha256(&bytes);
    let put = server
        .mock("PUT", "/bucket/dir/key")
        .match_header("x-amz-content-sha256", hex(&digest).as_str())
        .match_header("content-length", bytes.len().to_string().as_str())
        .match_header(
            "authorization",
            mockito::Matcher::Regex("x-amz-content-sha256".into()),
        )
        .match_header("x-amz-checksum-sha256", mockito::Matcher::Missing)
        .match_body(bytes.clone())
        .with_header("ETag", "\"etag\"")
        .create_async()
        .await;

    let length = u64::try_from(bytes.len())?;
    let action = PutObjectReader::new("dir/key", Cursor::new(bytes), length, digest);
    let report = action.request(&s3, &RequestOptions::default()).await?;

    put.assert_async().await;
    ensure!(report.get("ETag").map(String::as_str) == Some("\"etag\""));
    Ok(())
}

/// The headers `action` is signed with, without the date and the
/// authorization, and the names it signs (`SignedHeaders`).
fn signed(
    action: &impl Action,
    s3: &S3,
    digest: &[u8; 32],
    length: usize,
) -> Result<(BTreeMap<String, String>, String)> {
    let (_, mut headers) = action.sign(s3, digest, None, Some(length))?;
    let authorization = headers.remove("authorization").unwrap_or_default();
    headers.remove("x-amz-date");
    let names = authorization
        .split("SignedHeaders=")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .unwrap_or_default()
        .to_string();
    Ok((headers, names))
}

/// Without the opt-ins, a signed upload is what it was before them: no
/// checksum, no algorithm, no Object Lock, the same signed names (#130, #132).
/// An empty Object Lock sets nothing, so it sends nothing either.
#[test]
fn a_plain_signed_upload_is_unchanged() -> Result<()> {
    let s3 = loopback_s3("http://127.0.0.1:9".to_string());
    let digest = sha256(b"abc");
    let (headers, names) = signed(
        &PutObjectReader::new("key", Cursor::new(Vec::new()), 3, digest),
        &s3,
        &digest,
        3,
    )?;
    ensure!(
        names == "content-length;host;user-agent;x-amz-content-sha256;x-amz-date",
        "{names}"
    );
    ensure!(
        headers.keys().map(String::as_str).collect::<Vec<_>>()
            == [
                "content-length",
                "host",
                "user-agent",
                "x-amz-content-sha256"
            ],
        "{headers:?}"
    );
    ensure!(headers.get("x-amz-content-sha256") == Some(&hex(&digest)));

    let empty = PutObjectReader::new("key", Cursor::new(Vec::new()), 3, digest)
        .object_lock(ObjectLock::default());
    ensure!(signed(&empty, &s3, &digest, 3)? == (headers, names));
    Ok(())
}

/// An empty Object Lock changes nothing: after a legal hold it leaves the hold
/// and its checksum, after the checksum alone it adds no lock. A hold
/// explicitly off is not empty: it replaces the earlier hold and is sent as
/// `OFF` (#132).
#[test]
fn an_empty_lock_changes_nothing() -> Result<()> {
    let s3 = loopback_s3("http://127.0.0.1:9".to_string());
    let digest = sha256(b"abc");
    let new = || PutObjectReader::new("key", Cursor::new(Vec::new()), 3, digest);
    let with_hold = |on| ObjectLock {
        retention: None,
        legal_hold: Some(on),
    };
    let sent_hold = |(headers, _): &(BTreeMap<String, String>, String)| {
        headers.get("x-amz-object-lock-legal-hold").cloned()
    };

    let held = signed(&new().object_lock(with_hold(true)), &s3, &digest, 3)?;
    ensure!(sent_hold(&held).as_deref() == Some("ON"), "{held:?}");
    ensure!(held.0.contains_key("x-amz-checksum-sha256"), "{held:?}");
    let then_empty = new()
        .object_lock(with_hold(true))
        .object_lock(ObjectLock::default());
    let then_empty = signed(&then_empty, &s3, &digest, 3)?;
    ensure!(then_empty == held, "{then_empty:?}");

    let checksum = signed(&new().checksum_sha256(), &s3, &digest, 3)?;
    let checksum_then_empty = new().checksum_sha256().object_lock(ObjectLock::default());
    ensure!(signed(&checksum_then_empty, &s3, &digest, 3)? == checksum);

    let off = new()
        .object_lock(with_hold(true))
        .object_lock(with_hold(false));
    let off = signed(&off, &s3, &digest, 3)?;
    ensure!(sent_hold(&off).as_deref() == Some("OFF"), "{off:?}");
    ensure!(off.0.contains_key("x-amz-checksum-sha256"), "{off:?}");
    Ok(())
}

/// A later lock is merged into the earlier one field by field: what it sets
/// replaces the earlier value, what it leaves unset keeps it. A retention and
/// then a hold send both, in either order; a later retention replaces the
/// earlier one; a hold turned off keeps the retention (#132).
#[test]
fn a_later_lock_sets_only_its_fields() -> Result<()> {
    let s3 = loopback_s3("http://127.0.0.1:9".to_string());
    let digest = sha256(b"abc");
    let new = || PutObjectReader::new("key", Cursor::new(Vec::new()), 3, digest);
    let retained = |until: &str| ObjectLock {
        retention: Some((ObjectLockMode::Governance, until.to_string())),
        legal_hold: None,
    };
    let held = |on| ObjectLock {
        retention: None,
        legal_hold: Some(on),
    };
    let both = |until: &str, on| -> Result<(BTreeMap<String, String>, String)> {
        signed(
            &new().object_lock(ObjectLock {
                retention: Some((ObjectLockMode::Governance, until.to_string())),
                legal_hold: Some(on),
            }),
            &s3,
            &digest,
            3,
        )
    };
    let lock_of = |(headers, _): &(BTreeMap<String, String>, String)| {
        [
            "x-amz-object-lock-mode",
            "x-amz-object-lock-retain-until-date",
            "x-amz-object-lock-legal-hold",
        ]
        .map(|name| headers.get(name).cloned())
    };
    let first = "2031-01-01T00:00:00Z";
    let later = "2032-01-01T00:00:00Z";

    let expected = both(first, true)?;
    ensure!(
        lock_of(&expected)
            == [
                Some("GOVERNANCE".to_string()),
                Some(first.to_string()),
                Some("ON".to_string())
            ],
        "{expected:?}"
    );
    let retention_then_hold = new().object_lock(retained(first)).object_lock(held(true));
    let retention_then_hold = signed(&retention_then_hold, &s3, &digest, 3)?;
    ensure!(retention_then_hold == expected, "{retention_then_hold:?}");
    let hold_then_retention = new().object_lock(held(true)).object_lock(retained(first));
    let hold_then_retention = signed(&hold_then_retention, &s3, &digest, 3)?;
    ensure!(hold_then_retention == expected, "{hold_then_retention:?}");

    let replaced = new()
        .object_lock(retained(first))
        .object_lock(held(true))
        .object_lock(retained(later));
    let replaced = signed(&replaced, &s3, &digest, 3)?;
    ensure!(replaced == both(later, true)?, "{replaced:?}");

    let off = new()
        .object_lock(retained(first))
        .object_lock(held(true))
        .object_lock(held(false));
    let off = signed(&off, &s3, &digest, 3)?;
    ensure!(off == both(first, false)?, "{off:?}");
    Ok(())
}

/// The lock shows in the debug output only when one is set; an empty one
/// leaves the output of a plain upload (#132).
#[test]
fn the_debug_output_shows_the_lock_only_when_set() -> Result<()> {
    let new = || PutObjectReader::new("key", Cursor::new(Vec::new()), 3, [0; 32]);
    let empty = format!("{:?}", new().object_lock(ObjectLock::default()));
    ensure!(
        empty == r#"PutObjectReader { key: "key", length: 3, if_none_match: false, .. }"#,
        "{empty}"
    );
    let held = format!(
        "{:?}",
        new().object_lock(ObjectLock {
            retention: None,
            legal_hold: Some(true),
        })
    );
    ensure!(
        held == r#"PutObjectReader { key: "key", length: 3, if_none_match: false, checksum_sha256: true, object_lock: ObjectLock { retention: None, legal_hold: Some(true) }, .. }"#,
        "{held}"
    );
    Ok(())
}

/// A lock after the checksum keeps the base64 already computed (#132).
#[test]
fn a_lock_keeps_the_checksum_computed() -> Result<()> {
    let action = PutObjectReader::new("key", Cursor::new(Vec::new()), 3, [0; 32]).checksum_sha256();
    let first = action.checksum.as_deref().map(str::as_ptr);
    let action = action.object_lock(ObjectLock {
        retention: None,
        legal_hold: Some(true),
    });
    ensure!(action.checksum.as_deref().map(str::as_ptr) == first);
    Ok(())
}

/// With `object_lock`, a create sends the retention, the legal hold, the
/// condition and the checksum the lock turns on, all signed (#132).
#[tokio::test]
async fn a_create_with_an_object_lock_signs_its_headers() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let bytes = body(1000);
    let digest = sha256(&bytes);
    let put = server
        .mock("PUT", "/bucket/key")
        .match_header("x-amz-object-lock-mode", "COMPLIANCE")
        .match_header(
            "x-amz-object-lock-retain-until-date",
            "2031-01-01T00:00:00Z",
        )
        .match_header("x-amz-object-lock-legal-hold", "ON")
        .match_header("if-none-match", "*")
        .match_header(
            "x-amz-checksum-sha256",
            Base64::encode_string(&digest).as_str(),
        )
        .match_header("x-amz-sdk-checksum-algorithm", "SHA256")
        .match_header(
            "authorization",
            mockito::Matcher::Regex(
                "SignedHeaders=content-length;host;if-none-match;user-agent;\
                 x-amz-checksum-sha256;x-amz-content-sha256;x-amz-date;\
                 x-amz-object-lock-legal-hold;x-amz-object-lock-mode;\
                 x-amz-object-lock-retain-until-date;x-amz-sdk-checksum-algorithm,"
                    .into(),
            ),
        )
        .match_body(bytes.clone())
        .create_async()
        .await;

    let object_lock = ObjectLock {
        retention: Some((
            ObjectLockMode::Compliance,
            "2031-01-01T00:00:00Z".to_string(),
        )),
        legal_hold: Some(true),
    };
    PutObjectReader::new("key", Cursor::new(bytes), 1000, digest)
        .object_lock(object_lock)
        .if_none_match()
        .request(&s3, &RequestOptions::default())
        .await?;
    put.assert_async().await;
    Ok(())
}

/// An upload without the options prints what it printed before they existed;
/// with the checksum, the option shows (#130).
#[test]
fn the_debug_output_shows_the_checksum_only_when_set() -> Result<()> {
    let new = || PutObjectReader::new("key", Cursor::new(Vec::new()), 3, [0; 32]);
    let plain = format!("{:?}", new());
    ensure!(
        plain == r#"PutObjectReader { key: "key", length: 3, if_none_match: false, .. }"#,
        "{plain}"
    );
    let checked = format!("{:?}", new().checksum_sha256());
    ensure!(
        checked
            == r#"PutObjectReader { key: "key", length: 3, if_none_match: false, checksum_sha256: true, .. }"#,
        "{checked}"
    );
    Ok(())
}

/// Asking for the checksum again keeps the one computed: the base64 is
/// computed once. A new one would be another allocation, made while the old
/// one is still held, so at another address (#130).
#[test]
fn the_checksum_is_computed_once() -> Result<()> {
    let digest = sha256(b"abc");
    let action = PutObjectReader::new("key", Cursor::new(Vec::new()), 3, digest).checksum_sha256();
    let first = action.checksum.as_deref().map(str::as_ptr);
    let action = action.checksum_sha256();
    ensure!(action.checksum.as_deref().map(str::as_ptr) == first);
    ensure!(action.checksum.as_deref() == Some(Base64::encode_string(&digest).as_str()));
    Ok(())
}

/// With `checksum_sha256`, the digest goes as `x-amz-checksum-sha256` in
/// base64, with the algorithm named, both signed; `x-amz-content-sha256`
/// stays (#130).
#[tokio::test]
async fn a_signed_upload_sends_the_checksum_asked_for() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let bytes = body(1000);
    let digest = sha256(&bytes);
    let put = server
        .mock("PUT", "/bucket/key")
        .match_header(
            "x-amz-checksum-sha256",
            Base64::encode_string(&digest).as_str(),
        )
        .match_header("x-amz-sdk-checksum-algorithm", "SHA256")
        .match_header("x-amz-content-sha256", hex(&digest).as_str())
        .match_header(
            "authorization",
            mockito::Matcher::Regex(
                "SignedHeaders=[^,]*x-amz-checksum-sha256;[^,]*x-amz-sdk-checksum-algorithm".into(),
            ),
        )
        .match_body(bytes.clone())
        .with_header("ETag", "\"etag\"")
        .create_async()
        .await;

    PutObjectReader::new("key", Cursor::new(bytes), 1000, digest)
        .checksum_sha256()
        .request(&s3, &RequestOptions::default())
        .await?;
    put.assert_async().await;
    Ok(())
}

/// A create (`If-None-Match: *`) with the checksum sends and signs both.
#[test]
fn a_create_with_a_checksum_signs_both() -> Result<()> {
    let s3 = loopback_s3("http://127.0.0.1:9".to_string());
    let digest = sha256(b"abc");
    let action = PutObjectReader::new("key", Cursor::new(Vec::new()), 3, digest)
        .if_none_match()
        .checksum_sha256();
    let (headers, names) = signed(&action, &s3, &digest, 3)?;
    ensure!(
        names
            == "content-length;host;if-none-match;user-agent;x-amz-checksum-sha256;\
                x-amz-content-sha256;x-amz-date;x-amz-sdk-checksum-algorithm",
        "{names}"
    );
    ensure!(headers.get("if-none-match").map(String::as_str) == Some("*"));
    ensure!(headers.get("x-amz-checksum-sha256") == Some(&Base64::encode_string(&digest)));
    ensure!(
        headers
            .get("x-amz-sdk-checksum-algorithm")
            .map(String::as_str)
            == Some("SHA256")
    );
    Ok(())
}

/// Without a signature there is no `x-amz-content-sha256` to check: the digest
/// goes as `x-amz-checksum-sha256`, which the server checks the same way.
#[tokio::test]
async fn an_unsigned_upload_carries_its_digest_as_a_checksum() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", server.url()),
        Some("bucket".into()),
        true,
    )
    .without_proxy();
    let bytes = body(1000);
    let digest = sha256(&bytes);
    let put = server
        .mock("PUT", "/bucket/key")
        .match_header(
            "x-amz-checksum-sha256",
            Base64::encode_string(&digest).as_str(),
        )
        .match_header("x-amz-sdk-checksum-algorithm", mockito::Matcher::Missing)
        .match_header("authorization", mockito::Matcher::Missing)
        .match_body(bytes.clone())
        .create_async()
        .await;

    let action = PutObjectReader::new("key", Cursor::new(bytes), 1000, digest);
    action.request(&s3, &RequestOptions::default()).await?;
    put.assert_async().await;
    Ok(())
}

#[tokio::test]
async fn an_empty_body_is_sent_as_one() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let put = server
        .mock("PUT", "/bucket/key")
        .match_header("content-length", "0")
        .match_header("x-amz-content-sha256", hex(&sha256(b"")).as_str())
        .create_async()
        .await;

    PutObjectReader::new("key", Cursor::new(Vec::new()), 0, sha256(b""))
        .request(&s3, &RequestOptions::default())
        .await?;
    put.assert_async().await;
    Ok(())
}

/// A body that is not the length it was signed for fails the request with
/// what is wrong, and the server does not answer it as a stored object.
///
/// A longer body fails whether its extra bytes come in the read that completes
/// the length or in a later one: at a frame boundary, past a chained reader's
/// first part, or after no bytes at all.
#[tokio::test]
async fn a_body_of_another_length_fails() -> Result<()> {
    const ENDED: &str = "ended before its signed content length";
    const LONGER: &str = "longer than its signed content length";
    const FRAME: usize = 128 * 1024;
    for (signed, sent, told) in [
        (10, 9, ENDED),
        (9, 10, LONGER),
        (0, 5, LONGER),
        (FRAME, FRAME + 1, LONGER),
        (2 * FRAME, 2 * FRAME + 1, LONGER),
        (300 * 1024, 300 * 1024 + 1, LONGER),
        (2 * FRAME, 2 * FRAME - 1, ENDED),
    ] {
        refused(signed, Cursor::new(body(sent)), told).await?;
    }
    let chained = Cursor::new(body(2 * FRAME)).chain(Cursor::new(body(10)));
    refused(2 * FRAME, chained, LONGER).await
}

/// `reader`, sent for `signed` bytes, fails with an error that says `told`, and
/// the server does not answer it as a stored object.
async fn refused(
    signed: usize,
    reader: impl AsyncRead + Unpin + Send + 'static,
    told: &str,
) -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let put = server
        .mock("PUT", "/bucket/key")
        .expect(0)
        .create_async()
        .await;
    let action = PutObjectReader::new("key", reader, signed as u64, [0; 32]);
    let Err(error) = action.request(&s3, &RequestOptions::default()).await else {
        anyhow::bail!("a body signed for {signed} bytes was sent with another length");
    };
    ensure!(error.to_string().contains(told), "{signed}: {error}");
    put.assert_async().await;
    Ok(())
}

#[tokio::test]
async fn a_refusal_is_the_server_error() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    server
        .mock("PUT", "/bucket/key")
        .with_status(400)
        .with_body("<Error><Code>XAmzContentSHA256Mismatch</Code></Error>")
        .create_async()
        .await;

    let Err(error) = PutObjectReader::new("key", Cursor::new(b"abc".to_vec()), 3, [0; 32])
        .request(&s3, &RequestOptions::default())
        .await
    else {
        anyhow::bail!("a refused upload succeeded");
    };
    ensure!(error.code() == Some("XAmzContentSHA256Mismatch"), "{error}");
    Ok(())
}

/// A create sends `If-None-Match: *`, signed; a server that has an object at
/// the key refuses it with `412`, which the error tells.
#[tokio::test]
async fn a_create_is_refused_where_an_object_is() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let refused = server
        .mock("PUT", "/bucket/key")
        .match_header("if-none-match", "*")
        .match_header(
            "authorization",
            mockito::Matcher::Regex("if-none-match".into()),
        )
        .with_status(412)
        .with_body("<Error><Code>PreconditionFailed</Code></Error>")
        .create_async()
        .await;

    let Err(error) = PutObjectReader::new("key", Cursor::new(b"abc".to_vec()), 3, sha256(b"abc"))
        .if_none_match()
        .request(&s3, &RequestOptions::default())
        .await
    else {
        anyhow::bail!("a create where an object is succeeded");
    };
    refused.assert_async().await;
    ensure!(error.is_precondition_failed(), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_plain_upload_sends_no_condition() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let put = server
        .mock("PUT", "/bucket/key")
        .match_header("if-none-match", mockito::Matcher::Missing)
        .create_async()
        .await;
    PutObjectReader::new("key", Cursor::new(b"abc".to_vec()), 3, sha256(b"abc"))
        .request(&s3, &RequestOptions::default())
        .await?;
    put.assert_async().await;
    Ok(())
}
