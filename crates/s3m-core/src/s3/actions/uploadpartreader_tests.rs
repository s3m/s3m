use super::UploadPartReader;
use crate::s3::{Credentials, Region, RequestOptions, S3};
use anyhow::{Result, ensure};
use base64ct::{Base64, Encoding};
use mockito::Matcher;
use secrecy::SecretString;
use std::{fmt::Write as _, io::Cursor};

fn loopback_s3(endpoint: String, no_sign_request: bool) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        no_sign_request,
    )
    .without_proxy()
}

/// Bytes that are not text, longer than several frames of the framing size.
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

fn query(part: &str) -> Matcher {
    Matcher::AllOf(vec![
        Matcher::UrlEncoded("partNumber".into(), part.into()),
        Matcher::UrlEncoded("uploadId".into(), "up-1".into()),
    ])
}

/// A part without the option prints what it printed before it existed; with
/// it, the option shows (#130).
#[test]
fn the_debug_output_shows_the_option_only_when_set() -> Result<()> {
    let part = || UploadPartReader::new("dir/key", "up-1", 3, Cursor::new(Vec::new()), 3, [0; 32]);
    let plain = format!("{:?}", part());
    ensure!(
        plain
            == r#"UploadPartReader { key: "dir/key", upload_id: "up-1", part_number: "3", length: 3, .. }"#,
        "{plain}"
    );
    let checked = format!("{:?}", part().checksum_sha256());
    ensure!(
        checked
            == r#"UploadPartReader { key: "dir/key", upload_id: "up-1", part_number: "3", length: 3, checksum_sha256: true, .. }"#,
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
    let part = UploadPartReader::new("key", "up-1", 1, Cursor::new(Vec::new()), 3, digest)
        .checksum_sha256();
    let first = part.checksum.as_deref().map(str::as_ptr);
    let part = part.checksum_sha256();
    ensure!(part.checksum.as_deref().map(str::as_ptr) == first);
    ensure!(part.checksum.as_deref() == Some(Base64::encode_string(&digest).as_str()));
    Ok(())
}

/// A part is sent once, signed with the given length and digest, to the
/// upload and number it belongs to, and its `ETag` is what comes back.
#[tokio::test]
async fn a_part_is_sent_once_signed_and_its_etag_returned() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url(), false);
    let bytes = body(300 * 1024 + 7);
    let digest = sha256(&bytes);
    let put = server
        .mock("PUT", "/bucket/dir/key")
        .match_query(query("3"))
        .match_header("x-amz-content-sha256", hex(&digest).as_str())
        .match_header("content-length", bytes.len().to_string().as_str())
        .match_header(
            "authorization",
            Matcher::Regex("x-amz-content-sha256".into()),
        )
        .match_header("x-amz-checksum-sha256", Matcher::Missing)
        .match_body(bytes.clone())
        .with_header("ETag", "\"part-etag\"")
        .create_async()
        .await;

    let length = u64::try_from(bytes.len())?;
    let part = UploadPartReader::new("dir/key", "up-1", 3, Cursor::new(bytes), length, digest);
    let etag = part.request(&s3, &RequestOptions::default()).await?;

    put.assert_async().await;
    ensure!(etag == "\"part-etag\"", "{etag}");
    Ok(())
}

/// Without the opt-in, a signed part is what it was before it: the signature
/// names no checksum header (#130).
#[test]
fn a_plain_signed_part_is_unchanged() -> Result<()> {
    use crate::s3::actions::Action;

    let s3 = loopback_s3("http://127.0.0.1:9".to_string(), false);
    let digest = sha256(b"abc");
    let part = UploadPartReader::new("key", "up-1", 1, Cursor::new(Vec::new()), 3, digest);
    let (_, headers) = part.sign(&s3, &digest, None, Some(3))?;
    let names = [
        "authorization",
        "content-length",
        "host",
        "user-agent",
        "x-amz-content-sha256",
        "x-amz-date",
    ];
    ensure!(
        headers.keys().map(String::as_str).eq(names),
        "{:?}",
        headers.keys()
    );
    ensure!(
        headers
            .get("authorization")
            .is_some_and(|value| value.contains(
                "SignedHeaders=content-length;host;user-agent;x-amz-content-sha256;x-amz-date,"
            )),
        "{headers:?}"
    );
    Ok(())
}

/// With `checksum_sha256`, a signed part carries its digest as
/// `x-amz-checksum-sha256` in base64 and names the algorithm, both signed
/// (#130).
#[tokio::test]
async fn a_signed_part_sends_the_checksum_asked_for() -> Result<()> {
    use base64ct::{Base64, Encoding};

    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url(), false);
    let bytes = body(1000);
    let digest = sha256(&bytes);
    let put = server
        .mock("PUT", "/bucket/key")
        .match_query(query("2"))
        .match_header(
            "x-amz-checksum-sha256",
            Base64::encode_string(&digest).as_str(),
        )
        .match_header("x-amz-sdk-checksum-algorithm", "SHA256")
        .match_header("x-amz-content-sha256", hex(&digest).as_str())
        .match_header(
            "authorization",
            Matcher::Regex(
                "SignedHeaders=[^,]*x-amz-checksum-sha256;[^,]*x-amz-sdk-checksum-algorithm".into(),
            ),
        )
        .match_body(bytes.clone())
        .with_header("ETag", "\"e\"")
        .create_async()
        .await;

    UploadPartReader::new("key", "up-1", 2, Cursor::new(bytes), 1000, digest)
        .checksum_sha256()
        .request(&s3, &RequestOptions::default())
        .await?;
    put.assert_async().await;
    Ok(())
}

/// Unsigned, the part carries its digest as `x-amz-checksum-sha256`.
#[tokio::test]
async fn an_unsigned_part_carries_its_digest_as_a_checksum() -> Result<()> {
    use base64ct::{Base64, Encoding};

    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url(), true);
    let bytes = body(1000);
    let digest = sha256(&bytes);
    let put = server
        .mock("PUT", "/bucket/key")
        .match_query(query("1"))
        .match_header(
            "x-amz-checksum-sha256",
            Base64::encode_string(&digest).as_str(),
        )
        .match_header("x-amz-sdk-checksum-algorithm", Matcher::Missing)
        .match_header("authorization", Matcher::Missing)
        .match_body(bytes.clone())
        .with_header("ETag", "\"e\"")
        .create_async()
        .await;

    UploadPartReader::new("key", "up-1", 1, Cursor::new(bytes), 1000, digest)
        .request(&s3, &RequestOptions::default())
        .await?;
    put.assert_async().await;
    Ok(())
}

/// A part of another length fails before its end is sent.
#[tokio::test]
async fn a_part_of_another_length_fails() -> Result<()> {
    for (signed, sent, told) in [
        (10, 9, "ended before its signed content length"),
        (
            128 * 1024,
            128 * 1024 + 1,
            "longer than its signed content length",
        ),
    ] {
        let mut server = mockito::Server::new_async().await;
        let s3 = loopback_s3(server.url(), false);
        let put = server
            .mock("PUT", Matcher::Any)
            .expect(0)
            .create_async()
            .await;
        let part =
            UploadPartReader::new("key", "up-1", 1, Cursor::new(body(sent)), signed, [0; 32]);
        let Err(error) = part.request(&s3, &RequestOptions::default()).await else {
            anyhow::bail!("a part of {sent} bytes signed for {signed} was sent");
        };
        ensure!(error.to_string().contains(told), "{signed}/{sent}: {error}");
        put.assert_async().await;
    }
    Ok(())
}

/// An answer without an `ETag`, or with an empty one, is an error: the
/// completion could not name the part.
#[tokio::test]
async fn a_part_answered_without_an_etag_is_an_error() -> Result<()> {
    for etag in [
        None,
        Some("  "),
        Some("\"\""),
        Some(" \"\" "),
        Some("\"   \""),
    ] {
        let mut server = mockito::Server::new_async().await;
        let s3 = loopback_s3(server.url(), false);
        let mut mock = server.mock("PUT", "/bucket/key").match_query(query("1"));
        if let Some(etag) = etag {
            mock = mock.with_header("ETag", etag);
        }
        mock.create_async().await;
        let Err(error) = UploadPartReader::new(
            "key",
            "up-1",
            1,
            Cursor::new(b"abc".to_vec()),
            3,
            sha256(b"abc"),
        )
        .request(&s3, &RequestOptions::default())
        .await
        else {
            anyhow::bail!("the part was taken");
        };
        ensure!(
            error.to_string().contains("without an ETag"),
            "{etag:?}: {error}"
        );
    }
    Ok(())
}

/// A refusal is the server's error, typed.
#[tokio::test]
async fn a_refused_part_is_the_server_error() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url(), false);
    server
        .mock("PUT", "/bucket/key")
        .match_query(query("1"))
        .with_status(404)
        .with_body("<Error><Code>NoSuchUpload</Code></Error>")
        .create_async()
        .await;
    let Err(error) = UploadPartReader::new(
        "key",
        "up-1",
        1,
        Cursor::new(b"abc".to_vec()),
        3,
        sha256(b"abc"),
    )
    .request(&s3, &RequestOptions::default())
    .await
    else {
        anyhow::bail!("the part was taken");
    };
    ensure!(error.code() == Some("NoSuchUpload"), "{error}");
    Ok(())
}
