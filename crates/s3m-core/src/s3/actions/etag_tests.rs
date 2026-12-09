//! An answer with two different `ETag` fields contradicts itself: every
//! action that reads the `ETag` of an answer refuses it, and takes the same
//! value given twice as that value (#112). The answers come from a raw
//! loopback server, so that the fields are on the wire exactly as written.

use super::{
    HeadObject, PutObject, PutObjectAcl, PutObjectReader, StreamPart, UploadPart, UploadPartReader,
    response_etag, response_text,
};
use crate::s3::{Credentials, Region, RequestOptions, S3, error::Error};
use anyhow::{Result, bail, ensure};
use reqwest::header::{ETAG, HeaderMap, HeaderValue};
use secrecy::SecretString;
use std::{fmt::Write as _, io::Cursor, io::Write as _};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

const BODY: &[u8] = b"hello";

/// A server on loopback that answers every request with `200` and these
/// `ETag` fields, after reading the request whole. Gives its endpoint.
async fn answering(etags: &'static [&'static str]) -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut stream = BufReader::new(stream);
                let mut length = 0_usize;
                let mut head = false;
                let mut line = String::new();
                loop {
                    line.clear();
                    if stream.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    if line.starts_with("HEAD ") {
                        head = true;
                    }
                    let lower = line.to_ascii_lowercase();
                    if let Some(value) = lower.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap_or(0);
                    }
                    if line == "\r\n" {
                        break;
                    }
                }
                let mut body = vec![0; length];
                if stream.read_exact(&mut body).await.is_err() {
                    return;
                }
                let mut answer = String::from("HTTP/1.1 200 OK\r\nConnection: close\r\n");
                for etag in etags {
                    let _ = write!(answer, "ETag: {etag}\r\n");
                }
                answer.push_str("Last-Modified: Tue, 01 Dec 2026 00:00:00 GMT\r\n");
                answer.push_str(if head {
                    "Content-Length: 5\r\n\r\n"
                } else {
                    "Content-Length: 0\r\n\r\n"
                });
                let stream = stream.get_mut();
                let _ = stream.write_all(answer.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    Ok(endpoint)
}

fn s3(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    crate::s3::tools::sha256_digest(bytes)
}

/// What each action that reads an `ETag` makes of an answer with these
/// fields: the `ETag` it gives, or its error.
async fn every_action(
    etags: &'static [&'static str],
) -> Result<Vec<(&'static str, Result<String, Error>)>> {
    let endpoint = answering(etags).await?;
    let s3 = s3(endpoint);
    let mut file = tempfile::NamedTempFile::new()?;
    file.write_all(BODY)?;
    let path = file.path();
    let options = RequestOptions::default();
    let digest = sha256(BODY);
    let md5 = md5::compute(BODY);
    let etag_of = |answer: crate::s3::error::Result<std::collections::BTreeMap<&str, String>>| {
        answer.map(|report| report.get("ETag").cloned().unwrap_or_default())
    };

    let mut seen = Vec::new();
    seen.push((
        "PutObjectReader",
        etag_of(
            PutObjectReader::new("k", Cursor::new(BODY.to_vec()), 5, digest)
                .request(&s3, &options)
                .await,
        ),
    ));
    seen.push((
        "PutObject",
        etag_of(
            PutObject::new("k", path, None, None, None, None, None)
                .request(&s3, RequestOptions::default())
                .await,
        ),
    ));
    seen.push((
        "PutObjectAcl",
        etag_of(PutObjectAcl::new("k", "private").request(&s3).await),
    ));
    seen.push((
        "UploadPartReader",
        UploadPartReader::new("k", "u", 1, Cursor::new(BODY.to_vec()), 5, digest)
            .request(&s3, &options)
            .await,
    ));
    seen.push((
        "UploadPart",
        UploadPart::new("k", path, 1, "u", 0, 5, None)
            .request(&s3, &options)
            .await,
    ));
    seen.push((
        "StreamPart",
        StreamPart::new("k", path, 1, "u", 5, (&digest, md5.as_ref()), None)
            .request(&s3, &options)
            .await,
    ));
    seen.push((
        "HeadObject",
        HeadObject::new("k", None)
            .request(&s3)
            .await
            .map(|headers| headers.get("etag").cloned().unwrap_or_default()),
    ));
    Ok(seen)
}

#[tokio::test]
async fn two_different_etags_are_refused_by_every_action() -> Result<()> {
    for etags in [
        &["\"aaaa\"", "\"bbbb\""][..],
        &["\"bbbb\"", "\"aaaa\""],
        &["\"aaaa\"", "\"aaaa\"", "\"bbbb\""],
    ] {
        let etags: &'static [&'static str] = Box::leak(etags.to_vec().into_boxed_slice());
        for (action, answer) in every_action(etags).await? {
            match answer {
                Err(Error::Other(message)) if message.contains("more than one ETag") => {}
                other => bail!("{action} with {etags:?}: {other:?}"),
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_same_etag_twice_is_that_etag() -> Result<()> {
    for (action, answer) in every_action(&["\"aaaa\"", "\"aaaa\""]).await? {
        match answer {
            Ok(etag) => ensure!(etag == "\"aaaa\"", "{action}: {etag}"),
            Err(err) => bail!("{action}: {err}"),
        }
    }
    for (action, answer) in every_action(&["\"aaaa\""]).await? {
        match answer {
            Ok(etag) => ensure!(etag == "\"aaaa\"", "{action}: {etag}"),
            Err(err) => bail!("{action}: {err}"),
        }
    }
    Ok(())
}

#[test]
fn the_etag_of_an_answer_is_its_one_value() -> Result<()> {
    let of = |values: &[&'static str]| {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(ETAG, HeaderValue::from_static(value));
        }
        response_etag(&headers, "Test").map(|etag| etag.map(|etag| etag.as_bytes().to_vec()))
    };
    ensure!(matches!(of(&[]), Ok(None)));
    ensure!(matches!(of(&["\"a\""]), Ok(Some(ref etag)) if etag == b"\"a\""));
    ensure!(matches!(of(&["\"a\"", "\"a\""]), Ok(Some(ref etag)) if etag == b"\"a\""));
    ensure!(matches!(of(&["\"a\"", "\"b\""]), Err(Error::Other(_))));
    ensure!(matches!(
        of(&["\"a\"", "\"a\"", "\"b\""]),
        Err(Error::Other(_))
    ));
    ensure!(matches!(of(&["\"a\"", "W/\"a\""]), Err(Error::Other(_))));
    // Two tags joined in one field, by a proxy that combined two fields.
    ensure!(matches!(of(&["\"a\", \"b\""]), Err(Error::Other(_))));
    ensure!(matches!(of(&["W/\"a\", W/\"b\""]), Err(Error::Other(_))));
    ensure!(matches!(of(&["\"a\",\"a\""]), Err(Error::Other(_))));
    // A comma inside one quoted tag, or a bare tag, is one tag.
    ensure!(matches!(of(&["\"a,b\""]), Ok(Some(_))));
    ensure!(matches!(of(&["W/\"a\""]), Ok(Some(_))));
    ensure!(matches!(of(&["abc"]), Ok(Some(_))));
    Ok(())
}

/// A version id or a delete marker flag, when present, is one value that
/// can be read and is not blank; a flag is `true` or `false`.
#[test]
fn a_version_or_a_flag_is_read_as_it_is_or_refused() -> Result<()> {
    let of = |name: &'static str, values: &[&[u8]]| {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(name, HeaderValue::from_bytes(value)?);
        }
        Ok::<_, anyhow::Error>(
            response_text(&headers, name, "Test").map(|text| text.map(str::to_string)),
        )
    };
    let version = "x-amz-version-id";
    let marker = "x-amz-delete-marker";
    ensure!(matches!(of(version, &[])?, Ok(None)));
    ensure!(matches!(of(version, &[b"v1"])?, Ok(Some(ref v)) if v == "v1"));
    ensure!(matches!(of(version, &[b"v1", b"v1"])?, Ok(Some(ref v)) if v == "v1"));
    // Any UTF-8, as it reads.
    ensure!(matches!(of(version, &["café".as_bytes()])?, Ok(Some(ref v)) if v == "café"));
    // Exactly as sent: a no-break space or a line separator is part of the id.
    ensure!(matches!(of(version, &["v1\u{a0}".as_bytes()])?, Ok(Some(ref v)) if v == "v1\u{a0}"));
    ensure!(
        matches!(of(version, &["a\u{2028}b".as_bytes()])?, Ok(Some(ref v)) if v == "a\u{2028}b")
    );
    ensure!(of(version, &["\u{a0}".as_bytes()])?.is_ok());
    // A flag is `true` or `false` as it is, not padded with other spaces.
    ensure!(of(marker, &["true\u{a0}".as_bytes()])?.is_err());
    for refused in [&[&b""[..]][..], &[b"  "], &[b"\xff"], &[b"v1", b"v2"]] {
        ensure!(of(version, refused)?.is_err(), "{refused:?}");
    }
    ensure!(matches!(of(marker, &[b"true"])?, Ok(Some(ref v)) if v == "true"));
    ensure!(matches!(of(marker, &[b"FALSE"])?, Ok(Some(ref v)) if v == "FALSE"));
    for refused in [
        &[&b"true, false"[..]][..],
        &[b"yes"],
        &[b""],
        &[b"true", b"false"],
    ] {
        ensure!(of(marker, refused)?.is_err(), "{refused:?}");
    }
    Ok(())
}
