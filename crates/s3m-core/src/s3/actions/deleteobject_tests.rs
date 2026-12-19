//! What `DeleteObject` makes of a delete answer: its `x-amz-delete-marker`
//! and `x-amz-version-id` fields (#134), and its body and the framing that
//! declares one (#135). A delete names one version, or one delete marker, or
//! neither: a marker flag that is not `true` or `false`, a value that cannot
//! be read, and one field given twice are answers that name no one deleted
//! version, and are errors rather than a marker flag of `false`. A delete is
//! answered with no body: one that has some bytes, or a `204` that declares
//! them, is no proof of a delete. Each answer comes from a loopback mock that
//! sends the fields as this file writes them, or from a loopback socket that
//! sends a response framed exactly as written here.

use super::{DeleteObject, DeleteObjectOutput};
use crate::s3::{Credentials, Region, S3, error::Error};
use anyhow::{Result, bail, ensure};
use secrecy::SecretString;
use std::io::Write as _;
use std::net::TcpListener;
use std::time::Duration;

fn loopback_s3(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

/// What `DeleteObject` makes of a `204` answered with these fields.
async fn answer(fields: &[(&str, &str)]) -> Result<crate::s3::error::Result<DeleteObjectOutput>> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let mut mock = server.mock("DELETE", "/bucket/key").with_status(204);
    for (name, value) in fields {
        mock = mock.with_header(*name, value);
    }
    let delete = mock
        .match_header("authorization", mockito::Matcher::Any)
        .create_async()
        .await;
    let output = DeleteObject::new("key").request(&s3).await;
    delete.assert_async().await;
    Ok(output)
}

fn read(answer: crate::s3::error::Result<DeleteObjectOutput>) -> Result<DeleteObjectOutput> {
    match answer {
        Ok(output) => Ok(output),
        Err(error) => bail!("refused: {error}"),
    }
}

/// An answer that names no one deleted version is refused, as the
/// [`Error::Other`] every unreadable answer of an action gives.
fn refused(answer: crate::s3::error::Result<DeleteObjectOutput>) -> Result<()> {
    match answer {
        Err(Error::Other(_)) => Ok(()),
        other => bail!("not refused: {other:?}"),
    }
}

/// The marker flag of an answer is `Some(true)` or `Some(false)` as it is
/// given, in any case, and `None` when the answer has none (#134).
#[tokio::test]
async fn a_marker_flag_is_read_as_it_is_sent_or_absent() -> Result<()> {
    for (given, flag) in [
        ("true", Some(true)),
        ("false", Some(false)),
        ("TRUE", Some(true)),
    ] {
        let output =
            read(answer(&[("x-amz-delete-marker", given), ("x-amz-version-id", "v1")]).await?)?;
        ensure!(
            output
                == DeleteObjectOutput {
                    delete_marker: flag == Some(true),
                    version_id: Some("v1".to_string()),
                    marker_flag: flag,
                },
            "{given}: {output:?}"
        );
    }
    let output = read(answer(&[("x-amz-version-id", "v1")]).await?)?;
    ensure!(
        output
            == DeleteObjectOutput {
                delete_marker: false,
                version_id: Some("v1".to_string()),
                marker_flag: None,
            },
        "absent: {output:?}"
    );
    Ok(())
}

/// A marker flag that is not `true` or `false` is refused, empty included:
/// never a marker flag of `false` (#134).
#[tokio::test]
async fn a_marker_flag_that_is_not_a_flag_is_refused() -> Result<()> {
    for given in ["junk", ""] {
        refused(answer(&[("x-amz-delete-marker", given)]).await?)?;
    }
    Ok(())
}

/// One marker flag given twice names no one deleted version, the same value
/// twice included (#134).
#[tokio::test]
async fn a_marker_flag_given_twice_is_refused() -> Result<()> {
    for fields in [
        [
            ("x-amz-delete-marker", "true"),
            ("x-amz-delete-marker", "true"),
        ],
        [
            ("x-amz-delete-marker", "true"),
            ("x-amz-delete-marker", "false"),
        ],
    ] {
        refused(answer(&fields).await?)?;
    }
    Ok(())
}

/// A version id is any text and is read as it is sent, and is `None` when the
/// answer has none: unlike a marker flag, `junk` is one (#134).
#[tokio::test]
async fn a_version_id_is_read_as_it_is_sent_or_absent() -> Result<()> {
    for given in ["true", "false", "TRUE", "junk"] {
        let output =
            read(answer(&[("x-amz-version-id", given), ("x-amz-delete-marker", "true")]).await?)?;
        ensure!(
            output
                == DeleteObjectOutput {
                    delete_marker: true,
                    version_id: Some(given.to_string()),
                    marker_flag: Some(true),
                },
            "{given}: {output:?}"
        );
    }
    let output = read(answer(&[("x-amz-delete-marker", "false")]).await?)?;
    ensure!(
        output
            == DeleteObjectOutput {
                delete_marker: false,
                version_id: None,
                marker_flag: Some(false),
            },
        "absent: {output:?}"
    );
    Ok(())
}

/// A version id that is there and is blank names no version, as one that
/// cannot be read (#134).
#[tokio::test]
async fn an_empty_version_id_is_refused() -> Result<()> {
    refused(answer(&[("x-amz-version-id", "")]).await?)
}

/// One version id given twice names no one deleted version, the same value
/// twice included (#134).
#[tokio::test]
async fn a_version_id_given_twice_is_refused() -> Result<()> {
    for fields in [
        [("x-amz-version-id", "v1"), ("x-amz-version-id", "v1")],
        [("x-amz-version-id", "v1"), ("x-amz-version-id", "v2")],
    ] {
        refused(answer(&fields).await?)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The body of a delete answer (#135). What is framed is exactly what is sent:
// a mock cannot write a `204` that declares a body Hyper would drop, so each
// answer here is written on a loopback socket itself.
// ---------------------------------------------------------------------------

/// Answer one request on a loopback socket with `head` and then `body`, and
/// give the endpoint of the answer. With `hold` the connection then stays
/// open until the client closes it.
fn answer_raw(head: String, body: Vec<u8>, hold: bool) -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            // A DELETE sends no request body: read up to the end of the head.
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.ends_with(b"\r\n\r\n") {
                match std::io::Read::read(&mut stream, &mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(got) => {
                        if let Some(read) = buffer.get(..got) {
                            request.extend_from_slice(read);
                        }
                    }
                }
            }
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&body);
            while hold
                && matches!(std::io::Read::read(&mut stream, &mut buffer), Ok(got) if got > 0)
            {
            }
        }
    });
    Ok(format!("http://{addr}"))
}

/// What `DeleteObject` makes of this answer on a loopback socket: once for a
/// client that takes any 2xx as success, once for a strict one (#135).
async fn raw(
    head: &str,
    body: Vec<u8>,
) -> Result<Vec<crate::s3::error::Result<DeleteObjectOutput>>> {
    raw_with(head, body, false).await
}

/// [`raw`], with the connection held open after the answer when `hold`: the
/// call has to return without the rest of the answer, which never comes.
async fn raw_with(
    head: &str,
    body: Vec<u8>,
    hold: bool,
) -> Result<Vec<crate::s3::error::Result<DeleteObjectOutput>>> {
    let mut answers = Vec::new();
    for strict in [false, true] {
        let s3 = loopback_s3(answer_raw(head.to_string(), body.clone(), hold)?);
        let s3 = if strict { s3.strict_status() } else { s3 };
        answers.push(DeleteObject::new("key").request(&s3).await);
    }
    Ok(answers)
}

/// Both clients refuse the answer as [`Error::Other`] naming `message`.
async fn refused_raw(head: &str, body: Vec<u8>, message: &str) -> Result<()> {
    refused_all(raw(head, body).await?, message)
}

/// Both clients refuse the answer as [`Error::Other`] naming `message`, and
/// do so while the server holds the connection open and sends no more: the
/// answer is decided without waiting for it, well inside the bound here
/// (the idle timeout of a read is a minute).
async fn refused_promptly(head: &str, body: Vec<u8>, message: &str) -> Result<()> {
    let answers = tokio::time::timeout(Duration::from_secs(10), raw_with(head, body, true))
        .await
        .map_err(|_| anyhow::anyhow!("not decided while the answer stayed open"))??;
    refused_all(answers, message)
}

fn refused_all(
    answers: Vec<crate::s3::error::Result<DeleteObjectOutput>>,
    message: &str,
) -> Result<()> {
    for answer in answers {
        match answer {
            Err(Error::Other(error)) => ensure!(error.contains(message), "{error}"),
            other => bail!("not refused: {other:?}"),
        }
    }
    Ok(())
}

/// The head and the body of an answer of version `v1` framed with
/// `Transfer-Encoding: chunked`: `body` in chunks of 1,000 bytes, and the
/// terminating chunk alone when it is empty.
fn chunked(status: &str, body: &[u8]) -> (String, Vec<u8>) {
    let mut framed = Vec::new();
    for chunk in body.chunks(1000) {
        framed.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        framed.extend_from_slice(chunk);
        framed.extend_from_slice(b"\r\n");
    }
    framed.extend_from_slice(b"0\r\n\r\n");
    (
        format!(
            "HTTP/1.1 {status}\r\nx-amz-version-id: v1\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n"
        ),
        framed,
    )
}

/// A delete is answered with an empty body, whichever framing says so: none,
/// `Content-Length: 0` (also written `00`), or, on a `200`, a chunked body
/// of no chunks. A `204` and a `200` are both taken, as before (#135).
#[tokio::test]
async fn an_empty_answer_is_a_delete() -> Result<()> {
    let named = "x-amz-version-id: v1\r\n";
    let empty_200 = chunked("200 OK", b"");
    for (head, body) in [
        (
            format!("HTTP/1.1 204 No Content\r\n{named}connection: close\r\n\r\n"),
            Vec::new(),
        ),
        (
            format!(
                "HTTP/1.1 204 No Content\r\n{named}content-length: 0\r\nconnection: close\r\n\r\n"
            ),
            Vec::new(),
        ),
        (
            format!(
                "HTTP/1.1 204 No Content\r\n{named}content-length: 00\r\nconnection: close\r\n\r\n"
            ),
            Vec::new(),
        ),
        (
            format!("HTTP/1.1 200 OK\r\n{named}content-length: 0\r\nconnection: close\r\n\r\n"),
            Vec::new(),
        ),
        (
            format!("HTTP/1.1 200 OK\r\n{named}connection: close\r\n\r\n"),
            Vec::new(),
        ),
        (empty_200.0.clone(), empty_200.1.clone()),
    ] {
        for answer in raw(&head, body).await? {
            let output = read(answer)?;
            ensure!(
                output
                    == DeleteObjectOutput {
                        delete_marker: false,
                        version_id: Some("v1".to_string()),
                        marker_flag: None,
                    },
                "{head}: {output:?}"
            );
        }
    }
    Ok(())
}

/// A `2xx` with a body says nothing of the object: it is an error document,
/// or an answer of something that is not S3. Both answers of the issue are
/// refused, a `200` with a body and a `204` that declares one, whatever the
/// identity fields of the answer name (#135).
#[tokio::test]
async fn a_body_on_a_2xx_is_refused() -> Result<()> {
    let named = "x-amz-version-id: v1\r\n";
    let (head, body) = chunked("200 OK", b"<Error/>");
    for (head, body, message) in [
        (
            format!("HTTP/1.1 200 OK\r\n{named}content-length: 8\r\nconnection: close\r\n\r\n"),
            b"<Error/>".to_vec(),
            "declared Content-Length of 8",
        ),
        (
            head,
            body,
            "answered with a body, the first data frame of 8 bytes",
        ),
        (
            format!(
                "HTTP/1.1 204 No Content\r\n{named}content-length: 8\r\nconnection: close\r\n\r\n"
            ),
            b"<Error/>".to_vec(),
            "declared Content-Length of 8",
        ),
    ] {
        refused_raw(&head, body, message).await?;
    }
    Ok(())
}

/// A `204` that declares a body is refused before any body is read: Hyper
/// drops what follows a `204`, so the declaration alone is what says this is
/// no answer of a delete (#135). A `204` without one, and one with
/// `Content-Length: 0`, are deletes (see [`an_empty_answer_is_a_delete`]).
#[tokio::test]
async fn a_204_that_declares_a_body_is_refused() -> Result<()> {
    refused_raw(
        "HTTP/1.1 204 No Content\r\ncontent-length: 8\r\nconnection: close\r\n\r\n",
        Vec::new(),
        "declared Content-Length of 8",
    )
    .await
}

/// A `204` whose `Transfer-Encoding` is a lone `chunked` is a delete, as it
/// was at 0.28: Envoy 1.14 in front of an HTTP/2 origin and Moto 4.0 on
/// Werkzeug 2.1 answer a completed delete so, with `0\r\n\r\n` after the
/// headers. Case and blanks around the coding do not matter (#135). Hyper
/// ends a `204` at its headers, so a data chunk after them is not seen: that
/// is the limit of this answer.
#[tokio::test]
async fn a_204_with_a_lone_chunked_is_a_delete() -> Result<()> {
    for coding in ["chunked", "Chunked", "CHUNKED", " chunked ", "\tchunked\t"] {
        let head = format!(
            "HTTP/1.1 204 No Content\r\nx-amz-version-id: v1\r\ntransfer-encoding:{coding}\r\nconnection: close\r\n\r\n"
        );
        for answer in raw(&head, b"0\r\n\r\n".to_vec()).await? {
            let output = read(answer)?;
            ensure!(
                output
                    == DeleteObjectOutput {
                        delete_marker: false,
                        version_id: Some("v1".to_string()),
                        marker_flag: None,
                    },
                "{coding:?}: {output:?}"
            );
        }
    }
    Ok(())
}

/// Any other `Transfer-Encoding` on a `204` is refused: another coding, a
/// list that ends in `chunked`, several fields, an empty value (#135).
#[tokio::test]
async fn a_204_with_another_transfer_encoding_is_refused() -> Result<()> {
    for fields in [
        "transfer-encoding: gzip\r\n",
        "transfer-encoding: gzip, chunked\r\n",
        "transfer-encoding: chunked\r\ntransfer-encoding: chunked\r\n",
        "transfer-encoding: chunked, chunked\r\n",
        "transfer-encoding:\r\n",
    ] {
        let head = format!(
            "HTTP/1.1 204 No Content\r\nx-amz-version-id: v1\r\n{fields}connection: close\r\n\r\n"
        );
        refused_raw(
            &head,
            b"0\r\n\r\n".to_vec(),
            "204 with a Transfer-Encoding other than chunked",
        )
        .await
        .map_err(|error| anyhow::anyhow!("{fields:?}: {error}"))?;
    }
    Ok(())
}

/// `Content-Length` is zero only as one or more ASCII digits that are all
/// `0`: `+0`, an empty value and an opaque byte are not a length and are
/// refused (#135). (`0` and `00` are taken, see
/// [`an_empty_answer_is_a_delete`].) Hyper reads a length itself on a `200`,
/// so these are `204`s, whose length it leaves to the caller.
#[tokio::test]
async fn a_content_length_that_is_not_digits_is_refused() -> Result<()> {
    let head = "HTTP/1.1 204 No Content\r\ncontent-length: ";
    let end = "\r\nconnection: close\r\n\r\n";
    for given in [&b"+0"[..], b"", b"\xff"] {
        // The value is sent as the start of the body: it follows the head
        // as written, so it can be bytes that are not text.
        let mut body = given.to_vec();
        body.extend_from_slice(end.as_bytes());
        refused_raw(head, body, "unreadable Content-Length").await?;
    }
    Ok(())
}

/// A positive declared length is refused at once, reported as declared and
/// not as bytes seen, even one that no body could meet (`2^63`); and a body
/// that has begun is refused at its first data frame. Each answer stays open
/// and never sends the rest, so a reader that waited for it would wait for
/// the idle timeout (#135).
#[tokio::test]
async fn a_body_is_refused_without_waiting_for_the_rest() -> Result<()> {
    for declared in ["1048576", "9223372036854775808"] {
        refused_promptly(
            &format!("HTTP/1.1 200 OK\r\ncontent-length: {declared}\r\nconnection: close\r\n\r\n"),
            b"<Er".to_vec(),
            &format!("declared Content-Length of {declared}"),
        )
        .await?;
    }
    // Chunked, with no terminating chunk: only the first frame is there.
    refused_promptly(
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
        b"3\r\n<Er\r\n".to_vec(),
        "answered with a body, the first data frame of 3 bytes",
    )
    .await
}
