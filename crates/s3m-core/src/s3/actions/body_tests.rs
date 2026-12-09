use super::{BodyError, text_within};
use anyhow::{Result, bail, ensure};
use std::io::Write as _;
use std::net::TcpListener;

/// Answer one request on a loopback socket with `head` and then `body`,
/// and give the address.
fn answer_once(head: String, body: Vec<u8>) -> Result<String> {
    answer_and_hold(head, body, std::time::Duration::ZERO)
}

/// [`answer_once`], and then keep the connection open for `hold` without
/// sending anything more: a reader that waits for the end waits that long.
fn answer_and_hold(head: String, body: Vec<u8>, hold: std::time::Duration) -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut request = [0_u8; 4096];
            let _ = std::io::Read::read(&mut stream, &mut request);
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&body);
            std::thread::sleep(hold);
        }
    });
    Ok(format!("http://{addr}/"))
}

/// A GET that stays on loopback, whatever proxy the environment names.
async fn get(url: &str) -> Result<reqwest::Response> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .build()?
        .get(url)
        .send()
        .await?)
}

/// A chunked body of `len` bytes.
fn chunked(len: usize) -> (String, Vec<u8>) {
    let mut body = Vec::new();
    for chunk in vec![b'x'; len].chunks(1000) {
        body.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        body.extend_from_slice(chunk);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(b"0\r\n\r\n");
    (
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n".to_string(),
        body,
    )
}

#[tokio::test]
async fn a_body_within_the_limit_is_read_whole() -> Result<()> {
    let (head, body) = chunked(5000);
    let url = answer_once(head, body)?;
    let text = text_within(get(&url).await?, 5000)
        .await
        .map_err(crate::s3::Error::from)?;
    ensure!(text.len() == 5000 && text.bytes().all(|b| b == b'x'));
    Ok(())
}

/// Without a `Content-Length`, the body is refused once the bytes read pass
/// the limit.
#[tokio::test]
async fn a_body_that_goes_past_the_limit_is_refused() -> Result<()> {
    let (head, body) = chunked(5001);
    let url = answer_once(head, body)?;
    match text_within(get(&url).await?, 5000).await {
        Err(BodyError::TooLong { limit: 5000 }) => Ok(()),
        other => bail!("expected TooLong, got {other:?}"),
    }
}

/// A declared length over the limit is refused before anything is read: the
/// server here declares far more than it sends.
#[tokio::test]
async fn a_declared_length_over_the_limit_is_refused_unread() -> Result<()> {
    let head =
        "HTTP/1.1 200 OK\r\ncontent-length: 1099511627776\r\nconnection: close\r\n\r\n".to_string();
    let url = answer_once(head, b"<a/>".to_vec())?;
    match text_within(get(&url).await?, 32 << 20).await {
        Err(BodyError::TooLong { .. }) => Ok(()),
        other => bail!("expected TooLong, got {other:?}"),
    }
}

#[tokio::test]
async fn a_body_that_is_not_utf8_is_read_lossily() -> Result<()> {
    let head = "HTTP/1.1 200 OK\r\ncontent-length: 3\r\nconnection: close\r\n\r\n".to_string();
    let url = answer_once(head, vec![b'a', 0xff, b'b'])?;
    let text = text_within(get(&url).await?, 3)
        .await
        .map_err(crate::s3::Error::from)?;
    ensure!(text == "a\u{fffd}b");
    Ok(())
}

fn loopback_s3(endpoint: String) -> crate::s3::S3 {
    crate::s3::S3::new(
        &crate::s3::Credentials::new("test", &secrecy::SecretString::new("test".into())),
        &crate::s3::Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

/// A listing that declares a body longer than the limit for XML answers is
/// refused before it is read.
#[tokio::test]
async fn a_listing_longer_than_the_limit_is_refused() -> Result<()> {
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        super::XML_LIMIT + 1
    );
    let url = answer_once(head, b"<ListBucketResult>".to_vec())?;
    let s3 = loopback_s3(url.trim_end_matches('/').to_string());
    match crate::s3::actions::ListObjectsV2::new(None, None, None)
        .request(&s3)
        .await
    {
        Err(crate::s3::Error::Other(message)) if message.contains("longer than") => Ok(()),
        other => bail!("expected the listing to be refused, got {other:?}"),
    }
}

/// An error body longer than its limit is not read, and the error keeps its
/// status (what retries go by).
#[tokio::test]
async fn an_error_body_longer_than_the_limit_keeps_its_status() -> Result<()> {
    let (_, body) = chunked(super::ERROR_LIMIT + 1);
    let head =
        "HTTP/1.1 503 Service Unavailable\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n"
            .to_string();
    let url = answer_once(head, body)?;
    let s3 = loopback_s3(url.trim_end_matches('/').to_string());
    match crate::s3::actions::ListObjectsV2::new(None, None, None)
        .request(&s3)
        .await
    {
        Err(crate::s3::Error::Api(api))
            if api.status == 503 && api.code.is_none() && api.details.contains("not read") =>
        {
            Ok(())
        }
        other => bail!("expected a 503 with its body not read, got {other:?}"),
    }
}

/// A body cut short is a read error that names the URL, as `Response::text`
/// gives it.
#[tokio::test]
async fn a_read_error_names_its_url() -> Result<()> {
    let head = "HTTP/1.1 200 OK\r\ncontent-length: 10\r\nconnection: close\r\n\r\n".to_string();
    let url = answer_once(head, b"abc".to_vec())?;
    match text_within(get(&url).await?, 10).await {
        Err(BodyError::Read(err)) if err.url().is_some_and(|at| at.as_str() == url) => Ok(()),
        other => bail!("expected a read error that names {url}, got {other:?}"),
    }
}

/// An ACL is read up to its limit; a longer one, declared or sent, is refused,
/// the declared one before anything is read.
#[tokio::test]
async fn an_acl_is_read_up_to_its_limit() -> Result<()> {
    use crate::s3::actions::GetObjectAcl;

    let acl = "<AccessControlPolicy/>";
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        acl.len()
    );
    let url = answer_once(head, acl.as_bytes().to_vec())?;
    let s3 = loopback_s3(url.trim_end_matches('/').to_string());
    ensure!(GetObjectAcl::new("key").request_text(&s3).await? == acl);

    // Declared longer than the limit, and nothing sent: refused at once, not
    // after the idle interval.
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        super::ACL_LIMIT + 1
    );
    let url = answer_once(head, Vec::new())?;
    let s3 = loopback_s3(url.trim_end_matches('/').to_string());
    match tokio::time::timeout(
        std::time::Duration::from_secs(5),
        GetObjectAcl::new("key").request_text(&s3),
    )
    .await
    {
        Ok(Err(crate::s3::Error::Other(message))) if message.contains("longer than") => {}
        other => bail!("expected the ACL to be refused at once, got {other:?}"),
    }

    let (head, body) = chunked(super::ACL_LIMIT + 1);
    let url = answer_once(head, body)?;
    let s3 = loopback_s3(url.trim_end_matches('/').to_string());
    match GetObjectAcl::new("key").request_text(&s3).await {
        Err(crate::s3::Error::Other(message)) if message.contains("longer than") => Ok(()),
        other => bail!("expected a long ACL to be refused, got {other:?}"),
    }
}

/// A completion, which a 200 can answer with an `<Error>` in it, is read up to
/// the error budget: its result is a few KiB, with the blanks S3 sends to keep
/// the connection open while it works. A longer one is refused as soon as its
/// declared length or its bytes pass it, while the server still holds the
/// connection, and nothing of it is parsed.
#[tokio::test]
async fn a_completion_is_read_up_to_the_error_limit() -> Result<()> {
    use crate::s3::actions::{CompleteMultipartUpload, Part};
    use std::{collections::BTreeMap, time::Duration};

    let complete = |url: String| async move {
        let s3 = loopback_s3(url.trim_end_matches('/').to_string());
        let parts = BTreeMap::from([(
            1,
            Part {
                etag: "\"e\"".to_string(),
                number: 1,
                checksum: None,
            },
        )]);
        tokio::time::timeout(
            Duration::from_secs(10),
            CompleteMultipartUpload::new("key", "uid", parts, None).request(&s3),
        )
        .await
    };
    let refused = |answer: &std::result::Result<
        crate::s3::error::Result<crate::s3::responses::CompleteMultipartUploadResult>,
        tokio::time::error::Elapsed,
    >| {
        matches!(answer, Ok(Err(crate::s3::Error::Other(message))) if message.contains("longer than"))
    };
    let hold = Duration::from_secs(60);

    // Declared longer, and not sent: refused at once.
    let error = format!(
        "<Error><Code>InternalError</Code><Message>{}</Message></Error>",
        "x".repeat(super::ERROR_LIMIT)
    );
    let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", error.len());
    let answer = complete(answer_and_hold(head, Vec::new(), hold)?).await;
    ensure!(refused(&answer), "declared: {answer:?}");

    // Sent without a length, longer than the budget: refused when it passes.
    let mut body = Vec::new();
    for chunk in error.as_bytes().chunks(1000) {
        body.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        body.extend_from_slice(chunk);
        body.extend_from_slice(b"\r\n");
    }
    let head = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n".to_string();
    let answer = complete(answer_and_hold(head, body, hold)?).await;
    ensure!(refused(&answer), "sent: {answer:?}");

    // A result after the blanks of a long wait is read.
    let result = format!(
        "{}<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><ETag>\"e-1\"</ETag></CompleteMultipartUploadResult>",
        " ".repeat(64 << 10)
    );
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        result.len()
    );
    let read = complete(answer_once(head, result.into_bytes())?).await??;
    ensure!(read.key == "key" && read.e_tag == "\"e-1\"");
    Ok(())
}

/// A bucket list has its own limit, above the one of other XML answers:
/// `RustFS` answers every bucket at once.
#[tokio::test]
async fn a_bucket_list_over_the_xml_limit_is_read() -> Result<()> {
    use crate::s3::actions::ListBuckets;

    let padding = " ".repeat(super::XML_LIMIT);
    let body = format!(
        "<ListAllMyBucketsResult><Buckets><Bucket><Name>b</Name><CreationDate>2026-12-09T00:00:00.000Z</CreationDate></Bucket></Buckets>{padding}</ListAllMyBucketsResult>"
    );
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let url = answer_once(head, body.into_bytes())?;
    let s3 = loopback_s3(url.trim_end_matches('/').to_string());
    let buckets = ListBuckets::new(None).request(&s3).await?;
    ensure!(buckets.buckets.bucket.len() == 1);
    Ok(())
}
