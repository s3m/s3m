//! The bodies of S3 answers that are read whole (control answers and error
//! documents), read up to a limit so an endpoint cannot make the process
//! allocate without bound. Streamed downloads do not go through here.

use crate::s3::error::Error;
use reqwest::Response;

/// The most bytes of a successful XML answer that are read. A page of 1,000
/// entries with 1,024-byte keys escaped in XML is about 8 MiB.
pub(crate) const XML_LIMIT: usize = 32 << 20;

/// The most bytes of a bucket list that are read. AWS pages it (10,000 buckets,
/// about 2 MiB), but `RustFS` answers every bucket at once, whatever
/// `max-buckets` asks: this is over a million buckets.
pub(crate) const BUCKETS_LIMIT: usize = 256 << 20;

/// The most bytes of a successful `CompleteMultipartUpload` answer that are
/// read: its result is a few KiB, with the blanks S3 sends to keep the
/// connection open while it works, and it may be an `<Error>` document, which
/// has the error budget.
pub(crate) const COMPLETION_LIMIT: usize = ERROR_LIMIT;

/// The most bytes of an ACL that are read: one has at most 100 grants.
pub(crate) const ACL_LIMIT: usize = 1 << 20;

/// The most bytes of an error document that are read: one is a few KiB.
pub(crate) const ERROR_LIMIT: usize = 1 << 20;

/// What was found reading a body that is read whole.
#[derive(Debug)]
pub(crate) enum BodyError {
    /// The body could not be read.
    Read(reqwest::Error),
    /// The body is longer than `limit` bytes; it was not read past it.
    TooLong { limit: usize },
}

impl From<BodyError> for Error {
    fn from(err: BodyError) -> Self {
        match err {
            BodyError::Read(err) => Self::Http(err),
            BodyError::TooLong { limit } => Self::Other(format!(
                "the S3 answer is longer than {limit} bytes, and was not read"
            )),
        }
    }
}

/// Read the body of `response` as text, refusing one longer than `limit`
/// bytes: before reading when its `Content-Length` says so, otherwise once
/// the bytes read pass it. S3 answers in UTF-8: text that is not is read
/// lossily, as `Response::text` does without reqwest's `charset` feature (the
/// `charset` of a `Content-Type` is not followed). The limit counts the bytes
/// read: each byte that is not UTF-8 becomes U+FFFD, three bytes, so the text
/// of such an answer can be up to three times as long.
pub(crate) async fn text_within(response: Response, limit: usize) -> Result<String, BodyError> {
    let bytes = bytes_within(response, limit).await?;
    Ok(match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(err) => String::from_utf8_lossy(err.as_bytes()).into_owned(),
    })
}

/// Read the body of `response` as bytes, refusing one longer than `limit`
/// bytes: before reading when its `Content-Length` says so, otherwise once
/// the bytes read pass it. For an answer whose reader decodes it itself.
pub(crate) async fn bytes_within(
    mut response: Response,
    limit: usize,
) -> Result<Vec<u8>, BodyError> {
    let declared = response.content_length();
    if declared.is_some_and(|len| usize::try_from(len).map_or(true, |len| len > limit)) {
        return Err(BodyError::TooLong { limit });
    }
    // Reserve what is declared, never more than a small first step.
    let first = declared
        .and_then(|len| usize::try_from(len).ok())
        .unwrap_or(0);
    let mut bytes = Vec::with_capacity(first.min(64 << 10));
    // As `Response::text` does, a read error names the URL it was reading.
    let url = response.url().clone();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| BodyError::Read(err.with_url(url.clone())))?
    {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err(BodyError::TooLong { limit });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
#[path = "body_tests.rs"]
mod tests;
