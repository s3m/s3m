//! `UploadPart` with a body read once from a reader.
//!
//! As [`PutObjectReader`](super::PutObjectReader) for a single object: the
//! caller gives the length and the SHA-256 of the part, so the request is
//! signed without reading the part first, and the part is read once, as it is
//! sent, in frames of the framing size. Memory does not grow with its size.
//! The part has to end at its length; a reader that goes on (a part of a
//! larger file) is passed as `reader.take(length)`. A part is consumed by the
//! request: a request that fails is not retried here.
//!
//! An unsigned request (`no_sign_request`) carries the SHA-256 as
//! `x-amz-checksum-sha256`, for the server to check the part. AWS then wants
//! the upload created with `ChecksumAlgorithm::Sha256` (`CreateMultipartUpload`)
//! and each part's checksum given on completion (`Part::checksum`). Cloudflare
//! R2 answers a SHA-256 checksum on a part with `501 NotImplemented` (it takes
//! CRC32 and CRC32C ones), so an unsigned upload through this reader does not
//! work there. Signed requests send no checksum
//! header: the signature covers the digest.
//!
//! <https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html>

use crate::s3::error::{Error, Result};
use crate::s3::{
    S3,
    actions::{Action, response_error, response_etag},
    options::RequestOptions,
    request,
};
use base64ct::{Base64, Encoding};
use reqwest::Method;
use std::{collections::BTreeMap, fmt};
use tokio::io::AsyncRead;

pub struct UploadPartReader<'a, R> {
    key: &'a str,
    upload_id: &'a str,
    part_number: String,
    body: R,
    length: u64,
    sha256: [u8; 32],
    // The SHA-256 in base64, sent as `x-amz-checksum-sha256` when the request is
    // not signed.
    unsigned_checksum: Option<String>,
}

impl<R> fmt::Debug for UploadPartReader<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadPartReader")
            .field("key", &self.key)
            .field("upload_id", &self.upload_id)
            .field("part_number", &self.part_number)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}

impl<'a, R: AsyncRead + Unpin + Send + 'static> UploadPartReader<'a, R> {
    /// Upload the `length` bytes of `body`, whose SHA-256 is `sha256`, as the
    /// part `part_number` (1 to 10,000) of the multipart upload `upload_id` of
    /// the object `key`.
    ///
    /// `body` has to end at `length` bytes: after them, one more read tells a
    /// body that ended from a longer one, and waits for the reader.
    #[must_use]
    pub fn new(
        key: &'a str,
        upload_id: &'a str,
        part_number: u16,
        body: R,
        length: u64,
        sha256: [u8; 32],
    ) -> Self {
        Self {
            key,
            upload_id,
            part_number: part_number.to_string(),
            body,
            length,
            sha256,
            unsigned_checksum: None,
        }
    }

    /// Send the part, and return its `ETag`, which
    /// [`CompleteMultipartUpload`](super::CompleteMultipartUpload) lists. Of
    /// `globals`, only `throttle` applies.
    ///
    /// # Errors
    ///
    /// Will return `Err` if the part is not `length` bytes long or cannot be
    /// read, if the request cannot be sent, if the server refuses it (a part
    /// whose SHA-256 is not `sha256` is refused by the server), or if the
    /// answer has no `ETag`.
    pub async fn request(mut self, s3: &S3, globals: &RequestOptions) -> Result<String> {
        let length = usize::try_from(self.length)
            .map_err(|_| Error::Other(format!("a part of {} bytes is too long", self.length)))?;
        if s3.no_sign_request {
            self.unsigned_checksum = Some(Base64::encode_string(&self.sha256));
        }
        let (url, headers) = self.sign(s3, &self.sha256, None, Some(length))?;
        let response = request::request_with_reader(
            s3.into(),
            url,
            self.http_method()?,
            &headers,
            self.body,
            self.length,
            globals.throttle,
        )
        .await?;

        if !response.status().is_success() {
            return Err(response_error(response).await);
        }
        // The ETag is what the completion names the part by: none confirms nothing,
        // and neither does an empty one, quoted or not.
        match response_etag(response.headers(), "UploadPart")? {
            Some(etag) if !unquoted(etag.as_bytes()).is_empty() => Ok(etag.to_str()?.to_string()),
            _ => Err(Error::Other(format!(
                "UploadPart answered part {} without an ETag",
                self.part_number
            ))),
        }
    }
}

/// An `ETag` without the blanks and the quotes around it, and the blanks
/// inside the quotes.
fn unquoted(etag: &[u8]) -> &[u8] {
    let etag = etag.trim_ascii();
    etag.strip_prefix(b"\"")
        .and_then(|inner| inner.strip_suffix(b"\""))
        .map_or(etag, <[u8]>::trim_ascii)
}

impl<R> Action for UploadPartReader<'_, R> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::PUT)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        self.unsigned_checksum.as_deref().map(|checksum| {
            // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html>
            BTreeMap::from([("x-amz-checksum-sha256", checksum)])
        })
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        Some(BTreeMap::from([
            ("partNumber", self.part_number.as_str()),
            ("uploadId", self.upload_id),
        ]))
    }

    fn path(&self) -> Option<Vec<&str>> {
        Some(self.key.split('/').collect())
    }
}

#[cfg(test)]
#[path = "uploadpartreader_tests.rs"]
mod tests;
