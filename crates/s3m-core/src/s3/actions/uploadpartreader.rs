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
//! work there. Signed requests send no checksum header unless asked for
//! ([`UploadPartReader::checksum_sha256`]): the signature covers the digest.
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
    // The SHA-256 in base64, sent as `x-amz-checksum-sha256`: asked for
    // (`checksum_sha256`), or set when the request is not signed.
    checksum: Option<String>,
    // Whether the checksum was asked for, so the request names its algorithm.
    checksum_requested: bool,
}

impl<R> fmt::Debug for UploadPartReader<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("UploadPartReader");
        debug
            .field("key", &self.key)
            .field("upload_id", &self.upload_id)
            .field("part_number", &self.part_number)
            .field("length", &self.length);
        // Only when asked for, so that a part without it prints what it
        // printed before the option existed.
        if self.checksum_requested {
            debug.field("checksum_sha256", &true);
        }
        debug.finish_non_exhaustive()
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
            checksum: None,
            checksum_requested: false,
        }
    }

    /// Send the SHA-256 given to [`Self::new`] as `x-amz-checksum-sha256` (in
    /// base64), with `x-amz-sdk-checksum-algorithm: SHA256`, both signed, on a
    /// signed request too, as
    /// [`PutObjectReader::checksum_sha256`](super::PutObjectReader::checksum_sha256)
    /// does for a single PUT.
    ///
    /// It belongs to an upload whose object is to carry a SHA-256 composite
    /// checksum, a choice of the caller: create the upload with
    /// `ChecksumAlgorithm::Sha256`
    /// ([`CreateMultipartUpload`](super::CreateMultipartUpload)), send every
    /// part with this checksum, and complete it with each part's
    /// `ChecksumSHA256` (`Part::checksum` of
    /// [`CompleteMultipartUpload`](super::CompleteMultipartUpload)). AWS takes a
    /// part checksum only in an upload created for its algorithm. A signed part
    /// is checked against `x-amz-content-sha256` without it, so an upload with
    /// Object Lock does not need it for that reason. Cloudflare R2 answers a
    /// SHA-256 checksum on a part with `501 NotImplemented` (#80). Without this
    /// the request is unchanged.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html>
    #[must_use]
    pub fn checksum_sha256(mut self) -> Self {
        if self.checksum.is_none() {
            self.checksum = Some(Base64::encode_string(&self.sha256));
        }
        self.checksum_requested = true;
        self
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
        if s3.no_sign_request && self.checksum.is_none() {
            self.checksum = Some(Base64::encode_string(&self.sha256));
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
        let mut headers = BTreeMap::new();
        if let Some(checksum) = &self.checksum {
            // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html>
            headers.insert("x-amz-checksum-sha256", checksum.as_str());
        }
        if self.checksum_requested {
            headers.insert("x-amz-sdk-checksum-algorithm", "SHA256");
        }
        (!headers.is_empty()).then_some(headers)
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
