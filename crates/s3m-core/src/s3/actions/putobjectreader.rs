//! `PutObject` with a body read once from a reader.
//!
//! The caller gives the length and the SHA-256 of the body, so the request is
//! signed without reading the body first, and the body is read once, as it is
//! sent, in chunks of the framing size: memory does not grow with its size.
//! A body is consumed by the request: a request that fails is not retried
//! here, since its body cannot be read again.
//!
//! A signed request carries the SHA-256 as `x-amz-content-sha256`, and the
//! server refuses a body that is not that digest. An unsigned one
//! (`no_sign_request`) carries it as `x-amz-checksum-sha256`, which the server
//! checks the same way. [`PutObjectReader::checksum_sha256`] sends it as
//! `x-amz-checksum-sha256` on a signed request too, as the AWS documentation
//! asks of an upload that gets an Object Lock retention.
//! [`PutObjectReader::object_lock`] gives the object a retention or a legal
//! hold of its own.

use crate::s3::error::{Error, Result};
use crate::s3::{
    S3,
    actions::{Action, response_error, response_etag, upload_response_headers},
    object_lock::ObjectLock,
    options::RequestOptions,
    request,
};
use base64ct::{Base64, Encoding};
use reqwest::Method;
use std::{collections::BTreeMap, fmt};
use tokio::io::AsyncRead;

pub struct PutObjectReader<'a, R> {
    key: &'a str,
    body: R,
    length: u64,
    sha256: [u8; 32],
    if_none_match: bool,
    // The SHA-256 in base64, sent as `x-amz-checksum-sha256`: asked for
    // (`checksum_sha256`), or set when the request is not signed.
    checksum: Option<String>,
    // Whether the checksum was asked for, so the request names its algorithm.
    checksum_requested: bool,
    object_lock: Option<ObjectLock>,
}

impl<R> fmt::Debug for PutObjectReader<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("PutObjectReader");
        debug
            .field("key", &self.key)
            .field("length", &self.length)
            .field("if_none_match", &self.if_none_match);
        // Only what was set, so that a builder without these options prints
        // what it printed before they existed.
        if self.checksum_requested {
            debug.field("checksum_sha256", &true);
        }
        if let Some(object_lock) = &self.object_lock {
            debug.field("object_lock", object_lock);
        }
        debug.finish_non_exhaustive()
    }
}

impl<'a, R: AsyncRead + Unpin + Send + 'static> PutObjectReader<'a, R> {
    /// Upload the `length` bytes of `body`, whose SHA-256 is `sha256`, as the
    /// object `key`.
    ///
    /// `body` has to end at `length` bytes: after them, one more read tells a
    /// body that ended from a longer one, and waits for the reader. A reader
    /// that stays open (a pipe, a socket) is passed as `reader.take(length)`.
    #[must_use]
    pub const fn new(key: &'a str, body: R, length: u64, sha256: [u8; 32]) -> Self {
        Self {
            key,
            body,
            length,
            sha256,
            if_none_match: false,
            checksum: None,
            checksum_requested: false,
            object_lock: None,
        }
    }

    /// Give the object the retention, the legal hold, or both, of
    /// `object_lock`, sent as `x-amz-object-lock-mode`,
    /// `x-amz-object-lock-retain-until-date` and `x-amz-object-lock-legal-hold`
    /// (signed), as [`PutObject`](super::PutObject) does. The bucket has to have
    /// Object Lock enabled.
    ///
    /// A lock that sets anything, a legal hold alone included (also
    /// `legal_hold: Some(false)`, which sends `OFF`), turns on
    /// [`Self::checksum_sha256`]. This is a choice made for AWS: its
    /// documentation refuses an upload with a retention that has no checksum,
    /// and the digest is already given, so it costs nothing. Other providers
    /// may differ: Cloudflare R2 lists these PUT headers as unsupported, and
    /// Backblaze B2 does not document the checksum headers with them.
    ///
    /// A later call is merged into the lock of an earlier one, field by field:
    /// a retention or a legal hold it sets (`Some`, `Some(false)` included)
    /// replaces the earlier one, a field it leaves `None` keeps the earlier
    /// value. So a retention and then a legal hold send both, and an empty
    /// [`ObjectLock`] (`ObjectLock::default()`) changes nothing: it neither
    /// clears an earlier lock nor turns the checksum on, and on a builder
    /// without a lock the request stays as it was.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html>
    /// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>
    #[must_use]
    pub fn object_lock(mut self, object_lock: ObjectLock) -> Self {
        let earlier = self.object_lock.take().unwrap_or_default();
        let merged = ObjectLock {
            retention: object_lock.retention.or(earlier.retention),
            legal_hold: object_lock.legal_hold.or(earlier.legal_hold),
        };
        if merged.is_empty() {
            return self;
        }
        self = self.checksum_sha256();
        self.object_lock = Some(merged);
        self
    }

    /// Send the SHA-256 given to [`Self::new`] as `x-amz-checksum-sha256` (in
    /// base64), with `x-amz-sdk-checksum-algorithm: SHA256`, both signed, on a
    /// signed request too: the server checks the body against it as it does
    /// against `x-amz-content-sha256`, and stores it as the object's checksum.
    ///
    /// The AWS documentation requires `Content-MD5` or
    /// `x-amz-sdk-checksum-algorithm` on an upload that gets an Object Lock
    /// retention, a bucket's default retention included, and describes the
    /// refusal of one without them (`400 InvalidRequest`): use this to write to
    /// such a bucket on AWS. It is not sent by default, since providers
    /// differ in the checksums they take (Cloudflare R2 and SHA-256 checksums
    /// on parts, #80); without it the request is unchanged.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>
    /// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html>
    #[must_use]
    pub fn checksum_sha256(mut self) -> Self {
        if self.checksum.is_none() {
            self.checksum = Some(Base64::encode_string(&self.sha256));
        }
        self.checksum_requested = true;
        self
    }

    /// Create the object only if no object is at its key (`If-None-Match: *`):
    /// otherwise the server refuses the request, and
    /// [`Error::is_precondition_failed`] tells it. AWS honours the condition
    /// only on a signed request.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
    #[must_use]
    pub const fn if_none_match(mut self) -> Self {
        self.if_none_match = true;
        self
    }

    /// Send the request, and return the response headers s3m reports, with the
    /// `ETag`. Of `globals`, only `throttle` applies: the body is sent as it is
    /// read (no compression or encryption), and a request that fails is not
    /// retried, since the body cannot be read again.
    ///
    /// # Errors
    ///
    /// Will return `Err` if the body is not `length` bytes long or cannot be
    /// read, if the request cannot be sent, or if the server refuses it (a body
    /// whose SHA-256 is not `sha256` is refused by the server).
    pub async fn request(
        mut self,
        s3: &S3,
        globals: &RequestOptions,
    ) -> Result<BTreeMap<&'static str, String>> {
        let length = usize::try_from(self.length)
            .map_err(|_| Error::Other(format!("a body of {} bytes is too long", self.length)))?;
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

        if response.status().is_success() {
            let mut report = upload_response_headers(response.headers());
            if let Some(etag) = response_etag(response.headers(), "PutObject")? {
                report.insert("ETag", etag.to_str()?.to_string());
            }
            Ok(report)
        } else {
            Err(response_error(response).await)
        }
    }
}

impl<R> Action for PutObjectReader<'_, R> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::PUT)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        let mut headers = BTreeMap::new();
        if self.if_none_match {
            headers.insert("if-none-match", "*");
        }
        if let Some(checksum) = &self.checksum {
            // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html>
            headers.insert("x-amz-checksum-sha256", checksum.as_str());
        }
        if self.checksum_requested {
            // What AWS asks of an upload with an Object Lock retention; it has
            // to name the algorithm of the checksum sent.
            // <https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>
            headers.insert("x-amz-sdk-checksum-algorithm", "SHA256");
        }
        if let Some(object_lock) = &self.object_lock {
            // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html>
            object_lock.apply(&mut headers);
        }
        (!headers.is_empty()).then_some(headers)
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        None
    }

    fn path(&self) -> Option<Vec<&str>> {
        Some(self.key.split('/').collect())
    }
}

#[cfg(test)]
#[path = "putobjectreader_tests.rs"]
mod tests;
