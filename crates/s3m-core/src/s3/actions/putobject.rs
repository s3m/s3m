use crate::s3::error::{Error, Result};
use crate::s3::{
    S3,
    actions::{Action, response_error, response_etag, upload_response_headers},
    checksum::{
        Checksum, ChecksumAlgorithm, hasher::ChecksumHasher, sha256_md5_digest,
        sha256_md5_digest_with,
    },
    object_lock::ObjectLock,
    options::RequestOptions,
    request::{self, source_changed},
};
use base64ct::{Base64, Encoding};
use bytes::Bytes;
use reqwest::Method;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedSender;

#[derive(Debug)]
pub struct PutObject<'a> {
    key: &'a str,
    file: &'a Path,
    acl: Option<String>,
    meta: Option<BTreeMap<String, String>>,
    sender: Option<UnboundedSender<usize>>,
    additional_checksum: Option<Checksum>,
    object_lock: Option<ObjectLock>,
    if_none_match: bool,
}

impl<'a> PutObject<'a> {
    #[must_use]
    pub const fn new(
        key: &'a str,
        file: &'a Path,
        acl: Option<String>,
        meta: Option<BTreeMap<String, String>>,
        sender: Option<UnboundedSender<usize>>,
        additional_checksum: Option<Checksum>,
        object_lock: Option<ObjectLock>,
    ) -> Self {
        Self {
            key,
            file,
            acl,
            meta,
            sender,
            additional_checksum,
            object_lock,
            if_none_match: false,
        }
    }

    /// Create the object only if no object is at its key (`If-None-Match: *`):
    /// otherwise the server refuses the request, and
    /// [`Error::is_precondition_failed`] tells it.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
    #[must_use]
    pub const fn if_none_match(mut self) -> Self {
        self.if_none_match = true;
        self
    }

    /// # Errors
    ///
    /// Will return `Err` if can not make the request
    pub async fn request(self, s3: &S3, globals: RequestOptions) -> Result<BTreeMap<&str, String>> {
        self.send(s3, globals, None, &mut false)
            .await
            .map(|(headers, _)| headers)
    }

    /// Like [`Self::request`], for a file whose size and BLAKE3 digest were taken
    /// before. `started` is set once the request is about to be sent: until then (the
    /// file read, hashed and found as it was, and the request signed) nothing has left.
    #[cfg(feature = "stream")]
    pub(crate) async fn request_checked(
        self,
        s3: &S3,
        globals: RequestOptions,
        file_size: u64,
        file_blake3: &str,
        started: &mut bool,
    ) -> Result<(BTreeMap<&'static str, String>, Option<Checksum>)> {
        self.send(s3, globals, Some((file_size, file_blake3)), started)
            .await
    }

    async fn digests(
        &mut self,
        size: u64,
        expected_blake3: &str,
    ) -> Result<(Bytes, Bytes, usize, blake3::Hash)> {
        let mut blake3 = blake3::Hasher::new();
        let checksum = self.additional_checksum.as_mut();
        let mut extra = checksum
            .as_deref()
            .filter(|checksum| checksum.algorithm != ChecksumAlgorithm::Sha256)
            .map(Checksum::hasher);
        let (sha, md5, length) = sha256_md5_digest_with(self.file, |bytes| {
            blake3.update(bytes);
            if let Some(hasher) = &mut extra {
                hasher.update(bytes);
            }
        })
        .await?;
        if u64::try_from(length).ok() != Some(size) {
            return Err(source_changed(&format!(
                "size changed from {size} to {length} bytes"
            )));
        }
        let digest = blake3.finalize();
        if digest.to_hex().as_str() != expected_blake3 {
            return Err(source_changed("BLAKE3 checksum changed since it was read"));
        }
        // PutObject's x-amz-checksum-* describes the same payload as the signing digests.
        // <https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>
        if let Some(checksum) = checksum {
            let bytes = extra.map_or_else(|| sha.clone(), ChecksumHasher::finalize);
            checksum.checksum = Base64::encode_string(&bytes);
        }
        Ok((sha, md5, length, digest))
    }

    async fn send(
        mut self,
        s3: &S3,
        globals: RequestOptions,
        source: Option<(u64, &str)>,
        started: &mut bool,
    ) -> Result<(BTreeMap<&'static str, String>, Option<Checksum>)> {
        let (sha, md5, length, expected_blake3) = if let Some((size, digest)) = source {
            let (sha, md5, length, digest) = self.digests(size, digest).await?;
            (sha, md5, length, Some(digest))
        } else {
            let (sha, md5, length) = sha256_md5_digest(self.file).await?;
            (sha, md5, length, None)
        };

        let (url, headers) = &self.sign(s3, sha.as_ref(), Some(md5.as_ref()), Some(length))?;
        #[cfg(test)]
        tests::before_body_open();
        let progress = self.sender.take().map(|sender| {
            let callback: request::ProgressCallback = Arc::new(move |bytes_count| {
                if sender.send(bytes_count).is_err() {
                    log::trace!("Progress receiver dropped");
                }
            });
            callback
        });

        let method = self.http_method()?;
        *started = true;
        let response = request::request_with_file(
            s3.into(),
            url.clone(),
            method,
            headers,
            Some((self.file, expected_blake3)),
            progress,
            globals.throttle,
        )
        .await?;

        if response.status().is_success() {
            let mut h: BTreeMap<&str, String> = upload_response_headers(response.headers());
            if let Some(etag) = response_etag(response.headers(), "PutObject")? {
                h.insert("ETag", etag.to_str()?.to_string());
            }
            Ok((h, self.additional_checksum))
        } else {
            let error = response_error(response).await;
            if !error.is_redirect()
                && let Some((size, digest)) = source
                && matches!(
                    error.code(),
                    Some("BadDigest" | "XAmzContentSHA256Mismatch")
                )
            {
                // The body is read after signing. Check if a rewrite caused the rejection.
                match self.digests(size, digest).await {
                    Err(Error::Io(error)) => {
                        return Err(source_changed(&format!(
                            "could not verify the file: {error}"
                        )));
                    }
                    result => {
                        result?;
                    }
                }
            }
            Err(error)
        }
    }
}

// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>
impl Action for PutObject<'_> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::from_bytes(b"PUT")?)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        let mut map: BTreeMap<&str, &str> = BTreeMap::new();

        // https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectAcl.html
        if let Some(acl) = &self.acl {
            map.insert("x-amz-acl", acl);
        }

        if let Some(meta) = &self.meta {
            for (k, v) in meta {
                map.insert(k, v);
            }
        }

        // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html>
        if let Some(additional_checksum) = &self.additional_checksum {
            map.insert(
                additional_checksum.algorithm.as_amz(),
                &additional_checksum.checksum,
            );
        }

        // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
        if self.if_none_match {
            map.insert("if-none-match", "*");
        }

        // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html>
        if let Some(object_lock) = &self.object_lock {
            object_lock.apply(&mut map);
            // The PutObject reference requires Content-MD5 or
            // x-amz-sdk-checksum-algorithm for an upload with Object Lock
            // parameters. The additional checksum replaces Content-MD5 (#73), so
            // name its algorithm the way the AWS SDKs do.
            if let Some(additional_checksum) = &self.additional_checksum {
                map.insert(
                    "x-amz-sdk-checksum-algorithm",
                    additional_checksum.algorithm.as_algorithm(),
                );
            }
        }

        Some(map)
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        None
    }

    fn path(&self) -> Option<Vec<&str>> {
        Some(self.key.split('/').collect())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::unnecessary_wraps
)]
mod tests {
    use super::*;
    use crate::s3::{Credentials, Region, tools};
    use secrecy::SecretString;
    use std::cell::Cell;

    thread_local! {
        static ON_BODY_OPEN: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
    }

    pub(super) fn before_body_open() {
        if let Some(hook) = ON_BODY_OPEN.take() {
            hook();
        }
    }

    #[cfg(feature = "stream")]
    pub(super) fn on_next_body_open(hook: impl FnOnce() + 'static) {
        ON_BODY_OPEN.set(Some(Box::new(hook)));
    }

    #[test]
    fn test_method() {
        let action = PutObject::new("key", Path::new("/"), None, None, None, None, None);
        assert_eq!(Method::PUT, action.http_method().unwrap());
    }

    /// `If-None-Match: *` is sent, and signed, only when asked for.
    #[test]
    fn test_headers_if_none_match() {
        let s3 = test_s3();
        let plain = PutObject::new("key", Path::new("/"), None, None, None, None, None);
        let (_, headers) = plain
            .sign(&s3, tools::sha256_digest("").as_ref(), None, None)
            .unwrap();
        assert!(!headers.contains_key("if-none-match"));

        let create =
            PutObject::new("key", Path::new("/"), None, None, None, None, None).if_none_match();
        let (_, headers) = create
            .sign(&s3, tools::sha256_digest("").as_ref(), None, None)
            .unwrap();
        assert_eq!(headers.get("if-none-match").map(String::as_str), Some("*"));
        assert!(headers["authorization"].contains("if-none-match"));
    }

    #[test]
    fn test_headers_acl() {
        let test = vec![
            ("private", "private"),
            ("public-read", "public-read"),
            ("public-read-write", "public-read-write"),
            ("authenticated-read", "authenticated-read"),
            ("aws-exec-read", "aws-exec-read"),
            ("bucket-owner-read", "bucket-owner-read"),
            ("bucket-owner-full-control", "bucket-owner-full-control"),
        ];

        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );

        for (acl, expected) in test {
            let action = PutObject::new(
                "key",
                Path::new("/"),
                Some(acl.to_string()),
                None,
                None,
                None,
                None,
            );
            let (_, headers) = action
                .sign(&s3, tools::sha256_digest("").as_ref(), None, None)
                .unwrap();
            assert_eq!(expected, headers.get("x-amz-acl").unwrap());
        }
    }

    #[test]
    fn test_headers_object_lock() {
        use crate::s3::object_lock::{ObjectLock, ObjectLockMode};

        let object_lock = ObjectLock {
            retention: Some((
                ObjectLockMode::Governance,
                "2027-01-01T00:00:00Z".to_string(),
            )),
            legal_hold: Some(true),
        };
        let action = PutObject::new(
            "key",
            Path::new("/"),
            None,
            None,
            None,
            None,
            Some(object_lock),
        );
        let headers = action.headers().unwrap();
        assert_eq!(headers.get("x-amz-object-lock-mode"), Some(&"GOVERNANCE"));
        assert_eq!(
            headers.get("x-amz-object-lock-retain-until-date"),
            Some(&"2027-01-01T00:00:00Z")
        );
        assert_eq!(headers.get("x-amz-object-lock-legal-hold"), Some(&"ON"));
    }

    // #73: with --checksum there is no Content-MD5, which the PutObject reference asks
    // for when the upload carries Object Lock parameters, unless the request names the
    // checksum algorithm. Without Object Lock the header is not sent.
    #[test]
    fn test_headers_object_lock_with_checksum_names_the_algorithm() {
        use crate::s3::{
            checksum::ChecksumAlgorithm,
            object_lock::{ObjectLock, ObjectLockMode},
        };

        let checksum = || {
            Some(Checksum {
                algorithm: ChecksumAlgorithm::Sha256,
                checksum: "checksum-value".to_string(),
            })
        };
        let object_lock = ObjectLock {
            retention: Some((
                ObjectLockMode::Governance,
                "2027-01-01T00:00:00Z".to_string(),
            )),
            legal_hold: None,
        };

        let action = PutObject::new(
            "key",
            Path::new("/"),
            None,
            None,
            None,
            checksum(),
            Some(object_lock.clone()),
        );
        let headers = action.headers().unwrap();
        assert_eq!(
            headers.get("x-amz-checksum-sha256"),
            Some(&"checksum-value")
        );
        assert_eq!(headers.get("x-amz-sdk-checksum-algorithm"), Some(&"SHA256"));

        let action = PutObject::new("key", Path::new("/"), None, None, None, checksum(), None);
        let headers = action.headers().unwrap();
        assert_eq!(headers.get("x-amz-sdk-checksum-algorithm"), None);

        let action = PutObject::new(
            "key",
            Path::new("/"),
            None,
            None,
            None,
            None,
            Some(object_lock),
        );
        let headers = action.headers().unwrap();
        assert_eq!(headers.get("x-amz-sdk-checksum-algorithm"), None);
    }

    fn test_s3() -> S3 {
        S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        )
    }

    #[test]
    fn test_sign_sends_content_md5_without_additional_checksum() {
        let action = PutObject::new("key", Path::new("/"), None, None, None, None, None);
        let (_, headers) = action
            .sign(
                &test_s3(),
                tools::sha256_digest("").as_ref(),
                Some(b"0123456789abcdef"),
                None,
            )
            .unwrap();
        assert_eq!(
            Some(&"MDEyMzQ1Njc4OWFiY2RlZg==".to_string()),
            headers.get("content-md5")
        );
        assert!(
            headers
                .get("authorization")
                .unwrap()
                .contains("content-md5;")
        );
    }

    // --no-sign-request sends no authorization, but the request still needs its
    // Content-Length (S3 rejects a chunked upload), its integrity header and the
    // action's own headers.
    #[test]
    fn test_unsigned_request_keeps_body_and_action_headers() {
        let s3 = S3::new(
            &Credentials::new("", &SecretString::new("".into())),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            true,
        );
        // Names that differ only in case are one header, as when signed; the map's
        // order decides which value is kept.
        let meta = BTreeMap::from([
            ("x-amz-meta-Owner".to_string(), "other".to_string()),
            ("x-amz-meta-owner".to_string(), " me ".to_string()),
        ]);
        let action = PutObject::new(
            "key",
            Path::new("/"),
            Some("public-read".to_string()),
            Some(meta),
            None,
            None,
            None,
        );
        let (_, headers) = action
            .sign(
                &s3,
                tools::sha256_digest("").as_ref(),
                Some(b"0123456789abcdef"),
                Some(11),
            )
            .unwrap();
        assert_eq!(
            headers,
            BTreeMap::from([
                ("content-length".to_string(), "11".to_string()),
                (
                    "content-md5".to_string(),
                    "MDEyMzQ1Njc4OWFiY2RlZg==".to_string()
                ),
                ("x-amz-acl".to_string(), "public-read".to_string()),
                ("x-amz-meta-owner".to_string(), "me".to_string()),
            ])
        );
    }

    // <https://github.com/s3m/s3m/issues/73>: Cloudflare R2 rejects Content-MD5
    // together with an x-amz-checksum-* header.
    #[test]
    fn test_sign_omits_content_md5_with_additional_checksum() {
        use crate::s3::checksum::ChecksumAlgorithm;

        let checksum = Checksum {
            algorithm: ChecksumAlgorithm::Sha256,
            checksum: "uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=".to_string(),
        };
        let action = PutObject::new(
            "key",
            Path::new("/"),
            None,
            None,
            None,
            Some(checksum),
            None,
        );
        let (_, headers) = action
            .sign(
                &test_s3(),
                tools::sha256_digest("").as_ref(),
                Some(b"0123456789abcdef"),
                None,
            )
            .unwrap();
        assert_eq!(None, headers.get("content-md5"));
        assert_eq!(
            Some(&"uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=".to_string()),
            headers.get("x-amz-checksum-sha256")
        );
        let authorization = headers.get("authorization").unwrap();
        assert!(!authorization.contains("content-md5"));
        assert!(authorization.contains("x-amz-checksum-sha256"));
    }

    #[test]
    fn test_sign() {
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );

        let action = PutObject::new("key", Path::new("/"), None, None, None, None, None);
        let (url, headers) = action
            .sign(&s3, tools::sha256_digest("").as_ref(), None, None)
            .unwrap();
        assert_eq!(
            "https://s3.us-west-1.amazonaws.com/awsexamplebucket1/key",
            url.as_str()
        );
        assert!(
            headers
                .get("authorization")
                .unwrap()
                .starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE")
        );
    }
}

// The tests of uploads through the streaming engine, which needs the `stream`
// feature.
#[cfg(all(test, feature = "stream"))]
#[path = "putobject_stream_tests.rs"]
mod stream_tests;
