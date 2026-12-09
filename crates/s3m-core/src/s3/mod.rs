pub mod actions;
pub mod checksum;
pub mod credentials;
pub mod error;
pub mod limits;
pub mod object_lock;
pub mod options;
pub mod region;
pub mod request;
pub mod responses;
pub mod signature;
pub mod tools;
pub use self::{
    credentials::Credentials,
    error::{ApiError, Error},
    object_lock::{ObjectLock, ObjectLockMode},
    options::RequestOptions,
    region::Region,
    signature::Signature,
};

use crate::s3::error::Result;
use crate::s3::tools::{sha256_digest, write_hex_bytes};
use request::{CONNECT_TIMEOUT, Transport};
use reqwest::{Client, redirect::Policy};
use std::fmt;
use url::Url;

/// The authority of `url` without its user info: what an HTTP client sends
/// as `Host` (the port only when it is not the scheme's default, an IPv6
/// address in brackets).
pub(crate) fn endpoint_authority(url: &Url) -> &str {
    url.authority().rsplit('@').next().unwrap_or_default()
}

/// The reqwest client of an `S3`: through the proxy the environment names, or
/// directly when `direct`.
#[allow(clippy::expect_used)]
fn s3_client(direct: bool) -> Client {
    // An S3 redirect needs a new signature for the new host. In particular,
    // following a 303 as GET can mistake a receipt's ETag for a PUT's ETag.
    // Like Client::new, keep the infallible API and fail if TLS cannot initialize.
    let builder = Client::builder()
        .redirect(Policy::none())
        .connect_timeout(CONNECT_TIMEOUT);
    let builder = if direct { builder.no_proxy() } else { builder };
    builder.build().expect("initialize S3 HTTP client")
}

#[derive(Debug, Clone)]
pub struct S3 {
    // AWS Credentials
    credentials: Credentials,
    // AWS Region
    region: Region,
    // bucket name
    bucket: Option<String>,
    // sign request
    no_sign_request: bool,
    // shared HTTP client for connection pooling and TLS session reuse
    client: Client,
    transport: Transport,
}

impl fmt::Display for S3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Write the formatted representation to the provided formatter
        write!(
            f,
            "credentials: {:#?}\nregion: {:#?}\nbucket: {:#?}\nno_sign_request: {}",
            self.credentials, self.region, self.bucket, self.no_sign_request
        )
    }
}

// Amazon S3 API Reference
// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_Operations.html>
impl S3 {
    #[must_use]
    pub fn new(
        credentials: &Credentials,
        region: &Region,
        bucket: Option<String>,
        no_sign_request: bool,
    ) -> Self {
        Self {
            credentials: credentials.clone(),
            region: region.clone(),
            bucket,
            no_sign_request,
            client: s3_client(false),
            transport: Transport::new(),
        }
    }

    /// The same client, connecting directly: neither its S3 actions nor
    /// [`S3::client`] go through a proxy, whatever `HTTP_PROXY`,
    /// `HTTPS_PROXY`, `ALL_PROXY` or `NO_PROXY` say. For an endpoint whose
    /// traffic has to stay where it is, such as plain http on a loopback
    /// address. [`S3::new`] takes the proxy from the environment.
    #[must_use]
    pub fn without_proxy(mut self) -> Self {
        self.client = s3_client(true);
        self.transport = Transport::direct().strict(self.transport.is_strict());
        self
    }

    /// The same client, taking an answer of its S3 actions as success only
    /// when it is `200` (also to a DELETE), `204` to a DELETE, or `206` to a
    /// GET or a HEAD that asks for a part of the object (a `Range` or a
    /// `partNumber`). Another 2xx, such as `202 Accepted`
    /// from a gateway that queues requests, says the request was received, not
    /// done: it is an error. [`S3::new`] takes any 2xx. Direct requests through
    /// [`S3::client`] are not checked.
    #[must_use]
    pub fn strict_status(mut self) -> Self {
        self.transport = self.transport.strict(true);
        self
    }

    /// The reqwest client for direct requests. It has a 60-second connect timeout
    /// and does not follow redirects. S3 actions use the managed transport.
    #[must_use]
    pub const fn client(&self) -> &Client {
        &self.client
    }

    pub(crate) const fn transport(&self) -> &Transport {
        &self.transport
    }

    #[cfg(test)]
    pub(crate) fn set_test_transport(&mut self, transport: Transport) {
        self.transport = transport;
    }

    #[must_use]
    pub fn bucket(&self) -> Option<&str> {
        self.bucket.as_deref()
    }

    #[must_use]
    pub fn with_bucket(&self, bucket: Option<String>) -> Self {
        let mut s3 = self.clone();
        s3.bucket = bucket;
        s3
    }

    // use it to identify the connection and keep track of the uploaded files so that the same file
    // could be uploaded into multiple provider/buckets
    #[must_use]
    pub fn hash(&self) -> String {
        let mut hash = String::new();

        hash.push_str(self.credentials.aws_access_key_id());
        hash.push_str(self.credentials.aws_secret_access_key());
        hash.push_str(&self.region.endpoint());

        if let Some(bucket) = &self.bucket {
            hash.push_str(bucket);
        }

        write_hex_bytes(sha256_digest(&hash).as_ref())
    }

    #[cfg(feature = "stream")]
    /// Store the endpoint and bucket as one space-free field in the state key.
    /// An endpoint containing userinfo or query parameters may itself carry a
    /// secret. In that case only its fingerprint goes on disk.
    pub(crate) fn upload_host(&self) -> String {
        Self::encode_upload_host(
            &self.region.endpoint(),
            self.bucket().unwrap_or_default(),
            true,
        )
    }

    #[cfg(feature = "stream")]
    /// Early v2 directories hashed the configured spelling directly. None
    /// without a bucket: such a key may have been written for another route
    /// (#115).
    pub(crate) fn previous_upload_host(&self) -> Option<String> {
        let bucket = self.bucket()?;
        Some(Self::encode_upload_host(
            &self.region.endpoint(),
            bucket,
            false,
        ))
    }

    #[cfg(feature = "stream")]
    pub(crate) fn matches_upload_host(&self, saved: &str) -> bool {
        let current = self.upload_host();
        if current == saved {
            return true;
        }
        let Some(fields) = saved.strip_prefix("v2-") else {
            return false;
        };
        // A key of the earlier two-field form is this client's only with a
        // bucket: without one it named three routes as one (#115), and is
        // never taken for any of them.
        let mut pairs = url::form_urlencoded::parse(fields.as_bytes());
        matches!((pairs.next(), pairs.next(), pairs.next()),
            (Some((name, endpoint)), Some((field, bucket)), None)
                if name == "endpoint" && field == "bucket" && !bucket.is_empty()
                && Self::encode_upload_host(&endpoint, &bucket, true) == current)
    }

    #[cfg(feature = "stream")]
    fn encode_upload_host(raw: &str, bucket: &str, normalize: bool) -> String {
        let endpoint = if raw.contains(['@', '?', '#']) {
            format!("blake3:{}", blake3::hash(raw.as_bytes()))
        } else if normalize {
            // The route of the requests: with a bucket, the endpoint without
            // its trailing slashes, as `endpoint` sends it; without one, the
            // path as it is (`/base/` sends `/base//key`, `http://host` and
            // `http://host/` both send `/key`).
            Self::base_url(raw).map_or_else(
                |_| raw.to_owned(),
                |url| {
                    if bucket.is_empty() {
                        url.as_str().to_owned()
                    } else {
                        url.as_str().trim_end_matches('/').to_owned()
                    }
                },
            )
        } else {
            raw.to_owned()
        };
        let mut host = url::form_urlencoded::Serializer::new(String::new());
        host.append_pair("endpoint", &endpoint)
            .append_pair("bucket", bucket);
        // Without a bucket, the state once took the endpoint without its
        // trailing slashes, which named three routes as one (#115): a key of
        // that form is never taken for one of these.
        if normalize && bucket.is_empty() {
            host.append_pair("route", "as-sent");
        }
        format!("v2-{}", host.finish())
    }

    /// # Errors
    /// Will return an error if the endpoint is invalid
    pub fn endpoint(&self) -> Result<Url> {
        let mut base = Self::base_url(&self.region.endpoint())?;
        if let Some(bucket) = &self.bucket {
            // One segment, as it is: never a bucket the URL parser would
            // make another one of (`.`, `..`, a tab, a line break), nor a
            // path of several.
            if bucket.is_empty() || bucket.contains('/') {
                return Err(crate::s3::error::Error::Other(format!(
                    "the bucket name {bucket:?} cannot be sent as it is"
                )));
            }
            // Every trailing slash of the endpoint goes, as the state of a
            // multipart upload takes the endpoint without them: `/prefix/`
            // and `/prefix//` name the same route.
            while base.path().len() > 1 && base.path().ends_with('/') {
                let before = base.path().len();
                base.path_segments_mut()
                    .map_err(|()| {
                        crate::s3::error::Error::Other("the endpoint cannot have a path".into())
                    })?
                    .pop_if_empty();
                if base.path().len() == before {
                    break;
                }
            }
            actions::push_segments(&mut base, [bucket.as_str()])?;
        }
        Ok(base)
    }

    fn base_url(endpoint: &str) -> Result<Url> {
        let url = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
            Url::parse(endpoint)?
        } else {
            Url::parse(&format!("https://{endpoint}"))?
        };
        Ok(url)
    }
}

#[cfg(test)]
#[path = "without_proxy_tests.rs"]
mod without_proxy_tests;

#[cfg(test)]
#[path = "strict_status_tests.rs"]
mod strict_status_tests;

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
    use secrecy::SecretString;

    /// The host a request is signed for is what a client sends as `Host`:
    /// no path, no user info, the port only when it is not the default (#114).
    #[test]
    fn the_signed_host_is_the_authority_a_client_sends() {
        for (url, host) in [
            ("http://h:9000/", "h:9000"),
            ("http://h:9000//prefix/", "h:9000"),
            ("https://h:443/", "h"),
            ("http://h:80", "h"),
            ("https://h:8443/b", "h:8443"),
            ("http://[::1]:9000/", "[::1]:9000"),
            ("http://user:pass@h:9000/", "h:9000"),
        ] {
            assert_eq!(endpoint_authority(&Url::parse(url).unwrap()), host, "{url}");
        }
    }

    /// The bucket is one segment, sent as it is, under any endpoint path, or
    /// refused: never a bucket the URL would make another one of (#113).
    #[test]
    fn a_bucket_is_sent_as_it_is_or_refused() {
        let path = |endpoint: &str, bucket: &str| {
            S3::new(
                &Credentials::new("a", &SecretString::new("b".into())),
                &Region::custom("r", endpoint),
                Some(bucket.to_string()),
                false,
            )
            .endpoint()
            .map(|url| url.path().to_string())
            .map_err(|e| e.to_string())
        };
        for (endpoint, bucket, sent) in [
            ("http://h:9000", "bucket", "/bucket"),
            ("http://h:9000/", "bucket", "/bucket"),
            ("http://h:9000/prefix", "bucket", "/prefix/bucket"),
            ("http://h:9000/prefix/", "bucket", "/prefix/bucket"),
            ("http://h:9000/prefix//", "bucket", "/prefix/bucket"),
            ("http://h:9000/prefix///", "bucket", "/prefix/bucket"),
            ("http://h:9000//", "bucket", "/bucket"),
            ("http://h:9000/a//b/", "bucket", "/a//b/bucket"),
            ("http://h:9000", "my.bucket-1", "/my.bucket-1"),
            ("http://h:9000", "my%20b", "/my%2520b"),
            ("http://h:9000", "a\\b", "/a%5Cb"),
        ] {
            assert_eq!(
                path(endpoint, bucket).as_deref(),
                Ok(sent),
                "{endpoint} {bucket:?}"
            );
        }
        for (endpoint, bucket) in [
            ("http://h:9000", "myb\t"),
            ("http://h:9000", "myb\n"),
            ("http://h:9000", "my\rb"),
            ("http://h:9000", "."),
            ("http://h:9000/prefix", ".."),
            ("http://h:9000", "a/../b"),
            ("http://h:9000", "a/b"),
            ("http://h:9000", ""),
        ] {
            let answer = path(endpoint, bucket);
            assert!(
                answer
                    .as_ref()
                    .is_err_and(|err| err.contains("cannot be sent as it is")),
                "{endpoint} {bucket:?}: {answer:?}"
            );
        }
    }

    #[test]
    fn test_s3() {
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );

        assert_eq!(
            s3.hash(),
            "bc8cea3065fd34a0b9cda467e3ace6bae7737d046e0dd3d449381a33508c24ae"
        );
    }

    #[test]
    fn test_s3_endpoint() {
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );

        assert_eq!(
            s3.endpoint().unwrap().as_str(),
            "https://s3.us-west-1.amazonaws.com/awsexamplebucket1"
        );
    }
}
