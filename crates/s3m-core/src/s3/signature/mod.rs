//!  S3 signature v4
//! <https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html>

use crate::s3::error::{Error, Result};
use crate::{
    s3::S3,
    s3::tools::{sha256_digest, sha256_hmac, write_hex_bytes},
};
use base64ct::{Base64, Encoding};
use jiff::Timestamp;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode, utf8_percent_encode};
use reqwest::Method;
use std::collections::BTreeMap;
use url::Url;

static APP_USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"),);

#[derive(Debug)]
pub struct Signature<'a> {
    // S3
    auth: &'a S3,
    // AWS-service
    aws_service: &'a str,
    // The HTTPRequestMethod
    http_method: Method,
    // The HTTP request headers
    pub headers: BTreeMap<String, String>,
    // current date & time
    datetime: Timestamp,
}

impl<'a> Signature<'a> {
    /// # Errors
    ///
    /// Will return `Err` if can't parse the url
    pub fn new(s3: &'a S3, aws_service: &'a str, http_method: Method) -> Result<Self> {
        Ok(Self {
            auth: s3,
            aws_service,
            http_method,
            datetime: Timestamp::now(),
            headers: BTreeMap::new(),
        })
    }

    /// Need the the HexEncode(Hash(RequestPayload))
    ///
    /// # Errors
    /// Will return `Err` if can not make the request
    pub fn sign(
        &mut self,
        url: &Url,
        digest_sha256: &[u8],
        digest_md5: Option<&[u8]>,
        length: Option<usize>,
        custom_headers: Option<BTreeMap<&str, &str>>,
    ) -> Result<BTreeMap<String, String>> {
        let current_date = self.datetime.strftime("%Y%m%d").to_string();
        let current_datetime = self.datetime.strftime("%Y%m%dT%H%M%SZ").to_string();

        // The host the request goes to, as its client sends it: not the
        // configured endpoint text, which may end with `/` or hold a path.
        self.add_header("host", crate::s3::endpoint_authority(url));
        self.add_header("x-amz-date", &current_datetime);
        self.add_header("User-Agent", APP_USER_AGENT);
        self.add_header("x-amz-content-sha256", &write_hex_bytes(digest_sha256));

        if let Some(length) = length {
            self.add_header("content-length", format!("{length}").as_ref());
        }

        if let Some(md5) = digest_md5 {
            self.add_header("Content-MD5", &Base64::encode_string(md5));
        }

        if let Some(headers) = custom_headers {
            for (k, v) in &headers {
                self.add_header(k, v);
            }
        }

        // let canonical_headers = canonical_headers(&self.headers);
        let signed_headers = signed_headers(&self.headers);

        // https://docs.aws.amazon.com/general/latest/gr/sigv4_signing.html
        // 1. Create a canonical request for Signature Version 4
        //
        //     CanonicalRequest =
        //         HTTPRequestMethod + '\n' +
        //         CanonicalURI + '\n' +
        //         CanonicalQueryString + '\n' +
        //         CanonicalHeaders + '\n' +
        //         SignedHeaders + '\n' +
        //         HexEncode(Hash(RequestPayload))
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            self.http_method,
            canonical_uri(url)?,
            canonical_query_string(url),
            canonical_headers(&self.headers),
            signed_headers,
            write_hex_bytes(digest_sha256)
        );

        // println!("canonical request: \n---\n{}\n---\n", canonical_request);

        // 2. Create a string to sign for Signature Version 4
        //
        //     StringToSign =
        //         Algorithm + \n +
        //         RequestDateTime + \n +
        //         CredentialScope + \n +
        //         HashedCanonicalRequest
        //
        let scope = format!(
            "{}/{}/{}/aws4_request",
            current_date,
            self.auth.region.name(),
            self.aws_service
        );
        let canonical_request_hash = sha256_digest(canonical_request);
        let string_to_sign =
            string_to_sign(&current_datetime, &scope, canonical_request_hash.as_ref());

        // 3. Calculate the signature for AWS Signature Version 4
        let signing_key = signature_key(
            self.auth.credentials.aws_secret_access_key(),
            &current_date,
            self.auth.region.name(),
            self.aws_service,
        );
        let signature = sha256_hmac(signing_key.as_ref(), string_to_sign.as_bytes());

        // 4. Add the signature to the HTTP request
        let authorization_header = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.auth.credentials.aws_access_key_id(),
            scope,
            signed_headers,
            write_hex_bytes(signature.as_ref())
        );

        self.add_header("Authorization", &authorization_header);

        Ok(self.headers.clone())
    }

    /// # Errors
    /// Will return `Err` if can not make the URL
    pub fn presigned_url(&mut self, key: &'a str, expire: usize) -> Result<String> {
        let current_date = self.datetime.strftime("%Y%m%d").to_string();
        let current_datetime = self.datetime.strftime("%Y%m%dT%H%M%SZ").to_string();

        let mut url = self.auth.endpoint()?;

        // On an endpoint without a bucket in its path, a key that starts
        // with `/` is the path from the root, as in the AWS example
        // (`/test.txt`), and as it always was here.
        let key = if url.path() == "/" {
            key.strip_prefix('/').unwrap_or(key)
        } else {
            key
        };
        // The root itself (`/`, or no key) is the path as it is.
        if !(url.path() == "/" && key.is_empty()) {
            crate::s3::actions::push_segments(&mut url, key.split('/'))?;
        }

        let scope = format!(
            "{}/{}/{}/aws4_request",
            current_date,
            self.auth.region.name(),
            self.aws_service,
        );

        for pair in &[
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
            (
                "X-Amz-Credential",
                &format!("{}/{}", self.auth.credentials.aws_access_key_id(), scope),
            ),
            ("X-Amz-Date", &current_datetime),
            ("X-Amz-Expires", &expire.to_string()),
            ("X-Amz-SignedHeaders", "host"),
        ] {
            url.query_pairs_mut().append_pair(pair.0, pair.1);
        }

        // The host a link is fetched from is the authority of its URL, as
        // any client sends it, whatever the spelling of the endpoint.
        let host = crate::s3::endpoint_authority(&url).to_string();
        self.add_header("host", &host);

        let signed_headers = signed_headers(&self.headers);

        // https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
        // 1. Create a canonical request for Signature Version 4
        //
        //     CanonicalRequest =
        //         HTTPRequestMethod + '\n' +
        //         CanonicalURI + '\n' +
        //         CanonicalQueryString + '\n' +
        //         CanonicalHeaders + '\n' +
        //         SignedHeaders + '\n' +
        //         UNSIGNED-PAYLOAD
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\nUNSIGNED-PAYLOAD",
            self.http_method,
            canonical_uri(&url)?,
            canonical_query_string(&url),
            canonical_headers(&self.headers),
            signed_headers,
        );

        // 2. Create a string to sign for Signature Version 4
        //
        //     StringToSign =
        //         Algorithm + \n +
        //         RequestDateTime + \n +
        //         CredentialScope + \n +
        //         HashedCanonicalRequest
        //
        let canonical_request_hash = sha256_digest(canonical_request);
        let string_to_sign =
            string_to_sign(&current_datetime, &scope, canonical_request_hash.as_ref());

        // 3. Calculate the signature for AWS Signature Version 4
        let signing_key = signature_key(
            self.auth.credentials.aws_secret_access_key(),
            &current_date,
            self.auth.region.name(),
            self.aws_service,
        );

        let signature =
            write_hex_bytes(sha256_hmac(signing_key.as_ref(), string_to_sign.as_bytes()).as_ref());

        url.query_pairs_mut()
            .append_pair("X-Amz-Signature", &signature);

        Ok(url.to_string())
    }

    pub fn add_header(&mut self, key: &str, value: &str) {
        let key = key.to_string().to_ascii_lowercase();
        self.headers.insert(key, value.trim().to_string());
    }
}

// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
//
// The standard UriEncode functions provided by your development platform may
// not work because of differences in implementation and related ambiguity in the
// underlying RFCs. We recommend that you write your own custom UriEncode function
// to ensure that your encoding will work.
//
/// # Errors
/// Will return Err if can't `percent_decode` the path
pub fn canonical_uri(uri: &Url) -> Result<String> {
    const URLENCODE_PATH_FRAGMENT: &AsciiSet = &NON_ALPHANUMERIC
        .remove(b'/')
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');

    let decode_url = percent_decode(uri.path().as_bytes())
        .decode_utf8()
        .map_err(|e| Error::Other(format!("invalid UTF-8 in URL path: {e}")))?;

    Ok(utf8_percent_encode(&decode_url, URLENCODE_PATH_FRAGMENT).to_string())
}

// CanonicalQueryString specifies the URI-encoded query string parameters.
#[must_use]
pub fn canonical_query_string(uri: &Url) -> String {
    const URLENCODE_QUERY_FRAGMENT: &AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');

    // You URI-encode name and values individually.
    let mut pairs = uri
        .query_pairs()
        .map(|(key, value)| {
            format!(
                "{}={}",
                utf8_percent_encode(&key, URLENCODE_QUERY_FRAGMENT),
                utf8_percent_encode(&value, URLENCODE_QUERY_FRAGMENT)
            )
        })
        .collect::<Vec<String>>();

    // You must also sort the parameters in the canonical query string
    // alphabetically by key name. The sorting occurs after encoding.
    pairs.sort();

    pairs.join("&")
}

fn canonical_headers(headers: &BTreeMap<String, String>) -> String {
    let mut canonical = String::new();
    for (key, value) in headers {
        canonical.push_str(format!("{key}:{value}\n").as_ref());
    }
    canonical
}

// Create a string to sign for Signature Version 4
// https://docs.aws.amazon.com/general/latest/gr/sigv4-create-string-to-sign.html
#[must_use]
pub fn string_to_sign(timestamp: &str, scope: &str, hashed_canonical_request: &[u8]) -> String {
    format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        timestamp,
        scope,
        write_hex_bytes(hashed_canonical_request)
    )
}

fn signed_headers(headers: &BTreeMap<String, String>) -> String {
    let mut signed = String::new();
    for key in headers.keys() {
        if !signed.is_empty() {
            signed.push(';');
        }
        signed.push_str(key);
    }
    signed
}

fn signature_key(secret_access_key: &str, date: &str, region: &str, service: &str) -> [u8; 32] {
    let k_date = sha256_hmac(
        format!("AWS4{secret_access_key}").as_bytes(),
        date.as_bytes(),
    );
    let k_region = sha256_hmac(k_date.as_ref(), region.as_bytes());
    let k_service = sha256_hmac(k_region.as_ref(), service.as_bytes());
    sha256_hmac(k_service.as_ref(), b"aws4_request")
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
    use crate::s3::{Credentials, Region};
    use secrecy::SecretString;

    #[test]
    fn test_presigned_url() {
        // https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
        let credentials = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
        );
        let region = Region::Custom {
            name: "us-east-1".to_string(),
            endpoint: "examplebucket.s3.amazonaws.com".to_string(),
        };
        let date_utc = jiff::fmt::rfc2822::DateTimeParser::new()
            .parse_timestamp("Fri, 24 May 2013 00:00:00 GMT")
            .unwrap();

        let s3 = S3::new(&credentials, &region, None, false);
        let mut sign = Signature::new(&s3, "s3", Method::from_bytes(b"GET").unwrap()).unwrap();
        sign.datetime = date_utc;
        let rs = sign.presigned_url("/test.txt", 86400).unwrap();
        assert_eq!(
            "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404",
            &rs
        );
    }

    /// On an endpoint without a bucket in its path, the root (`/` or no
    /// key) is presigned as the root, and `/file` as `file`; `//file` is
    /// refused, as it would be sent as `/file` (#113).
    #[test]
    fn test_presigned_url_at_the_root() {
        let credentials = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
        );
        let region = Region::Custom {
            name: "us-east-1".to_string(),
            endpoint: "examplebucket.s3.amazonaws.com".to_string(),
        };
        let s3 = S3::new(&credentials, &region, None, false);
        let path = |key: &str| {
            Signature::new(&s3, "s3", Method::GET)
                .and_then(|mut sign| sign.presigned_url(key, 60))
                .map(|url| url.split('?').next().unwrap_or_default().to_string())
        };
        assert_eq!(
            path("/").unwrap(),
            "https://examplebucket.s3.amazonaws.com/"
        );
        assert_eq!(path("").unwrap(), "https://examplebucket.s3.amazonaws.com/");
        assert_eq!(
            path("/file").unwrap(),
            "https://examplebucket.s3.amazonaws.com/file"
        );
        assert_eq!(
            path("file").unwrap(),
            "https://examplebucket.s3.amazonaws.com/file"
        );
        assert!(path("//file").is_err());
    }

    /// A request and a link are signed for the host they are sent to, the
    /// same whatever the spelling of the endpoint (#114): a trailing slash or
    /// a path is not part of it.
    #[test]
    fn the_signed_host_is_the_one_sent_whatever_the_endpoint_spelling() {
        let credentials = Credentials::new("AKIA", &SecretString::new("secret".into()));
        let at = |endpoint: &str| {
            let region = Region::Custom {
                name: "us-east-1".to_string(),
                endpoint: endpoint.to_string(),
            };
            S3::new(&credentials, &region, Some("b".into()), false)
        };
        let when: Timestamp = "2026-12-01T00:00:00Z".parse().unwrap();
        let mut links = Vec::new();
        for endpoint in [
            "http://h:9000",
            "http://h:9000/",
            "http://h:9000//",
            "http://h:9000/p/",
        ] {
            let s3 = at(endpoint);
            let url = s3.endpoint().unwrap();
            let mut sign = Signature::new(&s3, "s3", Method::GET).unwrap();
            sign.datetime = when;
            let headers = sign
                .sign(
                    &url,
                    crate::s3::tools::sha256_digest("").as_ref(),
                    None,
                    None,
                    None,
                )
                .unwrap();
            assert_eq!(
                headers.get("host").map(String::as_str),
                Some("h:9000"),
                "{endpoint}"
            );

            let mut sign = Signature::new(&s3, "s3", Method::GET).unwrap();
            sign.datetime = when;
            let link = sign.presigned_url("k", 60).unwrap();
            let signature = link.split("X-Amz-Signature=").nth(1).unwrap().to_string();
            links.push((link.split('?').next().unwrap().to_string(), signature));
        }
        // The same path, the same host: the same signature.
        let [plain, slash, slashes, prefixed] = links.as_slice() else {
            panic!("four links");
        };
        assert_eq!(plain, slash);
        assert_eq!(plain, slashes);
        // A path of the endpoint is not part of the host either: the link of
        // `/p/` with the bucket `b` is the link of the bucket `p` and the key
        // `b/k` at the root.
        let rooted = S3::new(
            &credentials,
            &Region::Custom {
                name: "us-east-1".to_string(),
                endpoint: "http://h:9000".to_string(),
            },
            Some("p".into()),
            false,
        );
        let mut sign = Signature::new(&rooted, "s3", Method::GET).unwrap();
        sign.datetime = when;
        let link = sign.presigned_url("b/k", 60).unwrap();
        assert_eq!(
            (
                link.split('?').next().unwrap(),
                link.split("X-Amz-Signature=").nth(1).unwrap()
            ),
            (prefixed.0.as_str(), prefixed.1.as_str())
        );
    }

    #[test]
    fn test_signature_key() {
        let rs = write_hex_bytes(
            signature_key(
                "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
                "20150830",
                "us-east-1",
                "iam",
            )
            .as_ref(),
        );
        assert_eq!(
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9",
            rs
        );
    }
}
