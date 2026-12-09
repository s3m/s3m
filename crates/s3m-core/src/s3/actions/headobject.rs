use crate::s3::error::Result;
use crate::{
    s3::actions::{Action, header_text, response_error, response_etag, response_text},
    s3::{S3, request, tools},
};
use reqwest::{Method, header::HeaderMap};
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub struct HeadObject<'a> {
    key: &'a str,
    pub part_number: Option<String>,
    pub version_id: Option<String>,
    without_checksum: bool,
}

/// The answer to a `HeadObject`, whatever its status. A HEAD has no body:
/// its status and headers are all it says, an error included (the version
/// that is a delete marker is a 405 with `x-amz-delete-marker: true`,
/// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html>).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HeadAnswer {
    /// The HTTP status of the answer.
    pub status: u16,
    /// Its headers, named in lower case, as [`HeadObject::request`] gives them.
    pub headers: BTreeMap<String, String>,
}

impl<'a> HeadObject<'a> {
    #[must_use]
    pub fn new(key: &'a str, version_id: Option<String>) -> Self {
        Self {
            key,
            version_id,
            ..Self::default()
        }
    }

    /// Ask without `x-amz-checksum-mode`: a look that does not use the
    /// checksum then needs no permission to read it (with SSE-KMS, the
    /// permission to decrypt).
    #[must_use]
    pub const fn without_checksum(mut self) -> Self {
        self.without_checksum = true;
        self
    }

    /// # Errors
    ///
    /// Will return `Err` if can not make the request
    pub async fn request(&self, s3: &S3) -> Result<BTreeMap<String, String>> {
        let response = self.send(s3).await?;
        if response.status().is_success() {
            answer_headers(response.headers())
        } else {
            Err(response_error(response).await)
        }
    }

    /// The answer whatever its status: an error status is an answer too.
    /// A transport that refuses a status before any action sees it
    /// (`S3::strict_status`, for a status outside the documented ones) still
    /// returns that error.
    ///
    /// # Errors
    ///
    /// Will return `Err` if the request can not be made, if the transport
    /// refuses the status, or if the answer gives different values for its
    /// `ETag`, `x-amz-version-id` or `x-amz-delete-marker`.
    pub async fn answer(&self, s3: &S3) -> Result<HeadAnswer> {
        let response = self.send(s3).await?;
        Ok(HeadAnswer {
            status: response.status().as_u16(),
            headers: answer_headers(response.headers())?,
        })
    }

    async fn send(&self, s3: &S3) -> Result<reqwest::Response> {
        let (url, headers) = &self.sign(s3, tools::sha256_digest("").as_ref(), None, None)?;
        request::send_request(
            s3.into(),
            url.clone(),
            self.http_method()?,
            headers,
            None,
            None,
            None,
        )
        .await
    }
}

/// The headers of an answer that are not empty. Two different `ETag`s, or
/// versions, or delete marker flags, describe no one object.
fn answer_headers(headers: &HeaderMap) -> Result<BTreeMap<String, String>> {
    response_etag(headers, "HeadObject")?;
    // Present, a version or a flag is one that can be read. The version id
    // is given exactly as sent, not as the map below shows other headers
    // (escaped for display), as callers compare it with the one asked for.
    let version = response_text(headers, "x-amz-version-id", "HeadObject")?;
    response_text(headers, "x-amz-delete-marker", "HeadObject")?;
    let mut h: BTreeMap<String, String> = BTreeMap::new();
    for (key, value) in headers {
        if value.is_empty() {
            continue;
        }
        let text = match value.to_str() {
            // Exactly as sent: callers compare these values (the ETag of a
            // cached upload).
            Ok(text) => text.to_string(),
            // An ETag that can't be read exactly is left out: shown escaped,
            // two different ETags could look the same to a comparison.
            Err(_) if key.as_str() == "etag" => continue,
            // Shown as far as it can be read: one header that isn't ASCII
            // must not hide the others.
            Err(_) => header_text(value),
        };
        h.insert(key.as_str().to_string(), text);
    }
    if let Some(version) = version {
        h.insert("x-amz-version-id".to_string(), version.to_string());
    }
    Ok(h)
}

// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
impl Action for HeadObject<'_> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::from_bytes(b"HEAD")?)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        let mut map: BTreeMap<&str, &str> = BTreeMap::new();

        if !self.without_checksum {
            map.insert("x-amz-checksum-mode", "ENABLED");
        }

        Some(map)
    }

    fn path(&self) -> Option<Vec<&str>> {
        Some(self.key.split('/').collect())
    }

    // URL query pairs
    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        // URL query_pairs
        let mut map: BTreeMap<&str, &str> = BTreeMap::new();

        if let Some(pn) = &self.part_number {
            map.insert("partNumber", pn);
        }

        if let Some(vid) = &self.version_id {
            map.insert("versionId", vid);
        }

        Some(map)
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
    use crate::s3::{
        tools, {Credentials, Region, S3},
    };
    use secrecy::SecretString;

    #[test]
    fn test_method() {
        let action = HeadObject::new("key", None);
        assert_eq!(Method::HEAD, action.http_method().unwrap());
    }

    #[test]
    fn test_headers() {
        let action = HeadObject::new("key", None);
        let mut headers = BTreeMap::new();
        headers.insert("x-amz-checksum-mode", "ENABLED");
        assert_eq!(headers, action.headers().unwrap());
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

        let action = HeadObject::new("key", None);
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

    #[test]
    fn test_version_id() {
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );

        let action = HeadObject::new("key", Some("123".to_string()));
        let (url, headers) = action
            .sign(&s3, tools::sha256_digest("").as_ref(), None, None)
            .unwrap();
        assert_eq!(
            "https://s3.us-west-1.amazonaws.com/awsexamplebucket1/key?versionId=123",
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

#[cfg(test)]
mod answer_tests {
    use super::HeadObject;
    use crate::s3::{Credentials, Region, S3};
    use anyhow::{Result, ensure};
    use mockito::Matcher;
    use secrecy::SecretString;

    fn s3(endpoint: String) -> S3 {
        S3::new(
            &Credentials::new("test", &SecretString::new("test".into())),
            &Region::custom("test", endpoint),
            Some("bucket".into()),
            false,
        )
        .without_proxy()
    }

    /// An error status is an answer with its headers: the version that is a
    /// delete marker is told by them. A look without the checksum does not
    /// ask for it; a plain one still does.
    #[tokio::test]
    async fn an_answer_keeps_the_headers_of_an_error_status() -> Result<()> {
        let mut server = mockito::Server::new_async().await;
        let marker = server
            .mock("HEAD", "/bucket/k")
            .match_query(Matcher::UrlEncoded("versionId".into(), "v1".into()))
            .match_header("x-amz-checksum-mode", Matcher::Missing)
            .with_status(405)
            .with_header("x-amz-delete-marker", "true")
            .with_header("x-amz-version-id", "v1")
            .expect(1)
            .create_async()
            .await;
        let plain = server
            .mock("HEAD", "/bucket/k")
            .match_query(Matcher::Missing)
            .match_header("x-amz-checksum-mode", "ENABLED")
            .with_status(200)
            .expect(1)
            .create_async()
            .await;
        let s3 = s3(server.url());
        let answer = HeadObject::new("k", Some("v1".into()))
            .without_checksum()
            .answer(&s3)
            .await?;
        ensure!(answer.status == 405);
        ensure!(
            answer
                .headers
                .get("x-amz-delete-marker")
                .map(String::as_str)
                == Some("true")
        );
        ensure!(answer.headers.get("x-amz-version-id").map(String::as_str) == Some("v1"));
        HeadObject::new("k", None).request(&s3).await?;
        marker.assert_async().await;
        // A version id in UTF-8 is given as it reads, for a lookup of it to
        // find it (sent as raw bytes: a mock would not send them).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0_u8; 4096];
                let _ = stream.read(&mut request).await;
                let _ = stream
                    .write_all(
                        "HTTP/1.1 200 OK\r\nx-amz-version-id: café\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .as_bytes(),
                    )
                    .await;
            }
        });
        let answer = HeadObject::new("k", Some("café".into()))
            .without_checksum()
            .answer(&self::s3(endpoint))
            .await?;
        ensure!(answer.headers.get("x-amz-version-id").map(String::as_str) == Some("café"));
        // As sent, not as shown: a line separator is not escaped, so an id
        // that spells out the escape is another id.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0_u8; 4096];
                let _ = stream.read(&mut request).await;
                let _ = stream
                    .write_all(
                        "HTTP/1.1 200 OK\r\nx-amz-version-id: a\u{2028}b\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .as_bytes(),
                    )
                    .await;
            }
        });
        let answer = HeadObject::new("k", Some("a".into()))
            .without_checksum()
            .answer(&self::s3(endpoint))
            .await?;
        ensure!(answer.headers.get("x-amz-version-id").map(String::as_str) == Some("a\u{2028}b"));
        plain.assert_async().await;
        Ok(())
    }
}
