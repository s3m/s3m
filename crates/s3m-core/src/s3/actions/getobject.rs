use crate::s3::error::Error;
use crate::s3::error::Result;
use crate::s3::{
    S3,
    actions::{Action, response_error},
    options::RequestOptions,
    request, tools,
};
use reqwest::{Method, StatusCode};
use std::{
    collections::BTreeMap,
    ops::{Bound, RangeBounds},
};

#[derive(Debug, Default)]
pub struct GetObject<'a> {
    key: &'a str,
    pub part_number: Option<String>,
    pub version_id: Option<String>,
    pub response_cache_control: Option<String>,
    /// The first and the last byte of the range (none: to the end) and its `Range`
    /// header (`bytes=<first>-<last>`, or `bytes=<first>-` to the end), set by
    /// [`GetObject::range`].
    range: Option<(u64, Option<u64>, String)>,
}

impl<'a> GetObject<'a> {
    #[must_use]
    pub fn new(key: &'a str, version_id: Option<String>) -> Self {
        Self {
            key,
            version_id,
            ..Self::default()
        }
    }

    /// Read only the bytes of `range` (`start..end`, `start..=last`, or
    /// `start..` to the end of the object): the server answers `206 Partial
    /// Content` with them, or `416` / `InvalidRange` when the object does not
    /// have the first byte. A range that ends past the object is answered up
    /// to its end, so with fewer bytes. Not with `part_number`: the server
    /// refuses the two together.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html>
    ///
    /// # Errors
    ///
    /// Will return `Err` if `range` is empty: a request cannot ask for no bytes.
    pub fn range(mut self, range: impl RangeBounds<u64>) -> Result<Self> {
        let empty = || Error::Other("the range has no bytes to read".to_string());
        let first = match range.start_bound() {
            Bound::Included(&first) => first,
            Bound::Excluded(&before) => before.checked_add(1).ok_or_else(empty)?,
            Bound::Unbounded => 0,
        };
        // On the wire, the last byte is part of the range.
        let last = match range.end_bound() {
            Bound::Included(&last) => Some(last),
            Bound::Excluded(&end) => Some(end.checked_sub(1).ok_or_else(empty)?),
            Bound::Unbounded => None,
        };
        let header = match last {
            Some(last) if last < first => return Err(empty()),
            Some(last) => format!("bytes={first}-{last}"),
            None => format!("bytes={first}-"),
        };
        self.range = Some((first, last, header));
        Ok(self)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not make the request, if it asks for a range
    /// of a part (`part_number`), or if a request for a range is not answered
    /// with that range (`206 Partial Content`).
    pub async fn request(&self, s3: &S3, globals: &RequestOptions) -> Result<reqwest::Response> {
        // S3 refuses the two together; one that took the part for the range
        // would answer the whole part.
        if self.range.is_some() && self.part_number.is_some() {
            return Err(Error::Other(
                "a range and a part number cannot be read together".to_string(),
            ));
        }
        let (url, headers) = &self.sign(s3, tools::sha256_digest("").as_ref(), None, None)?;

        let response = request::send_request(
            s3.into(),
            url.clone(),
            self.http_method()?,
            headers,
            None,
            None,
            globals.throttle,
        )
        .await?;

        if !response.status().is_success() {
            return Err(response_error(response).await);
        }
        if let Some((first, last, _)) = &self.range {
            answers_range(&response, *first, *last)?;
        }
        Ok(response)
    }
}

/// A request for a range is answered with the bytes from its first one: `206
/// Partial Content`, with a `Content-Range` that starts there and ends no later
/// than the range (earlier where the object ends first). A server that does not
/// do ranges answers the whole object, with `200`.
///
/// <https://www.rfc-editor.org/rfc/rfc9110#name-206-partial-content>
fn answers_range(response: &reqwest::Response, first: u64, last: Option<u64>) -> Result<()> {
    if response.status() != StatusCode::PARTIAL_CONTENT {
        return Err(Error::Other(format!(
            "the server answered {} to a request for a range, not 206 Partial Content",
            response.status()
        )));
    }
    let content_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok());
    // `bytes <first>-<last>/<length or *>`
    let answered = content_range
        .and_then(|value| value.strip_prefix("bytes "))
        .and_then(|value| value.split_once('-'))
        .and_then(|(start, rest)| {
            let end = rest.split_once('/').map_or(rest, |(end, _)| end);
            Some((start.parse::<u64>().ok()?, end.parse::<u64>().ok()?))
        });
    let within = |(start, end): (u64, u64)| {
        start == first && end >= start && last.is_none_or(|last| end <= last)
    };
    if answered.is_some_and(within) {
        Ok(())
    } else {
        Err(Error::Other(format!(
            "the server answered a request for a range from byte {first}{} with Content-Range {}",
            last.map_or_else(String::new, |last| format!(" to byte {last}")),
            content_range.unwrap_or("(none)")
        )))
    }
}

// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
impl Action for GetObject<'_> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::from_bytes(b"GET")?)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        self.range
            .as_ref()
            .map(|(_, _, range)| BTreeMap::from([("range", range.as_str())]))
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

        if let Some(response_cache_control) = &self.response_cache_control {
            map.insert("response-cache-control", response_cache_control);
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
        let action = GetObject::new("key", None);
        assert_eq!(Method::GET, action.http_method().unwrap());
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

        let action = GetObject::new("key", None);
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

        let action = GetObject::new("key", Some("123".to_string()));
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

    fn loopback_s3(endpoint: String) -> S3 {
        S3::new(
            &Credentials::new("test", &SecretString::new("test".into())),
            &Region::custom("test", endpoint),
            Some("bucket".into()),
            false,
        )
        .without_proxy()
    }

    /// A range is sent, signed, with its last byte included; an empty one is
    /// refused before any request.
    #[test]
    fn test_range_header() {
        let s3 = loopback_s3("http://127.0.0.1:1".into());
        for (action, header) in [
            (GetObject::new("key", None).range(0..10), "bytes=0-9"),
            (GetObject::new("key", None).range(5..6), "bytes=5-5"),
            (GetObject::new("key", None).range(7..=8), "bytes=7-8"),
            (GetObject::new("key", None).range(42..), "bytes=42-"),
            (GetObject::new("key", None).range(..3), "bytes=0-2"),
            (
                GetObject::new("key", None).range((Bound::Excluded(4), Bound::Included(6))),
                "bytes=5-6",
            ),
        ] {
            let (_, headers) = action
                .unwrap()
                .sign(&s3, tools::sha256_digest("").as_ref(), None, None)
                .unwrap();
            assert_eq!(headers.get("range").map(String::as_str), Some(header));
            assert!(headers["authorization"].contains("range"));
        }
        let (_, headers) = GetObject::new("key", None)
            .sign(&s3, tools::sha256_digest("").as_ref(), None, None)
            .unwrap();
        assert!(!headers.contains_key("range"));
        for empty in [3..3, 0..0] {
            assert!(GetObject::new("key", None).range(empty).is_err());
        }
        assert!(GetObject::new("key", None).range(..0).is_err());
        assert!(
            GetObject::new("key", None)
                .range((Bound::Included(5), Bound::Included(4)))
                .is_err()
        );
        assert!(
            GetObject::new("key", None)
                .range((Bound::Excluded(u64::MAX), Bound::Unbounded))
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_range_is_answered_with_its_bytes() {
        let mut server = mockito::Server::new_async().await;
        let s3 = loopback_s3(server.url());
        let ranged = server
            .mock("GET", "/bucket/key")
            .match_header("range", "bytes=2-4")
            .with_status(206)
            .with_header("content-range", "bytes 2-4/10")
            .with_body("cde")
            .create_async()
            .await;
        let response = GetObject::new("key", None)
            .range(2..5)
            .unwrap()
            .request(&s3, &RequestOptions::default())
            .await
            .unwrap();
        ranged.assert_async().await;
        assert_eq!(response.bytes().await.unwrap().as_ref(), b"cde");
    }

    /// A server that answers the whole object to a request for a range is
    /// not taken for one that sent the range.
    #[tokio::test]
    async fn test_range_answered_whole_is_an_error() {
        let mut server = mockito::Server::new_async().await;
        let s3 = loopback_s3(server.url());
        server
            .mock("GET", "/bucket/key")
            .with_status(200)
            .with_body("abcdef")
            .create_async()
            .await;
        let error = GetObject::new("key", None)
            .range(2..5)
            .unwrap()
            .request(&s3, &RequestOptions::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("206 Partial Content"), "{error}");

        // Without a range, the whole object is the answer, as before.
        GetObject::new("key", None)
            .request(&s3, &RequestOptions::default())
            .await
            .unwrap();
    }

    /// A range of a part is refused before any request.
    #[tokio::test]
    async fn test_range_of_a_part_is_refused() {
        let mut server = mockito::Server::new_async().await;
        let s3 = loopback_s3(server.url());
        let never = server
            .mock("GET", mockito::Matcher::Any)
            .expect(0)
            .create_async()
            .await;
        let mut action = GetObject::new("key", None).range(2..5).unwrap();
        action.part_number = Some("1".into());
        let error = action
            .request(&s3, &RequestOptions::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("part number"), "{error}");
        never.assert_async().await;
    }

    /// A `206` is the range only when its `Content-Range` starts at the range's
    /// first byte and ends no later than its last one.
    #[tokio::test]
    async fn test_range_answered_from_another_byte_is_an_error() {
        for content_range in [
            Some("bytes 0-2/10"),
            Some("bytes */10"),
            None,
            Some("bytes 2-5/10"),
            Some("bytes 2-1/10"),
            Some("bytes 2-x/10"),
            Some("bytes 2-/10"),
        ] {
            let mut server = mockito::Server::new_async().await;
            let s3 = loopback_s3(server.url());
            let mut mock = server.mock("GET", "/bucket/key").with_status(206);
            if let Some(content_range) = content_range {
                mock = mock.with_header("content-range", content_range);
            }
            mock.with_body("abc").create_async().await;
            let error = GetObject::new("key", None)
                .range(2..5)
                .unwrap()
                .request(&s3, &RequestOptions::default())
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("from byte 2"),
                "{content_range:?}: {error}"
            );
        }
    }

    /// A range is answered up to its last byte, or to the end of an object that
    /// ends first; a range to the end, up to any byte.
    #[tokio::test]
    async fn test_range_answered_within_it_is_taken() {
        for (content_range, last) in [
            ("bytes 2-4/10", Some(4)),
            ("bytes 2-3/4", Some(4)),
            ("bytes 2-4/*", Some(4)),
            ("bytes 2-9/10", None),
        ] {
            let mut server = mockito::Server::new_async().await;
            let s3 = loopback_s3(server.url());
            server
                .mock("GET", "/bucket/key")
                .with_status(206)
                .with_header("content-range", content_range)
                .with_body("abc")
                .create_async()
                .await;
            let action = GetObject::new("key", None);
            let action = match last {
                Some(last) => action.range(2..=last),
                None => action.range(2..),
            }
            .unwrap();
            assert!(
                action
                    .request(&s3, &RequestOptions::default())
                    .await
                    .is_ok(),
                "{content_range}"
            );
        }
    }

    #[tokio::test]
    async fn test_range_past_the_object_is_invalid_range() {
        let mut server = mockito::Server::new_async().await;
        let s3 = loopback_s3(server.url());
        server
            .mock("GET", "/bucket/key")
            .with_status(416)
            .with_body("<Error><Code>InvalidRange</Code></Error>")
            .create_async()
            .await;
        let error = GetObject::new("key", None)
            .range(10..20)
            .unwrap()
            .request(&s3, &RequestOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.status(), Some(416));
        assert_eq!(error.code(), Some("InvalidRange"));
    }
}
