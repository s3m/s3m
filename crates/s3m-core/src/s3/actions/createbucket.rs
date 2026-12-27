use crate::s3::error::Result;
use crate::{
    s3::actions::{Action, response_error},
    s3::{S3, request, tools},
};
use bytes::Bytes;
use reqwest::Method;
use std::collections::BTreeMap;

#[derive(Debug)]
pub struct CreateBucket<'a> {
    acl: &'a str,
    object_lock_enabled: bool,
}

impl<'a> CreateBucket<'a> {
    #[must_use]
    pub const fn new(acl: &'a str, object_lock_enabled: bool) -> Self {
        Self {
            acl,
            object_lock_enabled,
        }
    }

    /// # Errors
    ///
    /// Will return `Err` if can not make the request
    pub async fn request(self, s3: &S3) -> Result<BTreeMap<&str, String>> {
        let region = s3.region.name();
        let body = if region == "us-east-1" {
            Bytes::new()
        } else {
            Bytes::from(format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <LocationConstraint>{region}</LocationConstraint>
</CreateBucketConfiguration>"#
            ))
        };

        // An empty body gets no Content-Length of its own, and a server can refuse
        // a PUT without one.
        let length = body.is_empty().then_some(0);
        let (url, headers) = self.sign(s3, tools::sha256_digest(&body).as_ref(), None, length)?;
        let response =
            request::send_payload(s3.into(), url, self.http_method()?, &headers, body).await?;

        if response.status().is_success() {
            let mut h: BTreeMap<&str, String> = BTreeMap::new();
            if let Some(location) = response.headers().get("location") {
                h.insert("location", location.to_str()?.to_string());
            }
            Ok(h)
        } else {
            Err(response_error(response).await)
        }
    }
}

// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateBucket.html>
impl Action for CreateBucket<'_> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::from_bytes(b"PUT")?)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        let mut map: BTreeMap<&str, &str> = BTreeMap::new();

        map.insert("x-amz-acl", self.acl);

        // Object Lock can only be enabled at bucket creation; it also enables
        // versioning on the bucket.
        // <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-overview.html>
        if self.object_lock_enabled {
            map.insert("x-amz-bucket-object-lock-enabled", "true");
        }

        Some(map)
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        None
    }

    fn path(&self) -> Option<Vec<&str>> {
        None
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
    use crate::s3::{Credentials, Region};
    use mockito::{Matcher, Server};
    use secrecy::SecretString;

    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    async fn assert_create_bucket_request(region: &str, body: &str, hash: &str, object_lock: bool) {
        let mut server = Server::new_async().await;
        let lock_header = if object_lock {
            Matcher::Exact("true".into())
        } else {
            Matcher::Missing
        };
        let request = server
            .mock("PUT", "/new-bucket")
            .match_body(body)
            .match_header("content-length", body.len().to_string().as_str())
            .match_header("x-amz-content-sha256", hash)
            .match_header(
                "authorization",
                Matcher::Regex(format!(r"/{region}/s3/aws4_request, SignedHeaders=")),
            )
            .match_header("x-amz-bucket-object-lock-enabled", lock_header)
            .expect(1)
            .create_async()
            .await;
        let s3 = S3::new(
            &Credentials::new(
                "create-bucket-test",
                &SecretString::new("test-secret".into()),
            ),
            &Region::custom(region, server.url()),
            Some("new-bucket".into()),
            false,
        )
        .without_proxy();

        let result = CreateBucket::new("private", object_lock).request(&s3).await;

        request.assert_async().await;
        result.unwrap();
    }

    #[tokio::test]
    async fn test_us_east_1_sends_signed_empty_payload() {
        assert_create_bucket_request("us-east-1", "", EMPTY_SHA256, false).await;
    }

    #[tokio::test]
    async fn test_other_regions_send_signed_location_constraint() {
        for (region, hash) in [
            (
                "eu-central-1",
                "150921d8e4ed10e3cdb0b86d5df7692f99ad8c8a056f8e6b442532ce9ea92635",
            ),
            (
                "auto",
                "a8f876ae1b51b53905266adaaf4d57a165fa0654c3b1ed4358828d262b9f17f3",
            ),
        ] {
            let body = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                 <CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n\
                 {indent}<LocationConstraint>{region}</LocationConstraint>\n\
                 </CreateBucketConfiguration>",
                indent = "    "
            );
            assert_create_bucket_request(region, &body, hash, false).await;
        }
    }

    #[tokio::test]
    async fn test_us_east_1_object_lock_sends_enable_header() {
        assert_create_bucket_request("us-east-1", "", EMPTY_SHA256, true).await;
    }

    #[test]
    fn test_method() {
        let action = CreateBucket::new("private", false);
        assert_eq!(Method::PUT, action.http_method().unwrap());
    }

    #[test]
    fn test_headers() {
        let action = CreateBucket::new("private", false);
        let mut map = BTreeMap::new();
        map.insert("x-amz-acl", "private");
        assert_eq!(Some(map), action.headers());
    }

    #[test]
    fn test_headers_object_lock() {
        let action = CreateBucket::new("private", true);
        let headers = action.headers().unwrap();
        assert_eq!(
            headers.get("x-amz-bucket-object-lock-enabled"),
            Some(&"true")
        );

        // header absent when not enabled
        let action = CreateBucket::new("private", false);
        assert_eq!(
            action
                .headers()
                .unwrap()
                .get("x-amz-bucket-object-lock-enabled"),
            None
        );
    }

    #[test]
    fn test_query_pairs() {
        let action = CreateBucket::new("private", false);
        assert_eq!(None, action.query_pairs());
    }

    #[test]
    fn test_path() {
        let action = CreateBucket::new("private", false);
        assert_eq!(None, action.path());
    }
}
