use crate::s3::error::Result;
use crate::{
    s3::actions::{Action, body, response_error},
    s3::responses::{ListPartsResult, from_xml_root},
    s3::{S3, request, tools},
};
use reqwest::Method;
use std::collections::BTreeMap;

/// The parts of a multipart upload that the server has. It sends no object data:
/// asked before a part is sent, it tells whether the server has the upload at all
/// (`404 NoSuchUpload` when it does not).
#[derive(Debug)]
pub struct ListParts<'a> {
    key: &'a str,
    upload_id: &'a str,
    /// Maximum number of parts returned by this single request (page size).
    pub max_parts: Option<String>,
    /// List the parts after this part number (`NextPartNumberMarker` of the previous
    /// page).
    pub part_number_marker: Option<String>,
}

impl<'a> ListParts<'a> {
    #[must_use]
    pub const fn new(key: &'a str, upload_id: &'a str) -> Self {
        Self {
            key,
            upload_id,
            max_parts: None,
            part_number_marker: None,
        }
    }

    /// # Errors
    ///
    /// Will return `Err` if can not make the request, or the server does not have the
    /// upload (`404 NoSuchUpload`)
    pub async fn request(&self, s3: &S3) -> Result<ListPartsResult> {
        let (url, headers) = &self.sign(s3, tools::sha256_digest("").as_ref(), None, None)?;

        let response = request::send_request(
            s3.into(),
            url.clone(),
            self.http_method()?,
            headers,
            None,
            None,
            None,
        )
        .await?;
        if response.status().is_success() {
            Ok(from_xml_root(
                &body::text_within(response, body::XML_LIMIT).await?,
                "ListPartsResult",
            )?)
        } else {
            Err(response_error(response).await)
        }
    }
}

// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html
impl Action for ListParts<'_> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::from_bytes(b"GET")?)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        None
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        let mut map: BTreeMap<&str, &str> = BTreeMap::new();
        map.insert("uploadId", self.upload_id);
        if let Some(max_parts) = &self.max_parts {
            map.insert("max-parts", max_parts);
        }
        if let Some(marker) = &self.part_number_marker {
            map.insert("part-number-marker", marker);
        }
        Some(map)
    }

    fn path(&self) -> Option<Vec<&str>> {
        Some(self.key.split('/').collect())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::s3::{Credentials, Region};
    use mockito::{Matcher, Server};
    use secrecy::SecretString;

    fn mock_s3(endpoint: String) -> S3 {
        S3::new(
            &Credentials::new("AKIA", &SecretString::new("secret".into())),
            &Region::custom("us-east-1", endpoint),
            Some("bucket".to_string()),
            false,
        )
    }

    #[tokio::test]
    async fn the_parts_of_an_upload_are_listed_without_object_data() {
        let mut server = Server::new_async().await;
        let listed = server
            .mock("GET", "/bucket/dir/key")
            .match_query(Matcher::AllOf(vec![
                Matcher::UrlEncoded("uploadId".into(), "up+1".into()),
                Matcher::UrlEncoded("max-parts".into(), "1".into()),
            ]))
            .match_body("")
            .with_status(200)
            .with_body(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListPartsResult>\
                 <Bucket>bucket</Bucket><Key>dir/key</Key><UploadId>up+1</UploadId>\
                 <NextPartNumberMarker>1</NextPartNumberMarker><MaxParts>1</MaxParts>\
                 <IsTruncated>true</IsTruncated><Part><PartNumber>1</PartNumber>\
                 <ETag>\"e1\"</ETag><Size>5242880</Size></Part></ListPartsResult>",
            )
            .create_async()
            .await;
        let s3 = mock_s3(server.url());
        let mut action = ListParts::new("dir/key", "up+1");
        action.max_parts = Some("1".to_string());
        let result = action.request(&s3).await.unwrap();
        listed.assert_async().await;
        assert_eq!(result.upload_id, "up+1");
        assert_eq!(result.key, "dir/key");
        assert!(result.is_truncated);
        let parts = result.part.unwrap();
        let [part] = parts.as_slice() else {
            panic!("{parts:?}")
        };
        assert_eq!((part.part_number, part.size), (1, 5_242_880));
        assert_eq!(part.etag, "\"e1\"");
    }

    #[tokio::test]
    async fn an_upload_the_server_does_not_have_is_no_such_upload() {
        let mut server = Server::new_async().await;
        server
            .mock("GET", "/bucket/key")
            .match_query(Matcher::Any)
            .with_status(404)
            .with_body(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>NoSuchUpload</Code>\
                 <Message>gone</Message></Error>",
            )
            .create_async()
            .await;
        let s3 = mock_s3(server.url());
        let error = ListParts::new("key", "up").request(&s3).await.unwrap_err();
        assert_eq!(error.status(), Some(404));
        assert_eq!(error.code(), Some("NoSuchUpload"));
    }
}
