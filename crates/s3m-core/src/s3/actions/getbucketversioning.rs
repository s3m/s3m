use crate::s3::error::Result;
use crate::{
    s3::actions::{Action, body, response_error},
    s3::responses::VersioningConfiguration,
    s3::{S3, request, tools},
};
use reqwest::Method;
use std::collections::BTreeMap;

/// `GetBucketVersioning`: read whether the bucket keeps the earlier versions of
/// its objects (`Enabled`, `Suspended`, or never set) and its MFA delete
/// status. It needs `s3:GetBucketVersioning`.
///
/// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketVersioning.html>
#[derive(Debug, Default, Clone, Copy)]
pub struct GetBucketVersioning;

impl GetBucketVersioning {
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Read one UTF-8 `VersioningConfiguration` (optional leading BOM). An optional
    /// XML declaration must come first: quoted `version` (`1.` followed by digits),
    /// then optional `encoding` (UTF-8, case-insensitive), then optional `standalone`
    /// (`yes` or `no`). Separate attributes with XML whitespace (space, tab, CR, LF);
    /// use single or double quotes. Only XML whitespace may separate or surround tags.
    ///
    /// The unprefixed root takes no attributes except an optional literal
    /// `xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`. Its only children are
    /// `Status` (`Enabled` or `Suspended`) and `MfaDelete` (`Enabled` or `Disabled`),
    /// each optional, once, in either order, without prefixes or attributes. Each
    /// value must be literal text with nothing around it. An empty or whitespace-only
    /// root means never set; `MfaDelete` alone leaves the status unset.
    ///
    /// Everything else is an error, including comments, processing instructions,
    /// DOCTYPE, CDATA, references, extra content, a second root or truncation.
    /// A future AWS field will fail this read until s3m recognizes it.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails, the server refuses it, or the
    /// response does not match this grammar.
    pub async fn request(&self, s3: &S3) -> Result<VersioningConfiguration> {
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
            let body = body::bytes_within(response, body::XML_LIMIT).await?;
            Ok(VersioningConfiguration::from_xml(&body)?)
        } else {
            Err(response_error(response).await)
        }
    }
}

impl Action for GetBucketVersioning {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::GET)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        None
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        Some(BTreeMap::from([("versioning", "")]))
    }

    fn path(&self) -> Option<Vec<&str>> {
        None
    }
}

#[cfg(test)]
#[path = "getbucketversioning_tests.rs"]
mod tests;
