use crate::s3::error::{Error, Result};
use crate::{
    s3::actions::{Action, response_error, response_text},
    s3::{S3, request, tools},
};
use reqwest::header::{CONTENT_LENGTH, HeaderMap, TRANSFER_ENCODING};
use reqwest::{Method, Response, StatusCode};
use std::collections::BTreeMap;

/// Outcome of a [`DeleteObject`] request.
///
/// On a versioning-enabled bucket, deleting by key (no version id) does not
/// remove data — S3 inserts a **delete marker** and returns
/// `x-amz-delete-marker: true` plus the new marker's `x-amz-version-id`. This
/// struct surfaces that so callers can tell "masked with a delete marker" apart
/// from "version permanently removed".
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeleteObjectOutput {
    /// Whether `x-amz-delete-marker` said `true`.
    pub delete_marker: bool,
    pub version_id: Option<String>,
    /// `x-amz-delete-marker` as answered: `None` when the answer has none,
    /// so that an explicit `false` (the version deleted held data) is told
    /// apart from a flag that was not given.
    pub marker_flag: Option<bool>,
}

#[derive(Debug, Default)]
pub struct DeleteObject<'a> {
    key: &'a str,
    version_id: Option<String>,
    bypass_governance: bool,
}

impl<'a> DeleteObject<'a> {
    #[must_use]
    pub fn new(key: &'a str) -> Self {
        Self {
            key,
            ..Self::default()
        }
    }

    /// Target a specific object version.
    #[must_use]
    pub fn version_id(mut self, version_id: Option<String>) -> Self {
        self.version_id = version_id;
        self
    }

    /// Send `x-amz-bypass-governance-retention` so a `GOVERNANCE`-locked version
    /// can be deleted (requires the `s3:BypassGovernanceRetention` permission).
    #[must_use]
    pub const fn bypass_governance(mut self, bypass: bool) -> Self {
        self.bypass_governance = bypass;
        self
    }

    /// # Errors
    ///
    /// Will return `Err` if can not make the request, or if the answer is not
    /// one that says the object was deleted.
    pub async fn request(&self, s3: &S3) -> Result<DeleteObjectOutput> {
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
            // Two versions, or flags, name no one deleted version: so does
            // one field given twice (#134).
            let marker_flag = response_text_once(response.headers(), "x-amz-delete-marker")?
                .map(|v| v.eq_ignore_ascii_case("true"));
            let version_id = response_text_once(response.headers(), "x-amz-version-id")?
                .map(ToString::to_string);
            // And an answer that is not one of a delete proves nothing of the
            // object, whatever it names (#135).
            response_is_delete(response).await?;
            let delete_marker = marker_flag == Some(true);
            Ok(DeleteObjectOutput {
                delete_marker,
                version_id,
                marker_flag,
            })
        } else {
            Err(response_error(response).await)
        }
    }
}

/// The one value of the response header `name` of a delete, if any. A delete
/// names one version, or one delete marker, or neither, so an answer that
/// gives a field twice names no one deleted version — the same value twice
/// included, which [`response_text`] takes as that value where a repeated
/// field contradicts nothing (#134). The value itself is read and checked by
/// [`response_text`].
///
/// # Errors
/// Returns [`Error::Other`] when the field is given twice, and what
/// [`response_text`] refuses in a value.
fn response_text_once<'h>(headers: &'h HeaderMap, name: &str) -> Result<Option<&'h str>> {
    if headers.get_all(name).iter().nth(1).is_some() {
        return Err(Error::Other(format!(
            "DeleteObject answered with more than one {name}"
        )));
    }
    response_text(headers, name, "DeleteObject")
}

/// The answer of a delete says the object was deleted, and says it with no
/// body: AWS answers `204` with `Content-Length: 0` and nothing else
/// (<https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html>).
/// A 2xx with a body is an error document, or an answer of something that is
/// not S3, and proves no delete (#135). It is decided without waiting for
/// the rest of the answer:
///
/// * a positive declared `Content-Length` on any 2xx is refused at once,
///   before the body is read (a `204` that declares one is also one Hyper
///   drops the body of, so the declaration is all there is to see);
///   `Content-Length` is read as a number only when it is one or more ASCII
///   digits: zero is an empty answer, a positive number is the declaration
///   refused above, and anything else (`+0`, an empty value, other bytes) is
///   unreadable and refused;
/// * a `204` with a `Transfer-Encoding` other than a lone `chunked` is
///   refused (`gzip`, `gzip, chunked`, several fields, an empty value). A lone
///   `chunked` (one coding, any case, blanks around it) is a delete, as it was
///   before this check: HTTP forbids the field on a `204`
///   (<https://www.rfc-editor.org/rfc/rfc9112.html#section-6.1>), but Envoy
///   1.14 in front of an HTTP/2 origin and Moto 4.0 on Werkzeug 2.1 answer a
///   completed delete with `204`, `Transfer-Encoding: chunked` and an empty
///   chunked body, and refusing them reports a delete that happened as a
///   failure. Hyper ends a `204` at its headers, so what follows them in that
///   framing cannot be seen: a data chunk is taken as the empty one;
/// * otherwise the body is read only up to its first non-empty data frame,
///   which refuses the answer. Nothing of it is collected: the answer is
///   refused whatever it would say, so no endpoint makes the process allocate
///   to find out. The transport may still have read ahead of that frame.
///
/// A `204` without a `Content-Length`, a `204` or `200` with
/// `Content-Length: 0`, and a `204` with a lone `chunked` all end at their
/// headers (a `200` with neither a length nor a transfer coding is read until
/// the connection closes, up to its first data frame): bytes sent after the
/// headers cannot
/// be seen, so this cannot certify that nothing follows
/// (<https://www.rfc-editor.org/rfc/rfc9112.html#section-6.3>).
///
/// This is read whatever the client takes as a success status, so it holds
/// for [`S3::strict_status`] and for the default alike.
///
/// # Errors
/// Returns [`Error::Other`] when the answer declares or carries a body, or
/// when a `204` has a transfer coding other than a lone `chunked`.
async fn response_is_delete(mut response: Response) -> Result<()> {
    let status = response.status();
    for value in response.headers().get_all(CONTENT_LENGTH) {
        let declared = declared_length(value.as_bytes()).ok_or_else(|| {
            Error::Other(format!(
                "DeleteObject answered {} with an unreadable Content-Length",
                status.as_u16()
            ))
        })?;
        if declared > 0 {
            return Err(Error::Other(format!(
                "DeleteObject answered {} with a declared Content-Length of {declared}: a delete is answered with no body",
                status.as_u16()
            )));
        }
    }
    if status == StatusCode::NO_CONTENT && !is_lone_chunked(response.headers()) {
        return Err(Error::Other(
            "DeleteObject answered 204 with a Transfer-Encoding other than chunked: a 204 has no content"
                .to_string(),
        ));
    }
    // As `Response::text` does, a read error names the URL it was reading.
    let url = response.url().clone();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| Error::Http(err.with_url(url.clone())))?
    {
        if !chunk.is_empty() {
            return Err(Error::Other(format!(
                "DeleteObject answered with a body, the first data frame of {} bytes: a delete is answered with none",
                chunk.len()
            )));
        }
    }
    Ok(())
}

/// Whether the `Transfer-Encoding` of an answer is absent or a single field
/// that is exactly one `chunked` coding (any case, blanks around it).
fn is_lone_chunked(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(TRANSFER_ENCODING).iter();
    match (values.next(), values.next()) {
        (None, _) => true,
        (Some(value), None) => value
            .to_str()
            .is_ok_and(|coding| coding.trim().eq_ignore_ascii_case("chunked")),
        (Some(_), Some(_)) => false,
    }
}

/// A `Content-Length` value as HTTP defines it: one or more ASCII digits.
/// `None` for anything else (`+0`, empty, blanks, opaque bytes) and for a
/// number that does not fit in a `u64`.
fn declared_length(value: &[u8]) -> Option<u64> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(value).ok()?.parse().ok()
}

// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
impl Action for DeleteObject<'_> {
    fn http_method(&self) -> Result<Method> {
        Ok(Method::from_bytes(b"DELETE")?)
    }

    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        if self.bypass_governance {
            let mut map: BTreeMap<&str, &str> = BTreeMap::new();
            map.insert("x-amz-bypass-governance-retention", "true");
            Some(map)
        } else {
            None
        }
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        // URL query_pairs
        let mut map: BTreeMap<&str, &str> = BTreeMap::new();

        if let Some(vid) = &self.version_id {
            map.insert("versionId", vid);
        }

        Some(map)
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
    use crate::s3::{Credentials, Region, S3};
    use secrecy::SecretString;

    #[test]
    fn test_method() {
        let action = DeleteObject::new("key");
        assert_eq!(Method::DELETE, action.http_method().unwrap());
    }

    #[test]
    fn test_headers() {
        let action = DeleteObject::new("key");
        assert_eq!(None, action.headers());
    }

    #[test]
    fn test_headers_bypass_governance() {
        let action = DeleteObject::new("key").bypass_governance(true);
        assert_eq!(
            action
                .headers()
                .unwrap()
                .get("x-amz-bypass-governance-retention"),
            Some(&"true")
        );
    }

    #[test]
    fn test_query_pairs() {
        let action = DeleteObject::new("key");
        assert!(action.query_pairs().is_some());
    }

    #[test]
    fn test_query_pairs_version_id() {
        let action = DeleteObject::new("key").version_id(Some("v9".to_string()));
        assert_eq!(action.query_pairs().unwrap().get("versionId"), Some(&"v9"));
    }

    #[test]
    fn test_path() {
        let action = DeleteObject::new("key");
        assert_eq!(Some(vec!["key"]), action.path());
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
        let action = DeleteObject::new("key");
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
