//! Typed errors for the `s3` module.
//!
//! Public S3 actions return [`Result<T>`] (alias for `Result<T, Error>`) so
//! that consumers of the library can react programmatically to failures, for
//! example distinguishing a missing object (`NoSuchKey` / `404`) from an
//! authorization failure (`AccessDenied` / `403`) or a transport error.
//!
//! Internally the crate still uses `anyhow` freely; [`Error`] implements
//! `std::error::Error`, so any `s3::Error` converts into `anyhow::Error` via
//! `?` at the binary boundary, and `anyhow::Error` produced by internal
//! helpers converts into [`Error::Other`].

use std::fmt;

/// Structured representation of an error response returned by the S3 service.
#[derive(Debug, Clone)]
pub struct ApiError {
    /// HTTP status code of the response.
    pub status: u16,
    /// S3 error `Code` (e.g. `NoSuchKey`, `AccessDenied`), when present.
    pub code: Option<String>,
    /// S3 error `Message`, when present.
    pub message: Option<String>,
    /// Full human-readable detail (status code, request ids, code, message).
    pub details: String,
}

impl ApiError {
    /// Whether the server is busy or failing for a while, so that the same request may
    /// be answered otherwise later: the request is sent again for it. Not a redirect,
    /// and never an action the server does not implement (501).
    #[must_use]
    pub fn is_transient(&self) -> bool {
        self.status != 501
            // AWS transient and throttling responses, including timeout and gateway failures:
            // <https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html>
            // <https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-retries.html>
            // <https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-troubleshooting.html#http-408-issues>
            && (matches!(self.status, 408 | 429 | 500 | 502 | 503 | 504)
                // S3 error codes such as RequestTimeout, OperationAborted and InternalError,
                // whatever the status:
                // <https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html>
                || matches!(
                    self.code.as_deref(),
                    Some(
                        "RequestTimeout"
                            | "RequestTimeoutException"
                            | "Throttling"
                            | "ThrottlingException"
                            | "SlowDown"
                            | "OperationAborted"
                            | "InternalError"
                            | "ServiceUnavailable"
                    )
                )
                // #93: R2 also reports a disconnected client as an S3 error.
                // <https://developers.cloudflare.com/r2/api/s3/api/>
                // <https://developers.cloudflare.com/support/troubleshooting/http-status-codes/4xx-client-error/error-499/>
                || self.code.as_deref() == Some("ClientDisconnect")
                // #93: R2 can return Cloudflare's origin/gateway errors with no S3 XML.
                // <https://developers.cloudflare.com/support/troubleshooting/http-status-codes/cloudflare-5xx-errors/>
                || matches!(self.status, 520..=524))
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.details)
    }
}

/// What is wrong with an XML document. The reader's own message names only the
/// kind of problem and leaves the rest to its source.
pub(crate) fn invalid_xml(error: &quick_xml::Error) -> String {
    use quick_xml::Error as Xml;
    match error {
        Xml::Io(e) => format!("I/O error: {e}"),
        Xml::Syntax(e) => format!("syntax error: {e}"),
        Xml::IllFormed(e) => format!("ill-formed document: {e}"),
        Xml::InvalidAttr(e) => format!("error while parsing attribute: {e}"),
        Xml::Encoding(e) => e.to_string(),
        Xml::Escape(quick_xml::escape::EscapeError::InvalidCharRef(e)) => {
            format!("invalid character reference: {e}")
        }
        Xml::Escape(e) => e.to_string(),
        Xml::Namespace(e) => e.to_string(),
    }
}

fn xml_detail(error: &quick_xml::DeError) -> String {
    match error {
        quick_xml::DeError::InvalidXml(e) => invalid_xml(e),
        e => e.to_string(),
    }
}

/// Errors returned by the public API of the `s3` module.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// An error response returned by the S3 service (non-2xx status).
    #[error("{0}")]
    Api(ApiError),

    /// HTTP / transport-level failure.
    #[error(transparent)]
    Http(#[from] reqwest::Error),

    /// HTTP transport failure on a managed S3 request.
    #[error("S3 request to {endpoint} failed: {source}")]
    Transport {
        /// Endpoint host and port, if the port was specified.
        endpoint: String,
        /// Failure reported by the transport.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The connect deadline or the upload or response idle deadline expired.
    #[error("S3 {phase} timed out at {endpoint}")]
    ResponseTimeout {
        /// Endpoint host and non-default port, if specified.
        endpoint: String,
        /// Operation waiting on the endpoint.
        phase: &'static str,
    },

    /// Local I/O failure (e.g. reading a file to upload, writing a download).
    #[error(transparent)]
    Io(#[from] std::io::Error),

    /// XML deserialization failure while parsing an S3 response.
    #[error("XML parse error: {}", xml_detail(.0))]
    Xml(#[from] quick_xml::DeError),

    /// XML serialization failure while building an S3 request body.
    #[error("XML serialize error: {0}")]
    XmlSerialize(#[from] quick_xml::SeError),

    /// A response header was not valid UTF-8 / could not be read as a string.
    #[error("invalid header value: {0}")]
    Header(#[from] http::header::ToStrError),

    /// An unsupported / malformed HTTP method.
    #[error("invalid HTTP method: {0}")]
    Method(#[from] http::method::InvalidMethod),

    /// An invalid endpoint / URL.
    #[error("invalid URL: {0}")]
    Url(#[from] url::ParseError),

    /// A request header name could not be constructed.
    #[error("invalid header name: {0}")]
    HeaderName(#[from] http::header::InvalidHeaderName),

    /// A request header value could not be constructed.
    #[error("invalid header value: {0}")]
    HeaderValue(#[from] http::header::InvalidHeaderValue),

    /// Any other error originating inside the `s3` module (signing,
    /// validation, decoding, and internal helpers).
    #[error("{0}")]
    Other(String),
}

impl Error {
    /// Whether the request surely never reached the server: it could not be made, or
    /// no connection to send it on was made. Anything else may have been received.
    #[must_use]
    pub fn nothing_sent(&self) -> bool {
        match self {
            Self::Method(_) | Self::Url(_) | Self::HeaderName(_) | Self::HeaderValue(_) => true,
            Self::Http(error) => error.is_builder() || error.is_connect(),
            Self::Transport { source, .. } => source
                .downcast_ref::<hyper_util::client::legacy::Error>()
                .is_some_and(hyper_util::client::legacy::Error::is_connect),
            Self::ResponseTimeout { phase, .. } => *phase == "connect",
            _ => false,
        }
    }

    /// The S3 error `Code` (e.g. `"NoSuchKey"`) if this is an API error.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Api(e) => e.code.as_deref(),
            _ => None,
        }
    }

    /// The HTTP status code if this is an API error.
    #[must_use]
    pub const fn status(&self) -> Option<u16> {
        match self {
            Self::Api(e) => Some(e.status),
            _ => None,
        }
    }

    /// Whether the request may be answered otherwise when it is sent again: no answer
    /// came, a redirect, or a server busy or failing for a while
    /// ([`ApiError::is_transient`]). A refusal, an answer that cannot be read, or an action the server
    /// does not implement stays as it is.
    #[must_use]
    pub fn may_change(&self) -> bool {
        match self {
            Self::Api(answer) => (300..400).contains(&answer.status) || answer.is_transient(),
            Self::Http(_) | Self::Transport { .. } | Self::ResponseTimeout { .. } | Self::Io(_) => {
                true
            }
            _ => false,
        }
    }

    /// Whether the API response has a 3xx HTTP status.
    #[must_use]
    pub fn is_redirect(&self) -> bool {
        self.status()
            .is_some_and(|status| (300..400).contains(&status))
    }

    /// `true` if this is a `404 Not Found` / `NoSuchKey`-style API error.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::Api(e) => {
                !self.is_redirect() && (e.status == 404 || e.code.as_deref() == Some("NoSuchKey"))
            }
            _ => false,
        }
    }

    /// `true` if a condition of the request did not hold: `412 Precondition
    /// Failed` / `PreconditionFailed`. For a create with `If-None-Match: *`,
    /// an object is at the key.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
    #[must_use]
    pub fn is_precondition_failed(&self) -> bool {
        match self {
            Self::Api(e) => {
                !self.is_redirect()
                    && (e.status == 412 || e.code.as_deref() == Some("PreconditionFailed"))
            }
            _ => false,
        }
    }

    /// `true` if a conflicting request on the same key, such as a delete,
    /// completed while the conditional write was under way (`409 Conflict` /
    /// `ConditionalRequestConflict`): the write can be sent again. Of two
    /// conditional writes of a key, the one that completes second is refused
    /// with [`Error::is_precondition_failed`], not this.
    ///
    /// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
    #[must_use]
    pub fn is_conditional_request_conflict(&self) -> bool {
        !self.is_redirect() && self.code() == Some("ConditionalRequestConflict")
    }
}

impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        Self::Other(format!("{e:#}"))
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(e: tokio::task::JoinError) -> Self {
        Self::Other(format!("background task failed: {e}"))
    }
}

/// Convenience alias used throughout the `s3` module's public API.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests {
    use super::*;

    #[test]
    fn a_malformed_answer_is_told_with_its_detail() {
        use crate::s3::responses::{ErrorResponse, from_xml_root};

        for (body, expected) in [
            (
                "<Error><Code>x</Wrong></Error>",
                "XML parse error: ill-formed document: expected `</Code>`, but `</Wrong>` was found",
            ),
            (
                "<Error><Code>a&#0;b</Code></Error>",
                "XML parse error: invalid character reference: 0x0 character is not permitted in XML",
            ),
        ] {
            let error = from_xml_root::<ErrorResponse>(body, "Error").unwrap_err();
            assert_eq!(Error::from(error).to_string(), expected);
        }
    }

    /// An answer that may change when the request is sent again, by status or by a code
    /// S3 documents as temporary; a refusal, or an action not implemented, does not.
    #[test]
    fn an_answer_that_may_change_is_told_apart() {
        let api = |status: u16, code: Option<&str>| {
            Error::Api(ApiError {
                status,
                code: code.map(str::to_string),
                message: None,
                details: String::new(),
            })
        };
        for (status, code, changes) in [
            (503, Some("SlowDown"), true),
            (500, None, true),
            (429, None, true),
            (408, None, true),
            (301, Some("PermanentRedirect"), true),
            (400, Some("RequestTimeout"), true),
            (409, Some("OperationAborted"), true),
            (499, Some("ClientDisconnect"), true),
            (400, Some("ServiceUnavailable"), true),
            (522, None, true),
            (524, None, true),
            (501, Some("InternalError"), false),
            (400, Some("InvalidArgument"), false),
            (403, Some("AccessDenied"), false),
            (404, Some("NoSuchUpload"), false),
            (409, Some("BucketAlreadyExists"), false),
            (501, Some("NotImplemented"), false),
        ] {
            assert_eq!(api(status, code).may_change(), changes, "{status} {code:?}");
        }
        assert!(!Error::Other("unreadable".into()).may_change());
    }

    #[test]
    fn test_api_error_display_and_accessors() {
        let err = Error::Api(ApiError {
            status: 404,
            code: Some("NoSuchKey".to_string()),
            message: Some("The specified key does not exist.".to_string()),
            details: "HTTP Status Code: 404 Not Found\nCode: NoSuchKey\n".to_string(),
        });

        assert_eq!(err.status(), Some(404));
        assert_eq!(err.code(), Some("NoSuchKey"));
        assert!(err.is_not_found());
        assert!(err.to_string().contains("NoSuchKey"));
    }

    #[test]
    fn test_other_has_no_code_or_status() {
        let err = Error::Other("boom".to_string());
        assert_eq!(err.code(), None);
        assert_eq!(err.status(), None);
        assert!(!err.is_not_found());
        assert_eq!(err.to_string(), "boom");
    }

    fn api(status: u16, code: Option<&str>) -> Error {
        Error::Api(ApiError {
            status,
            code: code.map(str::to_string),
            message: None,
            details: String::new(),
        })
    }

    #[test]
    fn test_precondition_failed_and_conditional_conflict() {
        assert!(api(412, Some("PreconditionFailed")).is_precondition_failed());
        assert!(api(412, None).is_precondition_failed());
        assert!(api(400, Some("PreconditionFailed")).is_precondition_failed());
        assert!(!api(301, Some("PreconditionFailed")).is_precondition_failed());
        assert!(!api(409, Some("ConditionalRequestConflict")).is_precondition_failed());
        assert!(!api(404, Some("NoSuchKey")).is_precondition_failed());
        assert!(!Error::Other("boom".into()).is_precondition_failed());

        assert!(api(409, Some("ConditionalRequestConflict")).is_conditional_request_conflict());
        // Another conflict is not one of a conditional write.
        assert!(!api(409, Some("OperationAborted")).is_conditional_request_conflict());
        assert!(!api(409, None).is_conditional_request_conflict());
        // A redirect is never an S3 error (#96).
        assert!(!api(307, Some("ConditionalRequestConflict")).is_conditional_request_conflict());
        assert!(!api(412, Some("PreconditionFailed")).is_conditional_request_conflict());
    }

    #[test]
    fn test_from_anyhow() {
        let err: Error = anyhow::anyhow!("internal failure").into();
        assert!(matches!(err, Error::Other(_)));
        assert!(err.to_string().contains("internal failure"));
    }
}
