//! `s3m-core` — the reusable S3 client and streaming engine behind the `s3m`
//! CLI.
//!
//! This crate is intentionally free of any command-line concerns so it can be
//! embedded by other applications. Its modules are:
//!
//! - [`s3`]: the S3 client ([`S3`]), credentials, region, signing, and the
//!   typed request [`Error`] returned by every action.
//! - [`config`]: the hosts of `config.yml`.
//! - `stream` (with the default `stream` feature): resumable multipart uploads
//!   plus the compression/encryption transfer pipelines, and `progressbar`.
//!
//! Without default features (`default-features = false`), the crate is the S3
//! client and the host configuration alone, without the dependencies of the
//! streaming engine.

pub mod config;
#[cfg(feature = "stream")]
pub mod progressbar;
pub mod s3;
#[cfg(feature = "stream")]
pub mod stream;

// Curated re-exports: the core building blocks a consumer needs without
// reaching into deep module paths.
pub use crate::s3::error::Result;
pub use crate::s3::{
    ApiError, Credentials, Error, ObjectLock, ObjectLockMode, Region, RequestOptions, S3,
};
