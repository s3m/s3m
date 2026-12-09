//! The host configuration (`config.yml`) lives in `s3m-core`, so a library user
//! reaches the same hosts; the CLI uses it from there.

pub use s3m_core::config::{Config, Host, MonitorRule};
