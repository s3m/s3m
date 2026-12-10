//! Common test helpers for e2e integration tests
//!
//! This module contains shared utilities used across all e2e test files:
//! - `RustFSContext`: Manages the S3 test environment (external or `RustFS` container-based)
//! - Config file helpers: Create temporary s3m config files
//! - S3m binary helpers: Run s3m commands with proper setup
//! - Test file helpers: Create test files and calculate hashes

#![allow(dead_code, unused_imports, clippy::indexing_slicing)]

pub mod owned_bucket;
mod rustfs;
#[path = "../support/rustfs_runtime.rs"]
mod rustfs_runtime;

pub use rustfs::{RUSTFS_ROOT_PASSWORD, RUSTFS_ROOT_USER, RustFSContainer};
use rustfs_runtime::RustFSRuntime;

use std::env;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::NamedTempFile;

/// Create a temporary config.yml file for s3m
pub fn create_config_file(endpoint: &str, access_key: &str, secret_key: &str) -> NamedTempFile {
    create_config_file_with_options(endpoint, access_key, secret_key, None, false)
}

/// Create a temporary config.yml file with encryption and/or compression options
pub fn create_config_file_with_options(
    endpoint: &str,
    access_key: &str,
    secret_key: &str,
    enc_key: Option<&str>,
    compress: bool,
) -> NamedTempFile {
    use std::fmt::Write as _;

    let mut config_content = format!(
        r"---
hosts:
  s3:
    endpoint: {endpoint}
    access_key: {access_key}
    secret_key: {secret_key}
",
    );

    if let Some(key) = enc_key {
        writeln!(&mut config_content, "    enc_key: {key}").expect("Write failed");
    }

    if compress {
        config_content.push_str("    compress: true\n");
    }

    let mut config_file = NamedTempFile::new().expect("Failed to create temp config file");
    config_file
        .write_all(config_content.as_bytes())
        .expect("Failed to write config");
    config_file.flush().expect("Failed to flush config");
    config_file
}

/// S3 test context - either external or `RustFS` testcontainer-based
pub enum RustFSContext {
    External {
        endpoint: String,
        access_key: String,
        secret_key: String,
    },
    Container(Box<RustFSContainer>),
}

impl RustFSContext {
    /// Whether retained fixtures are owned by a disposable service boundary.
    ///
    /// External runners must identify the exact endpoint and container they
    /// own and remove that container on every exit, including test failures.
    pub fn owns_disposable_service(&self) -> bool {
        match self {
            Self::Container(_) => true,
            Self::External { endpoint, .. } => {
                let owned_endpoint = env::var_os("S3M_DISPOSABLE_OBJECT_LOCK_ENDPOINT");
                let id = env::var_os("S3M_DISPOSABLE_OBJECT_LOCK_CONTAINER_ID");
                match owned_endpoint {
                    None => {
                        assert!(
                            id.is_none(),
                            "disposable fixtures require S3M_DISPOSABLE_OBJECT_LOCK_ENDPOINT \
                             with S3M_DISPOSABLE_OBJECT_LOCK_CONTAINER_ID"
                        );
                        false
                    }
                    Some(owned_endpoint) => {
                        assert_eq!(
                            owned_endpoint.to_str(),
                            Some(endpoint.as_str()),
                            "disposable fixture endpoint must match the actual service"
                        );
                        let id = id.expect(
                            "disposable fixture must identify its exact owned container with \
                             S3M_DISPOSABLE_OBJECT_LOCK_CONTAINER_ID",
                        );
                        assert!(!id.is_empty(), "owned container ID must be present");
                        true
                    }
                }
            }
        }
    }

    /// Use the configured endpoint or start a `RustFS` container.
    pub async fn get_or_start() -> Self {
        match rustfs_runtime::resolve_rustfs_runtime(RUSTFS_ROOT_USER, RUSTFS_ROOT_PASSWORD) {
            RustFSRuntime::External(config) => {
                println!("Using external S3 endpoint at {}", config.endpoint);

                RustFSContext::External {
                    endpoint: config.endpoint,
                    access_key: config.access_key,
                    secret_key: config.secret_key,
                }
            }
            RustFSRuntime::ManagedContainer { podman_socket } => {
                if let Some(socket) = podman_socket {
                    println!("Auto-configured Podman socket at {}", socket.display());
                }

                println!("Starting RustFS testcontainer");
                let container = RustFSContainer::start().await;
                container.wait_for_ready().await.expect("RustFS ready");
                RustFSContext::Container(Box::new(container))
            }
        }
    }

    pub fn endpoint(&self) -> &str {
        match self {
            RustFSContext::External { endpoint, .. } => endpoint,
            RustFSContext::Container(c) => c.endpoint(),
        }
    }

    pub fn access_key(&self) -> &str {
        match self {
            RustFSContext::External { access_key, .. } => access_key,
            RustFSContext::Container(c) => &c.access_key,
        }
    }

    pub fn secret_key(&self) -> &str {
        match self {
            RustFSContext::External { secret_key, .. } => secret_key,
            RustFSContext::Container(c) => &c.secret_key,
        }
    }

    pub async fn create_bucket(&self, bucket_name: &str) -> anyhow::Result<()> {
        match self {
            RustFSContext::External { .. } => {
                // Create bucket using s3m binary (which handles auth properly)
                let output = run_s3m_with_rustfs(self, &["cb", &format!("s3/{bucket_name}")]);

                if output.status.success() {
                    Ok(())
                } else {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    // Check if bucket already exists (not an error)
                    if stderr.contains("BucketAlreadyOwnedByYou")
                        || stderr.contains("BucketAlreadyExists")
                    {
                        Ok(())
                    } else {
                        Err(anyhow::anyhow!("Failed to create bucket: {stderr}"))
                    }
                }
            }
            RustFSContext::Container(c) => c.create_bucket(bucket_name).await,
        }
    }
}

/// Get the path to the s3m binary built by Cargo for integration tests.
pub fn get_s3m_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_s3m"))
}

/// The home every run of the binary from this test process gets: a temporary
/// directory, so that the upload states and the configuration a run writes never go
/// to the user's own `~/.config/s3m`.
fn scratch_home() -> &'static Path {
    static HOME: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
    HOME.get_or_init(|| tempfile::tempdir().expect("a temporary home"))
        .path()
}

/// The binary, to run with a home of its own ([`scratch_home`]) and without the
/// caller's `S3M_HOME`. A test that needs another home sets `HOME` again.
pub fn s3m_command() -> Command {
    let mut command = Command::new(get_s3m_binary());
    command.env("HOME", scratch_home()).env_remove("S3M_HOME");
    command
}

/// Run s3m command with the S3 test context - creates a config file automatically.
pub fn run_s3m_with_rustfs(rustfs: &RustFSContext, args: &[&str]) -> std::process::Output {
    let config_file =
        create_config_file(rustfs.endpoint(), rustfs.access_key(), rustfs.secret_key());
    let config_path = config_file.path().to_str().expect("Invalid config path");

    let mut cmd = s3m_command();

    // Add --config flag first
    cmd.arg("--config").arg(config_path);

    // Then add the rest of the arguments
    cmd.args(args);

    let output = cmd.output().expect("Failed to execute s3m");

    // Keep config_file alive until command completes
    drop(config_file);

    output
}

/// Run s3m command without config (for --version, --help, etc.)
pub fn run_s3m(args: &[&str]) -> std::process::Output {
    let mut cmd = s3m_command();
    cmd.args(args);
    cmd.output().expect("Failed to execute s3m")
}

/// Helper to calculate blake3 hash of a file
///
/// Uses the production `blake3()` function from `s3m::s3::tools` to ensure
/// tests verify the actual code users will run (eating our own dog food).
pub fn calculate_file_hash(path: &std::path::Path) -> String {
    s3m::s3::tools::blake3(path).expect("Failed to calculate blake3 hash")
}

/// Helper to decompress a zstd file without depending on a system `zstd` binary.
pub fn decompress_zstd_to(input: &Path, output: &Path) {
    let source = std::fs::File::open(input).expect("Failed to open compressed file");
    let destination = std::fs::File::create(output).expect("Failed to create decompressed file");

    zstd::stream::copy_decode(source, destination).expect("Failed to decompress with zstd");
}

/// Helper to create a test file with specified size and content pattern
pub fn create_test_file_with_content(size: usize, pattern: &str) -> NamedTempFile {
    let mut file = NamedTempFile::new().expect("Failed to create temp file");
    let content = pattern.repeat(size / pattern.len() + 1);
    file.write_all(&content.as_bytes()[..size])
        .expect("Failed to write");
    file.flush().expect("Failed to flush");
    file
}
