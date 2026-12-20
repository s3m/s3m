use crate::{
    cli::{actions::Action, globals::GlobalArgs, progressbar::Bar, time},
    s3::{S3, actions, responses::VersionEntry},
    stream::{cipher_from_key, decrypt_chunk, parse_nonce_header},
};
use aead_stream::DecryptorBE32;
use anyhow::{Context, Result, anyhow};
use bytes::{Buf, BytesMut};
use bytesize::ByteSize;
use chacha20poly1305::ChaCha20Poly1305;
use colored::Colorize;
use http::{HeaderMap, header::CONTENT_TYPE};
use serde::Serialize;
use std::{
    cmp::min,
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
};
use tokio::{fs::OpenOptions, io::AsyncWriteExt};

mod download;
use download::download_response;

// Encrypted streams are framed as `[len(4)][ciphertext]`; a single frame is one
// upload read-chunk, far below the 512 MiB multipart part buffer. Reject absurd
// length prefixes (corrupt or hostile data) before buffering — a `u32` length
// could otherwise claim up to ~4 GiB.
const MAX_ENCRYPTED_CHUNK: usize = 512 * 1024 * 1024;

#[derive(Debug, Serialize, PartialEq, Eq)]
struct MetadataJsonOutput {
    bucket: Option<String>,
    key: String,
    version_id: Option<String>,
    content_length: Option<u64>,
    content_type: Option<String>,
    etag: Option<String>,
    last_modified: Option<String>,
    storage_class: Option<String>,
    checksum_crc32: Option<String>,
    checksum_crc32c: Option<String>,
    checksum_sha1: Option<String>,
    checksum_sha256: Option<String>,
    metadata: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
struct VersionsJsonOutput {
    bucket: Option<String>,
    key_prefix: String,
    versions: Vec<VersionJsonEntry>,
    delete_markers: Vec<DeleteMarkerJsonEntry>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
struct DeleteMarkerJsonEntry {
    key: String,
    version_id: String,
    is_latest: bool,
    last_modified: String,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
struct VersionJsonEntry {
    key: String,
    version_id: String,
    is_latest: bool,
    last_modified: String,
    size_bytes: u64,
    etag: String,
    storage_class: String,
}

struct DownloadState {
    file: tokio::fs::File,
    pb: Bar,
    file_size: u64,
    downloaded: u64,
    buffer: BytesMut,
    decryptor: Option<DecryptorBE32<ChaCha20Poly1305>>,
    is_encrypted: bool,
    can_decrypt: bool,
    cipher: Option<ChaCha20Poly1305>,
}

enum OutputFormat {
    Text,
    Json,
}

enum GetObjectRequest {
    Metadata {
        key: String,
        version: Option<String>,
        output: OutputFormat,
    },
    Versions {
        key: String,
        output: OutputFormat,
    },
    Download {
        key: String,
        version: Option<String>,
        dest: Option<String>,
        quiet: bool,
        force: bool,
    },
}

/// # Errors
/// Will return an error if the action fails
pub async fn handle(s3: &S3, action: Action, globals: GlobalArgs) -> Result<()> {
    if let Action::GetObject {
        key,
        metadata,
        dest,
        quiet,
        force,
        json,
        versions,
        version,
    } = action
    {
        let output = if json {
            OutputFormat::Json
        } else {
            OutputFormat::Text
        };

        let request = if metadata {
            GetObjectRequest::Metadata {
                key,
                version,
                output,
            }
        } else if versions {
            GetObjectRequest::Versions { key, output }
        } else {
            GetObjectRequest::Download {
                key,
                version,
                dest,
                quiet,
                force,
            }
        };

        return handle_get_action(s3, request, globals).await;
    }

    Ok(())
}

async fn handle_get_action(s3: &S3, request: GetObjectRequest, globals: GlobalArgs) -> Result<()> {
    match request {
        GetObjectRequest::Metadata {
            key,
            version,
            output,
        } => handle_metadata(s3, &key, version, matches!(output, OutputFormat::Json)).await,
        GetObjectRequest::Versions { key, output } => {
            handle_versions(s3, &key, matches!(output, OutputFormat::Json)).await
        }
        GetObjectRequest::Download {
            key,
            version,
            dest,
            quiet,
            force,
        } => download_object(s3, key, version, dest, quiet, force, globals).await,
    }
}

async fn download_object(
    s3: &S3,
    key: String,
    version: Option<String>,
    dest: Option<String>,
    quiet: bool,
    force: bool,
    globals: GlobalArgs,
) -> Result<()> {
    let file_name = Path::new(&key)
        .file_name()
        .with_context(|| format!("Failed to get file name from: {key}"))?;
    let action = actions::GetObject::new(&key, version);
    let mut res = action.request(s3, &globals).await?;
    // Validate the response before touching the destination, so a rejected
    // download never creates or truncates a local file.
    let file_size = res
        .content_length()
        .context("could not get content_length")?;
    let is_encrypted = is_s3m_encrypted(res.headers());
    let can_decrypt = is_encrypted && globals.enc_key.is_some();

    log::info!(
        "file_name: {}, is_encrypted: {}, can_decrypt: {}",
        file_name.to_string_lossy(),
        is_encrypted,
        can_decrypt
    );

    let final_file_name = determine_final_filename(file_name, can_decrypt);
    let path = get_dest(dest, &final_file_name)?;
    if path.is_file() && !force {
        return Err(anyhow!("file {} already exists", path.display()));
    }

    let file = create_output_file(&path, force).await?;
    let mut state = DownloadState::new(
        file,
        if quiet {
            Bar::default()
        } else {
            Bar::new(file_size)
        },
        file_size,
        is_encrypted,
        can_decrypt,
        create_cipher_if_needed(&globals, can_decrypt)?,
    );

    download_response(&mut res, &mut state, &globals).await?;
    state.finish();
    Ok(())
}

impl DownloadState {
    fn new(
        file: tokio::fs::File,
        pb: Bar,
        file_size: u64,
        is_encrypted: bool,
        can_decrypt: bool,
        cipher: Option<ChaCha20Poly1305>,
    ) -> Self {
        Self {
            file,
            pb,
            file_size,
            downloaded: 0,
            buffer: BytesMut::new(),
            decryptor: None,
            is_encrypted,
            can_decrypt,
            cipher,
        }
    }

    async fn process_chunk(&mut self, chunk: bytes::Bytes) -> Result<()> {
        self.downloaded = min(self.downloaded + chunk.len() as u64, self.file_size);
        self.buffer.extend_from_slice(&chunk);

        if self.can_decrypt {
            return self.process_encrypted_buffer().await;
        }

        if self.is_encrypted {
            return self.write_raw_buffer().await;
        }

        self.write_raw_buffer().await
    }

    async fn process_encrypted_buffer(&mut self) -> Result<()> {
        loop {
            if self.decryptor.is_none() {
                if self.buffer.len() < 8 {
                    break;
                }

                let header = self
                    .buffer
                    .get(..8)
                    .context("Failed to read nonce header")?;
                let nonce = parse_nonce_header(header)?;
                let cipher = self
                    .cipher
                    .clone()
                    .context("Cipher not initialized for decryption")?;
                self.decryptor = Some(DecryptorBE32::from_aead(cipher, (&nonce).into()));
                self.buffer.advance(8);
                continue;
            }

            if self.buffer.len() < 4 {
                break;
            }

            let len_bytes = self
                .buffer
                .get(..4)
                .context("Failed to read chunk length")?;
            let len = u32::from_be_bytes(
                len_bytes
                    .try_into()
                    .map_err(|_| anyhow!("Invalid chunk length bytes"))?,
            ) as usize;

            if len > MAX_ENCRYPTED_CHUNK {
                return Err(anyhow!(
                    "encrypted chunk length {len} exceeds the {MAX_ENCRYPTED_CHUNK}-byte limit; object appears corrupt"
                ));
            }

            if self.buffer.len() < 4 + len {
                break;
            }

            let encrypted_chunk = self
                .buffer
                .get(4..4 + len)
                .context("Failed to read encrypted chunk")?
                .to_vec();

            let decrypted_chunk = decrypt_chunk(
                self.decryptor
                    .as_mut()
                    .context("Decryptor not initialized")?,
                &encrypted_chunk,
            )
            .map_err(|_| anyhow!("Decryption failed, check your encryption key"))?;

            self.file.write_all(&decrypted_chunk).await?;
            self.update_progress();
            self.buffer.advance(4 + len);
        }

        Ok(())
    }

    async fn write_raw_buffer(&mut self) -> Result<()> {
        self.file.write_all(&self.buffer).await?;
        self.buffer.clear();
        self.update_progress();
        Ok(())
    }

    fn update_progress(&self) {
        if let Some(pb) = self.pb.progress.as_ref() {
            pb.set_position(self.downloaded);
        }
    }

    fn finish(&self) {
        if let Some(pb) = self.pb.progress.as_ref() {
            pb.finish();
        }
    }
}

async fn handle_metadata(s3: &S3, key: &str, version: Option<String>, json: bool) -> Result<()> {
    let action = actions::HeadObject::new(key, version.clone());
    let headers = action.request(s3).await?;
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json_metadata_output(s3, key, version, headers)?)?
        );
        return Ok(());
    }

    let max_key_len = headers
        .keys()
        .map(std::string::String::len)
        .max()
        .unwrap_or(0)
        + 1;

    for (k, v) in headers {
        println!(
            "{:<width$} {}",
            format!("{k}:").green(),
            v,
            width = max_key_len
        );
    }

    Ok(())
}

/// Every version and marker under the key prefix, in response order.
async fn list_versions(s3: &S3, key: &str) -> Result<Vec<VersionEntry>> {
    let mut entries = Vec::new();
    let mut action = actions::ListObjectVersions::new(key);
    // Every page start asked for so far: a listing that comes back to one would never
    // end.
    let mut asked = std::collections::HashSet::new();
    loop {
        let page = action.request_ordered(s3).await?;
        entries.extend(page.entries);
        if !page.is_truncated {
            return Ok(entries);
        }

        // A truncated page must say where the next one starts, and move on: asking
        // for the same page again would never end.
        let next = (
            page.next_key_marker.filter(|marker| !marker.is_empty()),
            page.next_version_id_marker
                .filter(|marker| !marker.is_empty()),
        );
        if next.0.is_none() {
            return Err(anyhow!(
                "ListObjectVersions returned a truncated page without a NextKeyMarker"
            ));
        }
        if !asked.insert(next.clone()) {
            return Err(anyhow!(
                "ListObjectVersions returned the same NextKeyMarker and NextVersionIdMarker twice"
            ));
        }
        (action.key_marker, action.version_id_marker) = next;
    }
}

async fn handle_versions(s3: &S3, key: &str, json: bool) -> Result<()> {
    let entries = list_versions(s3, key).await?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&versions_json_output(s3, key, entries))?
        );
        return Ok(());
    }

    if entries.is_empty() {
        println!("No versions found for key: {key}");
        return Ok(());
    }

    for entry in entries {
        print_version_entry(entry)?;
    }

    Ok(())
}

fn versions_json_output(s3: &S3, key: &str, entries: Vec<VersionEntry>) -> VersionsJsonOutput {
    let mut output = VersionsJsonOutput {
        bucket: s3.bucket().map(str::to_string),
        key_prefix: key.to_string(),
        versions: Vec::new(),
        delete_markers: Vec::new(),
    };
    for entry in entries {
        match entry {
            VersionEntry::Version(version) => {
                output.versions.push(VersionJsonEntry {
                    key: version.key,
                    version_id: version.version_id,
                    is_latest: version.is_latest,
                    last_modified: version.last_modified,
                    size_bytes: version.size,
                    etag: version.e_tag,
                    storage_class: version.storage_class,
                });
            }
            VersionEntry::DeleteMarker(marker) => {
                output.delete_markers.push(DeleteMarkerJsonEntry {
                    key: marker.key,
                    version_id: marker.version_id,
                    is_latest: marker.is_latest,
                    last_modified: marker.last_modified,
                });
            }
        }
    }
    output
}

fn print_version_entry(entry: VersionEntry) -> Result<()> {
    let (key, id, latest, date, label) = match entry {
        VersionEntry::Version(version) => (
            version.key,
            version.version_id,
            version.is_latest,
            time::display(time::parse_rfc3339(&version.last_modified)?),
            ByteSize(version.size).to_string().yellow(),
        ),
        VersionEntry::DeleteMarker(marker) => (
            marker.key,
            marker.version_id,
            marker.is_latest,
            if marker.last_modified.is_empty() {
                "-".to_string()
            } else {
                time::display(time::parse_rfc3339(&marker.last_modified)?)
            },
            "delete marker".yellow(),
        ),
    };
    let date = format!("[{date}]").green();
    let latest = if latest { " (latest)" } else { "" };
    println!("{date} {label:>10} {key}{latest} ID: {id}");
    Ok(())
}

fn determine_final_filename(file_name: &OsStr, can_decrypt: bool) -> OsString {
    if can_decrypt {
        let file_name_str = file_name.to_string_lossy();
        if let Some(stripped) = file_name_str.strip_suffix(".enc") {
            OsString::from(stripped)
        } else {
            file_name.to_os_string()
        }
    } else {
        file_name.to_os_string()
    }
}

async fn create_output_file(path: &Path, force: bool) -> Result<tokio::fs::File> {
    let mut options = OpenOptions::new();
    options.write(true).create(true);

    if force {
        options.truncate(true);
    }

    options
        .open(path)
        .await
        .with_context(|| format!("could not open {}", path.display()))
}

fn create_cipher_if_needed(
    globals: &GlobalArgs,
    can_decrypt: bool,
) -> Result<Option<ChaCha20Poly1305>> {
    if can_decrypt {
        let secret = globals
            .enc_key
            .as_ref()
            .context("Encryption key is required but not provided")?;
        Ok(Some(cipher_from_key(secret)?))
    } else {
        Ok(None)
    }
}

fn get_dest(dest: Option<String>, file_name: &OsStr) -> Result<PathBuf> {
    if let Some(d) = dest {
        let mut path_buf = PathBuf::from(&d);

        // Check if the provided path is a directory
        if path_buf.is_dir() {
            path_buf.push(file_name);
            return Ok(path_buf);
        }

        // If it's a file, check if the parent directory exists
        if let Some(parent) = path_buf.parent() {
            if parent.exists() {
                return Ok(path_buf);
            } else if path_buf.components().count() > 1 {
                return Err(anyhow!(
                    "parent directory {} does not exist",
                    parent.display()
                ));
            }
            return Ok(Path::new(".").join(path_buf));
        }
    }

    // Use default path if dest is None
    Ok(Path::new(".").join(file_name))
}

/// Returns `true` if the Content-Type is `application/vnd.s3m.encrypted`
/// or starts with that (e.g., `application/vnd.s3m.encrypted`)
pub fn is_s3m_encrypted(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/vnd.s3m.encrypted"))
}

fn json_metadata_output(
    s3: &S3,
    key: &str,
    version: Option<String>,
    headers: BTreeMap<String, String>,
) -> Result<MetadataJsonOutput> {
    let metadata = headers
        .iter()
        .filter_map(|(header, value)| {
            header
                .strip_prefix("x-amz-meta-")
                .map(|metadata_key| (metadata_key.to_string(), value.clone()))
        })
        .collect();

    Ok(MetadataJsonOutput {
        bucket: s3.bucket().map(str::to_string),
        key: key.to_string(),
        version_id: version,
        content_length: headers
            .get("content-length")
            .and_then(|value| value.parse::<u64>().ok()),
        content_type: headers.get("content-type").cloned(),
        etag: headers.get("etag").cloned(),
        last_modified: headers
            .get("last-modified")
            .map(|value| normalize_json_timestamp(value))
            .transpose()?,
        storage_class: headers.get("x-amz-storage-class").cloned(),
        checksum_crc32: headers.get("x-amz-checksum-crc32").cloned(),
        checksum_crc32c: headers.get("x-amz-checksum-crc32c").cloned(),
        checksum_sha1: headers.get("x-amz-checksum-sha1").cloned(),
        checksum_sha256: headers.get("x-amz-checksum-sha256").cloned(),
        metadata,
        headers,
    })
}

fn normalize_json_timestamp(value: &str) -> Result<String> {
    time::parse_http_date(value)
        .map(time::rfc3339)
        .map_err(|error| anyhow!("Failed to parse Last-Modified header '{value}': {error}"))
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
    use anyhow::Result;
    use mockito::{Matcher, Server};
    use secrecy::SecretString;

    #[tokio::test]
    async fn test_oversized_encrypted_chunk_rejected() {
        let file = tokio::fs::File::from_std(tempfile::tempfile().unwrap());
        let mut state = DownloadState::new(file, Bar::default(), 1 << 30, true, true, None);
        // Move past the nonce-header stage by injecting a decryptor directly.
        let key = SecretString::new("0123456789abcdef0123456789abcdef".into());
        let (_, nonce) = crate::stream::init_encryption(&key).unwrap();
        state.decryptor = Some(crate::stream::init_decryption(&key, &nonce).unwrap());
        // A frame claiming u32::MAX bytes must be rejected before buffering.
        state.buffer.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(state.process_encrypted_buffer().await.is_err());
    }

    struct Test {
        dest: Option<String>,
        file_name: &'static OsStr,
        expected: Option<PathBuf>,
        error_expected: bool,
    }

    #[tokio::test]
    async fn test_get_dest() -> Result<()> {
        let tests = vec![
            Test {
                dest: None,
                file_name: OsStr::new("key.json"),
                expected: Some(Path::new(".").join("key.json")),
                error_expected: false,
            },
            Test {
                dest: Some("./file.txt".to_string()),
                file_name: OsStr::new("key.json"),
                expected: Some(Path::new(".").join("file.txt")),
                error_expected: false,
            },
            Test {
                dest: Some(".".to_string()),
                file_name: OsStr::new("key.json"),
                expected: Some(Path::new(".").join("key.json")),
                error_expected: false,
            },
            Test {
                dest: Some("file.txt".to_string()),
                file_name: OsStr::new("key.json"),
                expected: Some(Path::new(".").join("file.txt")),
                error_expected: false,
            },
            Test {
                dest: Some("/file.txt".to_string()),
                file_name: OsStr::new("key.json"),
                expected: Some(Path::new("/").join("file.txt")),
                error_expected: false,
            },
            Test {
                dest: Some("tmp/file.txt".to_string()),
                file_name: OsStr::new("key.json"),
                expected: None,
                error_expected: true,
            },
            Test {
                dest: Some("a/b/cfile.txt".to_string()),
                file_name: OsStr::new("key.json"),
                expected: None,
                error_expected: true,
            },
        ];

        for test in tests {
            match get_dest(test.dest, test.file_name) {
                Ok(res) => {
                    // If an error was expected but the call succeeded, fail the test
                    assert!(!test.error_expected, "Expected an error, but got: {res:?}");
                    assert_eq!(res, test.expected.unwrap());
                }
                Err(_) => {
                    // If an error was not expected but the test failed, fail the test
                    assert!(test.error_expected, "Unexpected error");
                }
            }
        }

        Ok(())
    }

    #[test]
    fn test_json_metadata_output_extracts_fields() {
        let mut headers = BTreeMap::new();
        headers.insert("content-length".to_string(), "42".to_string());
        headers.insert("content-type".to_string(), "text/plain".to_string());
        headers.insert("etag".to_string(), "\"etag\"".to_string());
        headers.insert(
            "last-modified".to_string(),
            "Sat, 14 Mar 2026 08:00:00 GMT".to_string(),
        );
        headers.insert("x-amz-meta-owner".to_string(), "alice".to_string());
        let s3 = S3::new(
            &crate::s3::Credentials::new("AKIA", &secrecy::SecretString::new("secret".into())),
            &"us-east-1".parse::<crate::s3::Region>().unwrap(),
            Some("bucket".to_string()),
            false,
        );

        let output =
            json_metadata_output(&s3, "path/file.txt", Some("v1".to_string()), headers).unwrap();
        let rendered = serde_json::to_value(output).unwrap();

        assert_eq!(rendered["bucket"], "bucket");
        assert_eq!(rendered["key"], "path/file.txt");
        assert_eq!(rendered["version_id"], "v1");
        assert_eq!(rendered["content_length"], 42);
        assert_eq!(rendered["last_modified"], "2026-03-14T08:00:00+00:00");
        assert_eq!(rendered["metadata"]["owner"], "alice");
    }

    #[test]
    fn test_json_metadata_output_rejects_invalid_last_modified() {
        let mut headers = BTreeMap::new();
        headers.insert("last-modified".to_string(), "not-a-date".to_string());
        let s3 = S3::new(
            &crate::s3::Credentials::new("AKIA", &secrecy::SecretString::new("secret".into())),
            &"us-east-1".parse::<crate::s3::Region>().unwrap(),
            Some("bucket".to_string()),
            false,
        );

        let err = json_metadata_output(&s3, "path/file.txt", None, headers)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Failed to parse Last-Modified header"));
    }

    fn test_s3(endpoint: String) -> S3 {
        S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &Region::custom("us-west-1", endpoint),
            Some("bucket".to_string()),
            false,
        )
    }

    #[tokio::test]
    async fn test_handle_metadata_json_branch() {
        let mut server = Server::new_async().await;
        let _head = server
            .mock("HEAD", "/bucket/file.txt")
            .with_status(200)
            .with_header("content-length", "42")
            .with_header("content-type", "text/plain")
            .with_header("etag", "\"head-etag\"")
            .with_header("x-amz-meta-owner", "alice")
            .create_async()
            .await;

        handle(
            &test_s3(server.url()),
            Action::GetObject {
                dest: None,
                metadata: true,
                key: "file.txt".to_string(),
                quiet: false,
                force: false,
                json: true,
                versions: false,
                version: None,
            },
            GlobalArgs::new(),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_handle_versions_json_branch() {
        let mut server = Server::new_async().await;
        let _versions = server
            .mock("GET", "/bucket")
            .match_query(Matcher::AllOf(vec![
                Matcher::UrlEncoded("prefix".into(), "prefix".into()),
                Matcher::UrlEncoded("versions".into(), String::new()),
            ]))
            .with_status(200)
            .with_header("content-type", "application/xml")
            .with_body(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListVersionsResult><Name>bucket</Name><Prefix>prefix</Prefix><KeyMarker></KeyMarker><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Version><Key>prefix</Key><VersionId>v1</VersionId><IsLatest>true</IsLatest><LastModified>2026-03-14T00:00:00.000Z</LastModified><ETag>"etag"</ETag><Size>5</Size><Owner><ID>owner</ID></Owner><StorageClass>STANDARD</StorageClass></Version></ListVersionsResult>"#,
            )
            .create_async()
            .await;

        handle(
            &test_s3(server.url()),
            Action::GetObject {
                dest: None,
                metadata: false,
                key: "prefix".to_string(),
                quiet: false,
                force: false,
                json: true,
                versions: true,
                version: None,
            },
            GlobalArgs::new(),
        )
        .await
        .unwrap();
    }
}
