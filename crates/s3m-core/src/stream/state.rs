use crate::stream::{
    db::{DB_PARTS, DB_UPLOADED, cleanup_lock, is_busy, open_state_once},
    legacy,
    part::Part,
};
use anyhow::{Context, Result};
use rkyv::{from_bytes, rancor::Error as RkyvError};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

pub const STATE_FILE: &str = "state.yml";
const ACTIVE_SECONDS: u64 = 3_600;
const STALE_SECONDS: u64 = 60 * 60 * 24 * 7;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum StreamMode {
    FileMultipart,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamMetadata {
    pub version: u8,
    pub id: String,
    pub host: String,
    pub bucket: String,
    pub key: String,
    pub source_path: PathBuf,
    pub checksum: String,
    pub file_size: u64,
    pub file_mtime: u128,
    pub part_size: u64,
    pub db_key: String,
    pub created_at: u64,
    #[serde(default)]
    pub updated_at: Option<u64>,
    pub pipe: bool,
    pub compress: bool,
    pub encrypt: bool,
    pub mode: StreamMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamStatus {
    Active,
    Resumable,
    Stale,
    Broken,
    Complete,
}

impl StreamStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Resumable => "resumable",
            Self::Stale => "stale",
            Self::Broken => "broken",
            Self::Complete => "complete",
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamEntry {
    pub id: String,
    pub state_dir: PathBuf,
    pub metadata: Option<StreamMetadata>,
    pub status: StreamStatus,
    pub upload_id: Option<String>,
    pub etag: Option<String>,
    pub parts_total: usize,
    pub parts_pending: usize,
    pub parts_uploaded: usize,
    pub bytes_uploaded: u64,
    pub updated_at: Option<u64>,
    pub error: Option<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CleanSummary {
    pub removed: Vec<String>,
    pub kept: Vec<String>,
}

#[derive(Debug, Default)]
struct DbSnapshot {
    upload_id: Option<String>,
    etag: Option<String>,
    /// A multipart upload replaced by a single PUT is still open on the server.
    abort_pending: bool,
    /// Uploads retired from the state of the key, still to be aborted.
    retired: Vec<String>,
    parts_pending: usize,
    parts_uploaded: usize,
    bytes_uploaded: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimestampTrust {
    Trusted,
    Legacy,
}

#[must_use]
pub fn streams_dir(base_path: &Path) -> PathBuf {
    base_path.join("streams")
}

#[must_use]
pub fn state_dir(base_path: &Path, id: &str) -> PathBuf {
    streams_dir(base_path).join(id)
}

#[must_use]
pub fn state_file_path(base_path: &Path, id: &str) -> PathBuf {
    state_dir(base_path, id).join(STATE_FILE)
}

/// # Errors
/// Will return `Err` if can not write the stream metadata
pub fn write_metadata(base_path: &Path, metadata: &StreamMetadata) -> Result<()> {
    let state_dir = state_dir(base_path, &metadata.id);
    fs::create_dir_all(&state_dir)?;
    let mut metadata = metadata.clone();
    if metadata.updated_at.is_none() {
        metadata.updated_at = Some(metadata.created_at);
    }
    replace_metadata(&state_dir, &metadata)
}

/// # Errors
/// Will return `Err` if the persisted stream metadata can not be refreshed
pub fn touch_metadata(state_dir: &Path) -> Result<()> {
    let path = state_dir.join(STATE_FILE);
    if !path.exists() {
        return Ok(());
    }

    let mut metadata = load_metadata(state_dir)?;
    metadata.updated_at = Some(now_secs());
    replace_metadata(state_dir, &metadata)
}

fn replace_metadata(dir: &Path, metadata: &StreamMetadata) -> Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.write_all(serde_saphyr::to_string(metadata)?.as_bytes())?;
    temp.persist(dir.join(STATE_FILE))?;
    Ok(())
}

/// # Errors
/// Will return `Err` if scanning the streams directory fails
pub fn scan_streams(base_path: &Path) -> Result<Vec<StreamEntry>> {
    let mut entries = Vec::new();
    visit_streams(base_path, false, |_, states, _| {
        entries.extend(states);
        Ok(())
    })?;
    entries.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    Ok(entries)
}

/// Inspect under the sled lock, then close the database before the visitor removes its files.
fn visit_streams(
    base_path: &Path,
    cleaning: bool,
    mut visit: impl FnMut(&Path, Vec<StreamEntry>, bool) -> Result<()>,
) -> Result<()> {
    let streams = streams_dir(base_path);
    if !streams.try_exists()? {
        return Ok(());
    }
    for dir in fs::read_dir(&streams)? {
        let dir = dir?;
        if dir.file_type()?.is_dir() {
            let path = dir.path();
            let Some(db) = open_state_once(&path).transpose() else {
                continue;
            };
            let name = dir.file_name();
            let id = name.to_string_lossy();
            let result = db
                .as_ref()
                .map_err(|error| anyhow::anyhow!("{error}"))
                .and_then(|db| inspect_directory(&id, &path, db));
            let (entries, removable) = result.unwrap_or_else(|error| {
                let mut entry = load_entry(&id, &path, load_metadata(&path), Err(error));
                if entry.metadata.is_some() && db.as_ref().is_err_and(is_busy) {
                    entry.status = StreamStatus::Active;
                }
                (vec![entry], false)
            });
            // Keep new opens out between dropping sled and removing its files.
            let _removal = if cleaning && removable {
                let lock = cleanup_lock(&streams)?;
                lock.lock()?;
                Some(lock)
            } else {
                None
            };
            drop(db);
            visit(&path, entries, removable)?;
        }
    }
    Ok(())
}

fn inspect_directory(id: &str, path: &Path, db: &sled::Db) -> Result<(Vec<StreamEntry>, bool)> {
    let mut metadata = load_metadata(path);
    let mut key = metadata.as_ref().ok().map(|m| m.db_key.clone());
    if !id.starts_with("v2-") {
        let owners = legacy::unfinished_owners(db, metadata.as_ref().ok())?;
        if owners.len() > 1 {
            let states = legacy::shared_entries(id, path, db, metadata.as_ref().ok(), &owners)?;
            return Ok((states, !has_upload_id(db)?));
        }
        if let Some(owner) = owners.into_iter().next() {
            if key.as_ref().is_some_and(|key| *key != owner) {
                metadata = Err(anyhow::anyhow!(
                    "metadata belongs to a completed destination"
                ));
            }
            key = Some(owner);
        }
    }
    let snapshot = inspect_db(db, key);
    let mut entry = load_entry(id, path, metadata, snapshot);
    let done = matches!(entry.status, StreamStatus::Broken | StreamStatus::Complete);
    let open = if done { open_uploads(db)? } else { Vec::new() };
    if !open.is_empty() {
        entry.status = StreamStatus::Broken;
        let reason = entry.error.get_or_insert_with(String::new);
        if !reason.is_empty() {
            reason.push_str("; ");
        }
        reason.push_str("kept because the database has a saved upload id");
        // Named, each one: in a pre-v2 state shared by several keys, it may not be the
        // one of the key its metadata names (#124).
        if entry
            .upload_id
            .as_ref()
            .is_none_or(|id| open != [id.clone()])
        {
            reason.push_str(" that may be open: ");
            reason.push_str(&open.join(", "));
        }
    }
    let removable = done && open.is_empty();
    Ok((vec![entry], removable))
}

fn load_entry(
    id: &str,
    state_dir: &Path,
    metadata: Result<StreamMetadata>,
    snapshot: Result<DbSnapshot>,
) -> StreamEntry {
    let (metadata, metadata_error) = match metadata {
        Ok(metadata) => (Some(metadata), None),
        Err(error) => (None, Some(error.to_string())),
    };
    let trusted_updated_at = metadata.as_ref().and_then(|metadata| metadata.updated_at);
    let updated_at = trusted_updated_at.or_else(|| directory_timestamp(state_dir));

    match snapshot {
        Ok(snapshot) => {
            let parts_total = snapshot.parts_pending + snapshot.parts_uploaded;
            // An upload whose abort is still pending is not done: `streams clean`
            // must keep the only record of it.
            let to_abort = to_abort(&snapshot, metadata.as_ref());
            let status = if !to_abort.is_empty() {
                // Never resumed: it is shown as what it is, with what aborts it (#120).
                StreamStatus::Broken
            } else if snapshot.etag.is_some() && !snapshot.abort_pending {
                StreamStatus::Complete
            } else if snapshot.upload_id.is_none() || metadata.is_none() {
                StreamStatus::Broken
            } else {
                determine_status(
                    updated_at,
                    if trusted_updated_at.is_some() {
                        TimestampTrust::Trusted
                    } else {
                        TimestampTrust::Legacy
                    },
                )
            };
            StreamEntry {
                id: id.to_string(),
                state_dir: state_dir.to_path_buf(),
                metadata,
                status,
                upload_id: snapshot.upload_id,
                etag: snapshot.etag,
                parts_total,
                parts_pending: snapshot.parts_pending,
                parts_uploaded: snapshot.parts_uploaded,
                bytes_uploaded: snapshot.bytes_uploaded,
                updated_at,
                error: [
                    metadata_error,
                    (!to_abort.is_empty()).then(|| to_abort.join("; ")),
                ]
                .into_iter()
                .flatten()
                .reduce(|first, second| format!("{first}; {second}")),
            }
        }
        Err(error) => {
            let error_message = metadata_error.unwrap_or_else(|| error.to_string());

            StreamEntry {
                id: id.to_string(),
                state_dir: state_dir.to_path_buf(),
                metadata,
                status: StreamStatus::Broken,
                upload_id: None,
                etag: None,
                parts_total: 0,
                parts_pending: 0,
                parts_uploaded: 0,
                bytes_uploaded: 0,
                updated_at,
                error: Some(error_message),
            }
        }
    }
}

/// What is to be aborted in a state, and never resumed: the upload saved there when
/// its abort is pending, and those retired from it; each with the command that aborts
/// it, where the metadata tells the destination.
fn to_abort(snapshot: &DbSnapshot, metadata: Option<&StreamMetadata>) -> Vec<String> {
    let saved = snapshot
        .upload_id
        .iter()
        .filter(|_| snapshot.abort_pending)
        .map(|id| {
            let why = if snapshot.retired.contains(id) {
                "retired"
            } else {
                "replaced"
            };
            (id, why)
        });
    let retired = snapshot
        .retired
        .iter()
        .filter(|id| !snapshot.abort_pending || snapshot.upload_id.as_ref() != Some(*id))
        .map(|id| (id, "retired"));
    saved
        .chain(retired)
        .map(|(id, why)| {
            let how = metadata.map_or_else(
                || format!("upload {id}"),
                |metadata| {
                    format!(
                        "`{}`",
                        crate::s3::actions::AbortMultipartUpload::new(&metadata.key, id)
                            .command(&metadata.host, &metadata.bucket)
                    )
                },
            );
            format!("{why} upload to abort, never to resume: {how}")
        })
        .collect()
}

fn determine_status(updated_at: Option<u64>, timestamp_trust: TimestampTrust) -> StreamStatus {
    let age = updated_at.and_then(|updated| now_secs().checked_sub(updated));
    if timestamp_trust == TimestampTrust::Legacy {
        return if age.is_some_and(|age| age >= STALE_SECONDS) {
            StreamStatus::Stale
        } else {
            StreamStatus::Resumable
        };
    }

    if age.is_some_and(|age| age <= ACTIVE_SECONDS) {
        StreamStatus::Active
    } else if age.is_some_and(|age| age >= STALE_SECONDS) {
        StreamStatus::Stale
    } else {
        StreamStatus::Resumable
    }
}

fn inspect_db(db: &sled::Db, key: Option<String>) -> Result<DbSnapshot> {
    let db_key = match key {
        Some(key) => key,
        None => infer_db_key(db)?.context("missing stream db key")?,
    };

    let upload_id = read_record(db, &db_key)?;
    let etag = read_record(db, &format!("etag {db_key}"))?;

    // Retired from the state of the key (one whose retirement stopped half way is
    // still saved there too): to be aborted, never resumed (#117).
    let mut retired = Vec::new();
    if let Some(tree) = legacy::existing_tree(db, crate::stream::db::DB_RETIRED)? {
        for entry in &tree {
            let (id, key) = entry?;
            if key == db_key.as_bytes() {
                retired.push(String::from_utf8(id.to_vec())?);
            }
        }
    }
    let abort_pending = db.contains_key(format!("abort {db_key}").as_bytes())?;

    // Looked at without making them: a listing does not write a state (#121).
    let pending_tree = legacy::existing_tree(db, DB_PARTS)?;
    let uploaded_tree = legacy::existing_tree(db, DB_UPLOADED)?;

    let mut snapshot = DbSnapshot {
        upload_id,
        etag,
        abort_pending,
        retired,
        parts_pending: pending_tree.as_ref().map_or(0, sled::Tree::len),
        parts_uploaded: uploaded_tree.as_ref().map_or(0, sled::Tree::len),
        bytes_uploaded: 0,
    };

    for item in uploaded_tree.iter().flat_map(|tree| tree.iter().values()) {
        let value = item?;
        let part: Part = from_bytes::<Part, RkyvError>(&value)?;
        snapshot.bytes_uploaded += part.get_chunk();
    }

    Ok(snapshot)
}

pub(super) fn read_record(db: &sled::Db, key: &str) -> Result<Option<String>> {
    Ok(db
        .get(key)?
        .map(|value| String::from_utf8(value.to_vec()))
        .transpose()?)
}

/// Whether the state keeps the only record of an upload that may still be open on its
/// server ([`legacy::may_be_open`]), or of one retired from it and not yet aborted.
fn has_upload_id(db: &sled::Db) -> Result<bool> {
    Ok(!open_uploads(db)?.is_empty())
}

/// The ids of the uploads of a state that may still be open on their server: those
/// saved there and not known to be done, of any key a pre-v2 state shares (#124), and
/// those retired from it.
fn open_uploads(db: &sled::Db) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    for key in db.iter().keys() {
        let key = key?;
        let key = std::str::from_utf8(&key)?;
        if legacy::record_owner(key).is_none()
            && legacy::may_be_open(db, key)?
            && let Some(id) = read_record(db, key)?
        {
            ids.push(id);
        }
    }
    if let Some(retired) = legacy::existing_tree(db, crate::stream::db::DB_RETIRED)? {
        for id in retired.iter().keys() {
            ids.push(String::from_utf8(id?.to_vec())?);
        }
    }
    ids.sort();
    ids.dedup();
    Ok(ids)
}

// A single PUT leaves just an ETag. With no YAML, prefer the multipart
// upload ID when available so broken entries still identify the open upload.
fn infer_db_key(db: &sled::Db) -> Result<Option<String>> {
    let mut upload = None;
    let mut etag = None;
    for key in db.iter().keys() {
        let key = key?;
        let key = std::str::from_utf8(&key)?;
        if let Some(owner) = key.strip_prefix("etag ") {
            etag = Some(owner.to_owned());
        } else if legacy::record_owner(key).is_none() && !legacy::is_complete(db, key)? {
            if upload.is_some() {
                return Ok(None);
            }
            upload = Some(key.to_owned());
        }
    }
    Ok(upload.or(etag))
}

/// Read the metadata in an upload's state directory.
///
/// # Errors
/// Returns an error if `state.yml` cannot be read or parsed.
pub fn load_metadata(state_dir: &Path) -> Result<StreamMetadata> {
    let file = fs::File::open(state_dir.join(STATE_FILE))?;
    // Keep errors single-line; they are shown in stream listings.
    let options = serde_saphyr::options! { with_snippet: false };
    Ok(serde_saphyr::from_reader_with_options(file, options)?)
}

fn directory_timestamp(state_dir: &Path) -> Option<u64> {
    let metadata = fs::metadata(state_dir).ok()?;
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs())
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or_default(|duration| duration.as_secs())
}

/// # Errors
/// Will return `Err` if cleaning the streams directory fails
pub fn clean_streams(base_path: &Path) -> Result<CleanSummary> {
    let mut summary = CleanSummary::default();

    visit_streams(base_path, true, |path, states, removable| {
        let ids = states.into_iter().map(|entry| entry.id);
        if removable {
            fs::remove_dir_all(path)?;
            summary.removed.extend(ids);
        } else {
            summary.kept.extend(ids);
        }
        Ok(())
    })?;

    Ok(summary)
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
    use crate::{
        s3::{Credentials, Region, S3},
        stream::db::{Db, is_lock_error, open_state},
    };
    use secrecy::SecretString;
    use tempfile::tempdir;

    // sled can keep the state lock for a moment after a handle is dropped. Listing
    // doesn't wait for a lock (it means another s3m is uploading), so a test that
    // lists right after dropping its own handle waits here first.
    fn wait_for_state_lock(state_dir: &Path) {
        drop(open_state(state_dir).unwrap());
    }

    // #77 review: the upload's checksum record sits next to the upload id in the
    // state db. Inferring the db key of a state without metadata must skip it, as it
    // skips the etag record.
    #[test]
    fn test_infer_db_key_skips_the_checksum_record() {
        use crate::s3::checksum::ChecksumAlgorithm;

        let dir = tempdir().unwrap();
        let db = Db::new(&test_s3(), "key", "stream-1", 1, dir.path()).unwrap();
        db.save_upload_checksum(Some(&ChecksumAlgorithm::Sha256))
            .unwrap();
        // Only the checksum record, as after a stop before the upload id was saved.
        assert_eq!(infer_db_key(db.db()).unwrap(), None);

        db.save_upload_id("upload-1").unwrap();
        db.save_etag("\"etag\"").unwrap();
        assert_eq!(
            infer_db_key(db.db()).unwrap(),
            Some(db.state_key().to_string())
        );
    }

    fn test_s3() -> S3 {
        S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("bucket".to_string()),
            false,
        )
    }

    #[test]
    fn cleanup_releases_the_database_before_removal() {
        let dir = tempdir().unwrap();
        let (db, id) = fixture_db(false, "done", dir.path());
        db.save_etag("\"done\"").unwrap();
        drop(db);
        wait_for_state_lock(&state_dir(dir.path(), &id));
        visit_streams(dir.path(), true, |path, _, removable| {
            assert!(removable);
            // Linux permits unlinking locked files. Take the underlying file
            // lock to check sled has closed it before removal.
            let file = fs::File::options()
                .read(true)
                .write(true)
                .open(path.join("db"))?;
            file.try_lock()?;
            drop(file);
            fs::remove_dir_all(path)?;
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn an_upload_cannot_reopen_a_directory_during_removal() {
        let dir = tempdir().unwrap();
        let (db, id) = fixture_db(false, "done", dir.path());
        db.save_etag("\"done\"").unwrap();
        drop(db);
        wait_for_state_lock(&state_dir(dir.path(), &id));
        visit_streams(dir.path(), true, |path, _, removable| {
            assert!(removable);
            assert!(
                open_state_once(path)
                    .unwrap_err()
                    .to_string()
                    .contains("stream cleanup in progress")
            );
            fs::remove_dir_all(path)?;
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn listing_waits_for_transient_cleanup() {
        let dir = tempdir().unwrap();
        let (db, id) = fixture_db(false, "done", dir.path());
        db.save_etag("done").unwrap();
        drop(db);
        wait_for_state_lock(&state_dir(dir.path(), &id));
        let lock = cleanup_lock(&streams_dir(dir.path())).unwrap();
        lock.lock().unwrap();
        let release = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(60));
            drop(lock);
        });
        let entries = scan_streams(dir.path()).unwrap();
        release.join().unwrap();
        assert_eq!(entries[0].status, StreamStatus::Complete);
    }

    #[test]
    fn legacy_probe_skips_a_directory_removed_under_the_cleanup_lock() {
        let dir = tempdir().unwrap();
        let path = state_dir(dir.path(), "legacy");
        fs::create_dir_all(&path).unwrap();
        let lock = cleanup_lock(&streams_dir(dir.path())).unwrap();
        lock.lock().unwrap();
        std::thread::scope(|scope| {
            let candidate = &path;
            scope.spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(60));
                fs::remove_dir_all(candidate).unwrap();
                drop(lock);
            });
            assert!(legacy::open_for_key(&path, "old key 1").unwrap().is_none());
        });
        assert!(!path.exists());
    }

    #[test]
    fn resume_leaves_a_removed_directory_absent() {
        let dir = tempdir().unwrap();
        let path = state_dir(dir.path(), "gone");
        let result = Db::open_existing(&path, "old key 1".into());
        assert!(result.is_err());
        assert!(!path.exists());
    }

    #[test]
    fn completed_id_only_counts_as_open_while_abort_is_pending() {
        let dir = tempdir().unwrap();
        let (db, _) = fixture_db(false, "done", dir.path());
        db.save_upload_id("uid").unwrap();
        // An ETag that a single PUT gives does not say this upload was completed (#117).
        db.save_etag("\"etag\"").unwrap();
        assert!(has_upload_id(db.db()).unwrap());
        db.save_etag("\"d41d8cd98f00b204e9800998ecf8427e-2\"")
            .unwrap();
        assert!(!has_upload_id(db.db()).unwrap());
        db.mark_abort_pending().unwrap();
        assert!(has_upload_id(db.db()).unwrap());
    }

    /// A retired upload is kept on record, so a state with one is not cleaned, until an
    /// abort takes it off; it is of its own key alone (#117).
    #[test]
    fn a_retired_upload_keeps_its_state() {
        let dir = tempdir().unwrap();
        let (db, _) = fixture_db(false, "retired", dir.path());
        db.save_upload_id("uid").unwrap();
        db.save_etag("\"d41d8cd98f00b204e9800998ecf8427e-2\"")
            .unwrap();
        assert!(!has_upload_id(db.db()).unwrap());
        assert_eq!(db.retired_uploads().unwrap(), Vec::<String>::new());
        assert_eq!(db.retire_upload().unwrap().as_deref(), Some("uid"));
        assert_eq!(db.upload_id().unwrap(), None);
        assert_eq!(db.retire_upload().unwrap(), None);
        assert!(has_upload_id(db.db()).unwrap());
        assert_eq!(db.retired_uploads().unwrap(), ["uid"]);
        assert!(!db.abort_pending().unwrap());

        // Stopped after the id was on record as retired and before it left the
        // state: it is to be aborted, never resumed.
        db.save_upload_id("uid").unwrap();
        assert!(db.abort_pending().unwrap());
        assert_eq!(db.retire_upload().unwrap().as_deref(), Some("uid"));
        assert!(!db.abort_pending().unwrap());
        assert_eq!(db.retired_uploads().unwrap(), ["uid"]);
        // Another id saved here is not.
        db.save_upload_id("uid-2").unwrap();
        assert!(!db.abort_pending().unwrap());
        db.forget_upload().unwrap();

        db.forget_retired("uid").unwrap();
        assert!(!has_upload_id(db.db()).unwrap());
        assert_eq!(db.retired_uploads().unwrap(), Vec::<String>::new());
    }

    /// A completion this client recorded is not an open upload, whatever its `ETag`
    /// and whatever is left of its parts; it is of that upload id alone, and a
    /// pending abort still makes the upload one to abort (#117).
    #[test]
    fn a_recorded_completion_is_of_its_upload_alone() {
        let dir = tempdir().unwrap();
        let (db, _) = fixture_db(false, "completed", dir.path());
        db.save_upload_id("uid").unwrap();
        db.create_part(1, 0, 4, None).unwrap();
        assert!(has_upload_id(db.db()).unwrap());
        db.save_completion("uid", "\"plain\"").unwrap();
        assert!(!has_upload_id(db.db()).unwrap());
        assert!(!db.may_be_open().unwrap());
        db.mark_abort_pending().unwrap();
        assert!(has_upload_id(db.db()).unwrap());
        db.forget_upload().unwrap();
        assert!(!has_upload_id(db.db()).unwrap());

        db.save_completion("uid", "\"plain\"").unwrap();
        db.save_upload_id("uid-2").unwrap();
        assert!(
            has_upload_id(db.db()).unwrap(),
            "a completion of another upload"
        );
        db.save_upload_id("uid").unwrap();
        db.db_parts().unwrap().clear().unwrap();
        db.save_etag("\"plain\"").unwrap();
        assert!(!has_upload_id(db.db()).unwrap());
        db.forget_upload().unwrap();
        db.save_upload_id("uid").unwrap();
        db.save_etag("\"plain\"").unwrap();
        assert!(has_upload_id(db.db()).unwrap(), "forgotten with its upload");
    }

    /// Telling whether an upload may be open writes nothing: a state of an earlier
    /// release is not given the tree of completions (#117).
    #[test]
    fn a_listing_adds_no_tree_to_a_state() {
        let dir = tempdir().unwrap();
        let (db, _) = fixture_db(false, "listed", dir.path());
        db.save_upload_id("uid").unwrap();
        db.save_etag("\"plain\"").unwrap();
        assert!(has_upload_id(db.db()).unwrap());
        assert!(
            !db.db()
                .tree_names()
                .iter()
                .any(|name| name == crate::stream::db::DB_COMPLETED.as_bytes())
        );
    }

    /// An upload to abort is listed as broken, with what aborts it, never as one to
    /// resume, and the state is kept: one replaced by a single PUT (its abort pending)
    /// and one retired; a retirement stopped half way counts as both only once
    /// (#120).
    #[test]
    fn an_upload_to_abort_is_listed_with_what_aborts_it() {
        for case in ["replaced", "retired", "half-retired"] {
            let dir = tempdir().unwrap();
            let (db, id) = fixture_db(false, case, dir.path());
            write_metadata(
                dir.path(),
                &StreamMetadata {
                    version: 1,
                    id: id.clone(),
                    host: "s3".into(),
                    bucket: "bucket".into(),
                    key: "key".into(),
                    source_path: dir.path().join("source"),
                    checksum: case.into(),
                    file_size: 11,
                    file_mtime: 1,
                    part_size: 5,
                    db_key: db.state_key().to_string(),
                    created_at: now_secs(),
                    updated_at: Some(now_secs()),
                    pipe: false,
                    compress: false,
                    encrypt: false,
                    mode: StreamMode::FileMultipart,
                },
            )
            .unwrap();
            db.save_upload_id("uid").unwrap();
            db.create_part(1, 0, 5, None).unwrap();
            match case {
                "replaced" => {
                    db.save_etag("\"stored\"").unwrap();
                    db.mark_abort_pending().unwrap();
                }
                "retired" => {
                    db.retire_upload().unwrap();
                    db.save_etag("\"stored\"").unwrap();
                }
                _ => {
                    db.retire_upload().unwrap();
                    db.save_upload_id("uid").unwrap();
                }
            }
            let path = db.path().to_owned();
            drop(db);
            wait_for_state_lock(&path);
            let entries = scan_streams(dir.path()).unwrap();
            let [entry] = entries.as_slice() else {
                panic!("{case}: {entries:?}");
            };
            assert_eq!(entry.status, StreamStatus::Broken, "{case}");
            let reason = entry.error.as_deref().unwrap_or_default();
            let why = if case == "replaced" {
                "replaced"
            } else {
                "retired"
            };
            assert!(
                reason.contains(&format!(
                    "{why} upload to abort, never to resume: `s3m rm s3/bucket/key --abort uid`"
                )),
                "{case}: {reason}"
            );
            assert_eq!(reason.matches("--abort uid").count(), 1, "{case}: {reason}");
            wait_for_state_lock(&path);
            let summary = clean_streams(dir.path()).unwrap();
            assert_eq!(summary.kept, vec![id], "{case}");
        }
    }

    /// Listing the states writes nothing to them: a state with the default tree
    /// alone (a single PUT of 0.24.0) is given no part tree, no tree of completions
    /// and no tree of retired uploads (#121).
    #[test]
    fn a_listing_leaves_a_single_put_state_as_it_is() {
        let dir = tempdir().unwrap();
        let path = state_dir(dir.path(), "single");
        fs::create_dir_all(&path).unwrap();
        let key = format!("{} key 1", &test_s3().hash()[..8]);
        {
            let db = crate::stream::db::open_state(&path).unwrap();
            db.insert(key.as_bytes(), "uid".as_bytes()).unwrap();
            db.insert(format!("etag {key}").as_bytes(), "\"plain\"".as_bytes())
                .unwrap();
            db.flush().unwrap();
        }
        wait_for_state_lock(&path);
        let trees = |path: &Path| {
            let db = crate::stream::db::open_state(path).unwrap();
            let mut names = db.tree_names();
            names.sort();
            names
        };
        let before = trees(&path);
        wait_for_state_lock(&path);
        let entries = scan_streams(dir.path()).unwrap();
        assert_eq!(entries.len(), 1);
        wait_for_state_lock(&path);
        assert_eq!(trees(&path), before);
    }

    mod legacy_tests;

    fn legacy_db(id: &str, base: &Path) -> Db {
        let path = state_dir(base, id);
        fs::create_dir_all(&path).unwrap();
        Db::open_existing(&path, format!("{} key 1", &test_s3().hash()[..8])).unwrap()
    }

    fn fixture_db(legacy: bool, hash: &str, base: &Path) -> (Db, String) {
        let db = if legacy {
            legacy_db(hash, base)
        } else {
            Db::new(&test_s3(), "key", hash, 1, base).unwrap()
        };
        let id = db.path().file_name().unwrap().to_str().unwrap().to_owned();
        assert_eq!(id.starts_with("v2-"), !legacy);
        (db, id)
    }

    #[test]
    fn single_owner_legacy_plans_survive_a_put_to_another_destination() {
        use crate::s3::checksum::{Checksum, ChecksumAlgorithm};

        for sandbox in [false, true] {
            let dir = tempdir().unwrap();
            let db = legacy_db("file", dir.path());
            db.save_upload_id("original").unwrap();
            let algorithm = ChecksumAlgorithm::Sha256;
            db.create_part(1, 0, 7, Some(Checksum::new(algorithm.clone())))
                .unwrap();
            if sandbox {
                db.save_upload_checksum(Some(&algorithm)).unwrap();
                db.save_etag("replaced").unwrap();
                db.mark_abort_pending().unwrap();
            }
            drop(db);
            let other = Db::new(&test_s3(), "other", "file", 1, dir.path()).unwrap();
            assert!(other.db_parts().unwrap().is_empty());
            other.save_upload_id("second").unwrap();
            other.create_part(1, 0, 3, None).unwrap();
            let original = Db::new(&test_s3(), "key", "file", 1, dir.path()).unwrap();
            assert_eq!(original.path(), state_dir(dir.path(), "file"));
            assert_eq!(original.upload_id().unwrap().as_deref(), Some("original"));
            assert_eq!(original.resume_checksum(None).unwrap(), Some(algorithm));
            assert_eq!(original.get_part(1).unwrap().unwrap().get_chunk(), 7);
            assert_eq!(original.abort_pending().unwrap(), sandbox);
            assert_eq!(
                original.cached_etag().unwrap().as_deref(),
                sandbox.then_some("replaced")
            );
        }
    }

    #[test]
    fn test_scan_valid_state() {
        for legacy in [true, false] {
            let dir = tempdir().unwrap();
            let (db, id) = fixture_db(legacy, "stream-1", dir.path());
            db.save_upload_id("upload-1").unwrap();
            db.create_part(1, 0, 10, None).unwrap();
            db.db_parts().unwrap().flush().unwrap();
            write_metadata(
                dir.path(),
                &StreamMetadata {
                    version: 1,
                    id: id.clone(),
                    host: "s3".to_string(),
                    bucket: "bucket".to_string(),
                    key: "key".to_string(),
                    source_path: PathBuf::from("/tmp/source"),
                    checksum: "stream-1".to_string(),
                    file_size: 10,
                    file_mtime: 1,
                    part_size: 10,
                    db_key: db.state_key().to_string(),
                    created_at: now_secs(),
                    updated_at: Some(now_secs()),
                    pipe: false,
                    compress: false,
                    encrypt: false,
                    mode: StreamMode::FileMultipart,
                },
            )
            .unwrap();
            drop(db);
            wait_for_state_lock(&state_dir(dir.path(), &id));

            let entries = scan_streams(dir.path()).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].id, id);
            assert!(
                matches!(
                    entries[0].status,
                    StreamStatus::Active | StreamStatus::Resumable
                ),
                "{:?}",
                entries[0]
            );
            assert_eq!(entries[0].parts_total, 1);
            assert_eq!(entries[0].upload_id.as_deref(), Some("upload-1"));
        }
    }

    #[test]
    fn test_scan_locked_state_is_active_not_broken() {
        for legacy in [true, false] {
            let dir = tempdir().unwrap();
            let (db, id) = fixture_db(legacy, "locked", dir.path());
            db.save_upload_id("upload-1").unwrap();
            db.create_part(1, 0, 10, None).unwrap();
            db.db_parts().unwrap().flush().unwrap();
            write_metadata(
                dir.path(),
                &StreamMetadata {
                    version: 1,
                    id: id.clone(),
                    host: "s3".to_string(),
                    bucket: "bucket".to_string(),
                    key: "key".to_string(),
                    source_path: PathBuf::from("/tmp/source"),
                    checksum: "locked".to_string(),
                    file_size: 10,
                    file_mtime: 1,
                    part_size: 10,
                    db_key: db.state_key().to_string(),
                    created_at: now_secs(),
                    updated_at: Some(now_secs()),
                    pipe: false,
                    compress: false,
                    encrypt: false,
                    mode: StreamMode::FileMultipart,
                },
            )
            .unwrap();

            let entries = scan_streams(dir.path()).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].status, StreamStatus::Active);
            assert!(
                entries[0]
                    .error
                    .as_deref()
                    .unwrap()
                    .contains("could not acquire lock")
            );
            let cleanup = cleanup_lock(&streams_dir(dir.path())).unwrap();
            cleanup.lock().unwrap();
            let busy = scan_streams(dir.path()).unwrap();
            assert_eq!(busy[0].status, StreamStatus::Active);
        }
    }

    #[test]
    fn test_scan_malformed_state() {
        let dir = tempdir().unwrap();
        let state_dir = state_dir(dir.path(), "broken");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join(STATE_FILE), "not: [valid").unwrap();

        let entries = scan_streams(dir.path()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "broken");
        assert_eq!(entries[0].status, StreamStatus::Broken);
        assert!(entries[0].error.is_some());
        assert!(
            entries[0]
                .error
                .as_deref()
                .unwrap()
                .contains("unclosed bracket")
        );
        // stream listings show the error on one line, without a source snippet
        assert!(!entries[0].error.as_deref().unwrap().contains('\n'));
    }

    #[test]
    fn test_scan_empty_state_is_broken() {
        let dir = tempdir().unwrap();
        let state_dir = state_dir(dir.path(), "empty");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join(STATE_FILE), "").unwrap();

        let entries = scan_streams(dir.path()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].status, StreamStatus::Broken);
        assert!(entries[0].metadata.is_none());
        assert!(entries[0].error.is_some());
    }

    #[test]
    fn test_load_metadata_written_by_serde_yaml_ng() {
        // state.yml exactly as written by s3m <= 0.20.1 (serde_yaml_ng), so
        // streams saved by older versions can still be resumed
        let dir = tempdir().unwrap();
        let state_dir = state_dir(dir.path(), "stream-1");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(
            state_dir.join(STATE_FILE),
            "version: 1\nid: stream-1\nhost: s3\nbucket: bucket\nkey: 'logs/2026: Q1 #1.csv'\nsource_path: '/data/my files/ünï: yes.csv'\nchecksum: '0123'\nfile_size: 10485760\nfile_mtime: 1760000000123456789\npart_size: 5242880\ndb_key: yes\ncreated_at: 1760000000\nupdated_at: 1760000100\npipe: false\ncompress: true\nencrypt: true\nmode: FileMultipart\n",
        )
        .unwrap();

        let metadata = load_metadata(&state_dir).unwrap();

        assert_eq!(metadata.version, 1);
        assert_eq!(metadata.id, "stream-1");
        assert_eq!(metadata.host, "s3");
        assert_eq!(metadata.bucket, "bucket");
        assert_eq!(metadata.key, "logs/2026: Q1 #1.csv");
        assert_eq!(
            metadata.source_path,
            PathBuf::from("/data/my files/ünï: yes.csv")
        );
        assert_eq!(metadata.checksum, "0123");
        assert_eq!(metadata.file_size, 10_485_760);
        assert_eq!(metadata.file_mtime, 1_760_000_000_123_456_789);
        assert_eq!(metadata.part_size, 5_242_880);
        assert_eq!(metadata.db_key, "yes");
        assert_eq!(metadata.created_at, 1_760_000_000);
        assert_eq!(metadata.updated_at, Some(1_760_000_100));
        assert!(!metadata.pipe);
        assert!(metadata.compress);
        assert!(metadata.encrypt);
        assert_eq!(metadata.mode, StreamMode::FileMultipart);
    }

    #[test]
    fn test_write_metadata_round_trip() {
        let dir = tempdir().unwrap();
        let file_mtime = u128::from(u64::MAX) + 1;
        let tricky = [
            "yes",
            "no",
            "true",
            "null",
            "~",
            "0123",
            "1e3",
            "",
            " lead",
            "trail ",
            "a: b",
            "#hash",
            "- dash",
            "multi\nline",
            "tab\there",
            "'q'",
            "\"dq\"",
            "[x]",
            "{y}",
            "*a",
            "&b",
            "!t",
        ];

        for value in tricky {
            write_metadata(
                dir.path(),
                &StreamMetadata {
                    version: 1,
                    id: "stream-1".to_string(),
                    host: value.to_string(),
                    bucket: value.to_string(),
                    key: value.to_string(),
                    source_path: PathBuf::from(format!("/tmp/{value}")),
                    checksum: value.to_string(),
                    file_size: u64::MAX,
                    file_mtime,
                    part_size: 10,
                    db_key: value.to_string(),
                    created_at: 1,
                    updated_at: None,
                    pipe: true,
                    compress: false,
                    encrypt: true,
                    mode: StreamMode::FileMultipart,
                },
            )
            .unwrap();

            let metadata = load_metadata(&state_dir(dir.path(), "stream-1")).unwrap();

            assert_eq!(metadata.host, value);
            assert_eq!(metadata.bucket, value);
            assert_eq!(metadata.key, value);
            assert_eq!(metadata.source_path, PathBuf::from(format!("/tmp/{value}")));
            assert_eq!(metadata.checksum, value);
            assert_eq!(metadata.db_key, value);
            assert_eq!(metadata.file_size, u64::MAX);
            assert_eq!(metadata.file_mtime, file_mtime);
            // write_metadata fills a missing updated_at from created_at
            assert_eq!(metadata.updated_at, Some(1));
            assert!(metadata.pipe);
            assert!(!metadata.compress);
            assert!(metadata.encrypt);
        }
    }

    #[test]
    fn test_clean_removes_broken_and_keeps_resumable() {
        for legacy in [true, false] {
            let dir = tempdir().unwrap();
            let (resumable_db, id) = fixture_db(legacy, "good", dir.path());
            resumable_db.save_upload_id("upload-1").unwrap();
            resumable_db.create_part(1, 0, 10, None).unwrap();
            resumable_db.db_parts().unwrap().flush().unwrap();
            write_metadata(
                dir.path(),
                &StreamMetadata {
                    version: 1,
                    id: id.clone(),
                    host: "s3".to_string(),
                    bucket: "bucket".to_string(),
                    key: "key".to_string(),
                    source_path: PathBuf::from("/tmp/source"),
                    checksum: "good".to_string(),
                    file_size: 10,
                    file_mtime: 1,
                    part_size: 10,
                    db_key: resumable_db.state_key().to_string(),
                    created_at: now_secs(),
                    updated_at: Some(now_secs()),
                    pipe: false,
                    compress: false,
                    encrypt: false,
                    mode: StreamMode::FileMultipart,
                },
            )
            .unwrap();

            let broken_dir = state_dir(dir.path(), "broken");
            fs::create_dir_all(&broken_dir).unwrap();
            fs::write(broken_dir.join(STATE_FILE), "not: [valid").unwrap();

            let summary = clean_streams(dir.path()).unwrap();
            assert_eq!(summary.removed, vec!["broken".to_string()]);
            assert_eq!(summary.kept, std::slice::from_ref(&id));
            assert!(state_dir(dir.path(), &id).exists());
            assert!(!state_dir(dir.path(), "broken").exists());
        }
    }

    /// A single PUT of 0.24.0 (or of 0.25.0 or 0.26.0 stopped before its abort) saved
    /// its `ETag` beside the multipart upload it replaced, with or without its parts,
    /// and did not abort it: `streams clean` keeps that state, the only record of the
    /// upload (#117). A completed upload has no part left and the `ETag` of a multipart
    /// upload, and is removed.
    #[test]
    fn test_clean_keeps_an_upload_a_single_put_left_open() {
        for legacy in [true, false] {
            for (parts_left, etag, kept) in [
                (true, "\"single\"", true),
                (true, "\"d41d8cd98f00b204e9800998ecf8427e-2\"", true),
                (false, "\"single\"", true),
                (false, "\"d41d8cd98f00b204e9800998ecf8427e\"", true),
                (false, "W/\"d41d8cd98f00b204e9800998ecf8427e-2\"", false),
                (false, "\"-2\"", true),
                (false, "\"d41d8-\"", true),
                (false, "\"d41d8-2x\"", true),
                (false, "\"revision-0\"", true),
                (false, "\"abc-2\"", true),
                (false, "\"0123456789abcdef0123456789abcdeg-2\"", true),
                (false, "\"d41d8cd98f00b204e9800998ecf8427e-0\"", true),
                (false, "\"d41d8cd98f00b204e9800998ecf8427e-02\"", true),
                (false, "\"d41d8cd98f00b204e9800998ecf8427e-10001\"", true),
                (false, "\"D41D8CD98F00B204E9800998ECF8427E-10000\"", false),
            ] {
                let dir = tempdir().unwrap();
                let (db, id) = fixture_db(legacy, "replaced", dir.path());
                db.save_upload_id("upload-1").unwrap();
                if parts_left {
                    db.create_part(2, 10, 10, None).unwrap();
                }
                db.save_etag(etag).unwrap();
                db.flush().unwrap();
                drop(db);
                wait_for_state_lock(&state_dir(dir.path(), &id));

                let streams = scan_streams(dir.path()).unwrap();
                let [entry] = streams.as_slice() else {
                    panic!("{streams:?}")
                };
                assert_eq!(entry.upload_id.as_deref(), Some("upload-1"));
                let summary = clean_streams(dir.path()).unwrap();
                if kept {
                    assert_eq!(entry.status, StreamStatus::Broken, "{legacy} {etag}");
                    assert_eq!(summary.kept, std::slice::from_ref(&id));
                    assert!(state_dir(dir.path(), &id).exists());
                } else {
                    assert_eq!(summary.removed, std::slice::from_ref(&id));
                    assert!(!state_dir(dir.path(), &id).exists());
                }
            }
        }
    }

    #[test]
    fn test_touch_metadata_updates_persisted_timestamp() {
        let dir = tempdir().unwrap();
        let created_at = now_secs().saturating_sub(10);
        write_metadata(
            dir.path(),
            &StreamMetadata {
                version: 1,
                id: "stream-1".to_string(),
                host: "s3".to_string(),
                bucket: "bucket".to_string(),
                key: "key".to_string(),
                source_path: PathBuf::from("/tmp/source"),
                checksum: "stream-1".to_string(),
                file_size: 10,
                file_mtime: 1,
                part_size: 10,
                db_key: "db-key".to_string(),
                created_at,
                updated_at: Some(created_at),
                pipe: false,
                compress: false,
                encrypt: false,
                mode: StreamMode::FileMultipart,
            },
        )
        .unwrap();

        touch_metadata(&state_dir(dir.path(), "stream-1")).unwrap();
        let metadata = load_metadata(&state_dir(dir.path(), "stream-1")).unwrap();

        assert!(metadata.updated_at.unwrap() >= created_at);
    }

    #[test]
    fn test_scan_legacy_state_without_updated_at_is_not_active() {
        for legacy in [true, false] {
            let dir = tempdir().unwrap();
            let (db, id) = fixture_db(legacy, "legacy", dir.path());
            let db_key = db.state_key().to_string();
            db.save_upload_id("upload-1").unwrap();
            db.create_part(1, 0, 10, None).unwrap();
            db.flush().unwrap();
            drop(db);
            wait_for_state_lock(&state_dir(dir.path(), &id));

            let legacy_dir = state_dir(dir.path(), &id);
            fs::write(
            legacy_dir.join(STATE_FILE),
            format!(
                "version: 1\nid: {id}\nhost: s3\nbucket: bucket\nkey: key\nsource_path: /tmp/source\nchecksum: legacy\nfile_size: 10\nfile_mtime: 1\npart_size: 10\ndb_key: {db_key}\ncreated_at: 1\npipe: false\ncompress: false\nencrypt: false\nmode: FileMultipart\n"
            ),
        )
        .unwrap();

            let entries = scan_streams(dir.path()).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].id, id);
            assert!(!matches!(entries[0].status, StreamStatus::Active));
        }
    }
}
