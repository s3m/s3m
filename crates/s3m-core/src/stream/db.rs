use crate::{
    s3::{
        S3, actions,
        checksum::{Checksum, ChecksumAlgorithm},
    },
    stream::{legacy, part::Part, state},
};
use anyhow::{Result, ensure};
use rkyv::{from_bytes, rancor::Error as RkyvError, to_bytes};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    thread::sleep,
    time::Duration,
};

pub const DB_PARTS: &str = "parts";
pub const DB_UPLOADED: &str = "uploaded parts";
/// The upload id of each multipart upload this client completed, by the key it is
/// saved under: a tree of its own, which releases before 0.27.0 do not read.
pub const DB_COMPLETED: &str = "completed uploads";
/// Multipart uploads retired from a state, by upload id, each with the key of the state
/// it was saved under: uploads to abort that the server would not abort when asked.
/// They are never resumed; they stay on record until an abort succeeds (#117).
pub const DB_RETIRED: &str = "retired uploads";
/// The `ETag`s this release saved in a state of a release before 0.25.0, by state key:
/// a receipt there that is this release's own, which earlier releases do not read
/// (#115).
pub const DB_RECEIPTS: &str = "receipts";

/// In a pre-v2 state, the route (`S3::upload_host`) of the client this release took
/// it up for, by state key: the key does not tell routes whose fields run together
/// apart, and the metadata names whichever client wrote it last (#127).
pub const DB_ROUTES: &str = "routes";

#[cfg(test)]
thread_local! {
    /// Makes the next [`Db::clear_abort_pending`] of this thread fail, as a state that
    /// cannot be written would.
    pub(crate) static FAIL_NEXT_CLEAR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// How long to wait for the state lock before reporting it as held: sled can keep
/// the lock for a moment after a handle to the same state is dropped in this
/// process (a background flush still owns the file). A lock held by another s3m
/// that is uploading outlasts the wait and is still reported.
const LOCK_ATTEMPTS: u32 = 10;
const LOCK_RETRY_DELAY: Duration = Duration::from_millis(25);

pub(crate) fn is_lock_error(error: &str) -> bool {
    error.contains("could not acquire lock")
}

/// Open the sled database holding an upload's state, waiting briefly for its lock.
///
/// # Errors
///
/// Will return `Err` if the database can not be opened, or if its lock is still
/// held after a short wait
pub(crate) fn open_state(path: &Path) -> sled::Result<sled::Db> {
    wait_for_sled(|| {
        let _opening = lock_for_open(path)?;
        open_database(path)
    })
}

/// Listings wait briefly for cleanup, but try sled only once.
pub(crate) fn open_state_once(path: &Path) -> sled::Result<Option<sled::Db>> {
    if !path.try_exists()? {
        return Ok(None);
    }
    let _opening = lock_for_open(path)?;
    // Cleanup could have unlinked the directory while we waited for the lock.
    path.try_exists()?.then(|| open_database(path)).transpose()
}

fn open_existing_state(path: &Path) -> sled::Result<Option<sled::Db>> {
    wait_for_sled(|| open_state_once(path))
}

pub(super) fn wait_for_sled<T>(open: impl Fn() -> sled::Result<T>) -> sled::Result<T> {
    retry_sled_lock(LOCK_ATTEMPTS, LOCK_RETRY_DELAY, open)
}

fn retry_sled_lock<T>(
    attempts: u32,
    delay: Duration,
    open: impl Fn() -> sled::Result<T>,
) -> sled::Result<T> {
    let mut attempt = 1;
    loop {
        match open() {
            Err(error) if attempt < attempts && is_lock_error(&error.to_string()) => {
                attempt += 1;
                sleep(delay);
            }
            result => return result,
        }
    }
}

pub(super) fn is_busy(error: &sled::Error) -> bool {
    matches!(error, sled::Error::Io(e) if e.kind() == io::ErrorKind::WouldBlock)
        || is_lock_error(&error.to_string())
}

/// Outside the directory being removed so Windows can delete every file in it.
pub(super) fn cleanup_lock(streams: &Path) -> io::Result<File> {
    File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(streams.join(".clean.lock"))
}

const CLEANING: &str = "stream cleanup in progress";

fn lock_for_open(path: &Path) -> io::Result<Option<File>> {
    let Some(streams) = path.parent().filter(|p| p.ends_with("streams")) else {
        return Ok(None);
    };
    fs::create_dir_all(streams)?;
    let lock = cleanup_lock(streams)?;
    // Cleanup holds this lock only from its final inspection through unlink.
    // Release our shared lock after each sled open attempt.
    for attempt in 1..=LOCK_ATTEMPTS {
        match lock.try_lock_shared() {
            Ok(()) => return Ok(Some(lock)),
            Err(fs::TryLockError::Error(error)) => return Err(error),
            Err(fs::TryLockError::WouldBlock) if attempt == LOCK_ATTEMPTS => break,
            Err(fs::TryLockError::WouldBlock) => sleep(LOCK_RETRY_DELAY),
        }
    }
    Err(io::Error::new(io::ErrorKind::WouldBlock, CLEANING))
}

/// What the v2 state `storage` of a file takes from the pre-v2 state of the file,
/// if there is one, when it is opened: see [`forget_imported_etag`] and
/// [`take_retired`].
fn take_from_pre_v2(
    storage: &sled::Db,
    state_key: &str,
    old_dir: &Path,
    old_key: &str,
    s3: &S3,
) -> Result<()> {
    // Waited for as long as for an upload of its own key, also when another s3m holds
    // it for another key (which `open_for_key` does not wait for): every put of the
    // file opens it for a moment.
    let opened = match legacy::open_for_key(old_dir, old_key) {
        Ok(None) => open_existing_state(old_dir).map_err(anyhow::Error::from),
        opened => opened,
    };
    let legacy = match opened {
        Ok(Some(legacy)) => legacy,
        // No pre-v2 state of the file.
        Ok(None) => return Ok(()),
        // Another s3m holds it still: what it has cannot be told now, and the upload
        // goes on without it. An `ETag` that may be a copy of it is not taken; its
        // retired uploads go with a later open.
        Err(error) if is_lock_error(&error.to_string()) => {
            log::debug!("{}: {error}", old_dir.display());
            return forget_imported_etag(storage, state_key, None, old_key);
        }
        Err(error) => return Err(error),
    };
    forget_imported_etag(storage, state_key, Some(&legacy), old_key)?;
    take_retired(storage, state_key, &legacy, old_key, s3)
}

/// 0.25.0 and 0.26.0 copied the `ETag` of a pre-v2 state into the v2 state of the
/// file, which this release cannot tell from one of its own upload: an `ETag` that
/// 0.24.0 saved for bytes other than the ones the state names (the file changed as it
/// was read) would skip the file for good (#118). A v2 `ETag` that is not this
/// release's receipt, and is the one the pre-v2 state of the file has for the key, is
/// such a copy: it is forgotten, and the file is uploaded again, once; so is one that
/// cannot be compared (`legacy` is `None`: the pre-v2 state is busy). A multipart
/// upload that may be open beside it was replaced by the single PUT that saved it (a
/// run stopped before its abort): it is marked to be aborted first, never resumed. One
/// that is not (the completed upload the `ETag` is of) goes with it, so that the next
/// upload starts anew instead of resuming an upload that is done.
fn forget_imported_etag(
    storage: &sled::Db,
    state_key: &str,
    legacy: Option<&sled::Db>,
    old_key: &str,
) -> Result<()> {
    let record = format!("etag {state_key}");
    let Some(etag) = storage.get(&record)? else {
        return Ok(());
    };
    if legacy::receipt_is(storage, state_key, &etag)? {
        return Ok(());
    }
    // One copied from this release's own receipt there is of an upload it made.
    let copied = match legacy {
        Some(legacy) => {
            legacy.get(format!("etag {old_key}"))? == Some(etag.clone())
                && !legacy::receipt_is(legacy, old_key, &etag)?
        }
        None => true,
    };
    if copied {
        if legacy::may_be_open(storage, state_key)? {
            storage.insert(format!("abort {state_key}"), &b"1"[..])?;
        } else {
            if let Some(completed) = legacy::existing_tree(storage, DB_COMPLETED)? {
                completed.remove(state_key)?;
            }
            storage.remove(format!("checksum {state_key}"))?;
            storage.remove(state_key)?;
        }
        storage.flush()?;
        storage.remove(&record)?;
        storage.flush()?;
    }
    Ok(())
}

/// The uploads retired from the pre-v2 state of the file for the route of `s3` (#127)
/// go to its v2 state, which is the one opened from then on: there they are asked about
/// again (#128). They are on record in the v2 state before they leave the pre-v2 one,
/// with the id a retirement stopped half way left saved there: that one is never
/// resumed.
fn take_retired(
    storage: &sled::Db,
    state_key: &str,
    legacy: &sled::Db,
    old_key: &str,
    s3: &S3,
) -> Result<()> {
    if !legacy::route_is_of(legacy, old_key, s3)? {
        return Ok(());
    }
    let Some(retired) = legacy::existing_tree(legacy, DB_RETIRED)? else {
        return Ok(());
    };
    let mut ids = Vec::new();
    for entry in &retired {
        let (id, key) = entry?;
        if key == old_key.as_bytes() {
            ids.push(id);
        }
    }
    if ids.is_empty() {
        return Ok(());
    }
    let taken = storage.open_tree(DB_RETIRED)?;
    for id in &ids {
        taken.insert(id, state_key.as_bytes())?;
    }
    storage.flush()?;
    let saved = legacy.get(old_key)?;
    for id in &ids {
        if saved.as_ref() == Some(id) {
            legacy.remove(old_key)?;
        }
        retired.remove(id)?;
    }
    legacy.flush()?;
    Ok(())
}

fn open_database(path: &Path) -> sled::Result<sled::Db> {
    sled::Config::new()
        .path(path)
        .use_compression(false)
        .mode(sled::Mode::LowSpace)
        .open()
}

#[derive(Debug, Clone)]
pub struct Db {
    storage: sled::Db,
    key: String,
    state_dir: PathBuf,
    /// Held by a single PUT from the mark of the upload it replaces to what comes of
    /// it, so that one PUT never takes back the mark of another (#115).
    replacing: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl Db {
    /// Resolve a physical directory name. For a handle opened by [`Db::new`],
    /// [`Db::path`] gives the selected directory, including legacy state.
    #[must_use]
    pub fn state_dir(path: &Path, id: &str) -> PathBuf {
        state::state_dir(path, id)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not create the db
    pub fn new(s3: &S3, key: &str, checksum: &str, mtime: u128, path: &Path) -> Result<Self> {
        let state_key = format!("{} {key} {mtime}", s3.upload_host());
        let state_dir = Self::destination_dir(path, checksum, &state_key);
        // The client's own state, unless it holds nothing: one left by an upload that
        // stopped before it saved anything does not hide an upload saved in another
        // state of the file, which is looked for again (#123). Nothing is taken into it
        // from the pre-v2 state before then, which would make it hold something.
        let old_dir = Self::state_dir(path, checksum);
        let host: String = s3.hash().chars().take(8).collect();
        let old_key = format!("{host} {key} {mtime}");
        if let Some(storage) = open_existing_state(&state_dir)?
            && !legacy::holds_nothing(&storage)?
        {
            // A client without a bucket never had a pre-v2 state of its own.
            if s3.bucket().is_some() {
                take_from_pre_v2(&storage, &state_key, &old_dir, &old_key, s3)?;
            }
            return Ok(Self {
                storage,
                key: state_key,
                state_dir,
                replacing: std::sync::Arc::default(),
            });
        }
        if let Some(previous) = s3.previous_upload_host()
            && let previous_key = format!("{previous} {key} {mtime}")
            && previous_key != state_key
        {
            let previous_dir = Self::destination_dir(path, checksum, &previous_key);
            // Like the client's own, unless it holds nothing (#123).
            if let Some(storage) = open_existing_state(&previous_dir)?
                && !legacy::holds_nothing(&storage)?
            {
                take_from_pre_v2(&storage, &previous_key, &old_dir, &old_key, s3)?;
                return Ok(Self {
                    storage,
                    key: previous_key,
                    state_dir: previous_dir,
                    replacing: std::sync::Arc::default(),
                });
            }
        }

        // A client without a bucket never had a pre-v2 state of its own that
        // the key can tell from another's (see `legacy::may_have_started`):
        // it does not look.
        let legacy = if s3.bucket().is_some() {
            legacy::open_for_key(&old_dir, &old_key)?
        } else {
            None
        };
        if let Some(storage) = legacy {
            let metadata = state::load_metadata(&old_dir).ok();
            let owners = legacy::unfinished_owners(&storage, metadata.as_ref())?;
            if owners.contains(&old_key) {
                // Not by a client the key cannot tell from the one that
                // started it (#115): the upload is kept as it is, and this
                // one starts on its own, whoever else shares the state.
                if legacy::may_have_started(metadata.as_ref(), &old_key, s3) {
                    ensure!(
                        owners.len() == 1,
                        "{}: {}",
                        old_dir.display(),
                        legacy::SHARED
                    );
                    legacy::claim_route(&storage, &old_key, s3)?;
                    return Ok(Self {
                        storage,
                        key: old_key,
                        state_dir: old_dir,
                        replacing: std::sync::Arc::default(),
                    });
                }
            }
            // One this release completed, stored a single PUT in, or retired an upload
            // of, for the client its metadata names, is taken up again: its `ETag` is
            // this release's own receipt, and a retired upload in it is asked about
            // again (#115, #117), as long as it was taken up for this route (#127).
            // So is one where an earlier release stored the object beside an upload
            // that may still be open, which is aborted (#119).
            if legacy::started_by(metadata.as_ref(), &old_key, s3)
                && ((legacy::route_is_of(&storage, &old_key, s3)?
                    && (legacy::receipt_is_its_own(&storage, &old_key)?
                        || legacy::has_retired(&storage, &old_key)?))
                    || (legacy::is_complete(&storage, &old_key)?
                        && legacy::may_be_open(&storage, &old_key)?))
            {
                legacy::claim_route(&storage, &old_key, s3)?;
                return Ok(Self {
                    storage,
                    key: old_key,
                    state_dir: old_dir,
                    replacing: std::sync::Arc::default(),
                });
            }
            // Any other completed key's ETag is not taken: a state of these releases is shared
            // by routes whose keys collide, and its metadata names only the last one
            // tried, so the ETag may be of another route's object, or of other bytes
            // than the ones the key names. The file is uploaded again once (#115).
        }

        Self::open(&state_dir, state_key)
    }

    fn destination_dir(base: &Path, checksum: &str, key: &str) -> PathBuf {
        let mut hash = blake3::Hasher::new();
        hash.update(checksum.as_bytes());
        hash.update(&[0]);
        hash.update(key.as_bytes());
        Self::state_dir(base, &format!("v2-{}", hash.finalize()))
    }

    fn open(path: &Path, key: String) -> Result<Self> {
        Ok(Self {
            storage: open_state(path)?,
            key,
            state_dir: path.to_owned(),
            replacing: std::sync::Arc::default(),
        })
    }

    /// # Errors
    ///
    /// Will return `Err` if can not open an existing db
    pub fn open_existing(path: &Path, key: String) -> Result<Self> {
        let storage = open_existing_state(path)?.ok_or_else(|| {
            anyhow::anyhow!(
                "stream state directory no longer exists: {}",
                path.display()
            )
        })?;
        let metadata = state::load_metadata(path).ok();
        let owners = legacy::unfinished_owners(&storage, metadata.as_ref())?;
        ensure!(owners.len() <= 1, "{}: {}", path.display(), legacy::SHARED);
        ensure!(
            owners.contains(&key)
                || (owners.is_empty()
                    && (storage.is_empty() || legacy::is_complete(&storage, &key)?)),
            "upload state belongs to another destination"
        );
        Ok(Self {
            storage,
            key,
            state_dir: path.to_path_buf(),
            replacing: std::sync::Arc::default(),
        })
    }

    /// The state of this file for the route of `s3` alone (its endpoint and bucket):
    /// unlike [`Db::new`], it never takes up the state of another route or a pre-v2
    /// one. A single PUT, which has no parts to resume, uses it when the state that
    /// [`Db::new`] gives is not its own ([`Db::is_own`]), and leaves that one as it is.
    ///
    /// # Errors
    ///
    /// Will return `Err` if the state cannot be opened or made.
    pub fn own(s3: &S3, key: &str, checksum: &str, mtime: u128, path: &Path) -> Result<Self> {
        let state_key = format!("{} {key} {mtime}", s3.upload_host());
        let state_dir = Self::destination_dir(path, checksum, &state_key);
        Self::open(&state_dir, state_key)
    }

    /// Whether the state [`Db::own`] gives is there, looked at without making it.
    ///
    /// # Errors
    ///
    /// Will return `Err` if the directory cannot be looked at.
    pub fn own_exists(
        s3: &S3,
        key: &str,
        checksum: &str,
        mtime: u128,
        path: &Path,
    ) -> Result<bool> {
        let state_key = format!("{} {key} {mtime}", s3.upload_host());
        Ok(Self::destination_dir(path, checksum, &state_key).try_exists()?)
    }

    /// Whether `s3` can tell that the upload saved here was started with it: a state
    /// of its own route, or a pre-v2 state whose metadata names this key with its
    /// bucket. Only such an upload is cleared, aborted or replaced by it (#115); any
    /// other is kept, for the host it was started with.
    #[must_use]
    pub fn is_own(&self, s3: &S3) -> bool {
        crate::stream::upload_multipart::started_here(s3, self)
    }

    /// In a pre-v2 state that is the client's own ([`Db::is_own`]), record that this
    /// release took it up for the route of `s3`, unless a route is on record already;
    /// nothing in a v2 state, whose key names it.
    pub(crate) fn claim_route(&self, s3: &S3) -> Result<()> {
        if self.pre_v2() && self.is_own(s3) {
            legacy::claim_route(&self.storage, &self.key, s3)?;
        }
        Ok(())
    }

    /// Whether what this release recorded here is of the route of `s3`: in a v2 state,
    /// its key says so ([`Db::is_own`]); in a pre-v2 state, the route it was first
    /// taken up for ([`DB_ROUTES`]) does, which another route with the same key cannot
    /// replace (#127). Only then are its retired uploads asked about.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be read.
    pub fn recorded_for(&self, s3: &S3) -> Result<bool> {
        if !self.is_own(s3) {
            return Ok(false);
        }
        if !self.pre_v2() {
            return Ok(true);
        }
        Ok(legacy::route_is_of(&self.storage, &self.key, s3)?)
    }

    /// The directory holding this upload's database and metadata.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.state_dir
    }

    #[must_use]
    pub const fn db(&self) -> &sled::Db {
        &self.storage
    }

    #[must_use]
    pub fn state_key(&self) -> &str {
        &self.key
    }

    /// The object key this state is of: the state key is the route, the key and
    /// the file's modification time, each separated by a space (the key may hold
    /// spaces, the others do not).
    #[must_use]
    pub fn saved_key(&self) -> Option<&str> {
        let (_, rest) = self.key.split_once(' ')?;
        rest.rsplit_once(' ').map(|(key, _)| key)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not query the db
    pub fn check(&self) -> Result<Option<String>> {
        let etag = &self
            .storage
            .get(format!("etag {}", self.key).as_bytes())?
            .map(|s| String::from_utf8(s.to_vec()).map(|s| format!("ETag: {s}")))
            .transpose()?;
        Ok(etag.clone())
    }

    /// The `ETag` saved by the last completed upload of this file to this key, as the
    /// server returned it (usually quoted). In a state of a release before 0.25.0, only
    /// one that this release saved there (its receipt) is: another release, on this
    /// route or on another one with the same state, may have saved any other (#115).
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not query the db
    pub fn cached_etag(&self) -> Result<Option<String>> {
        let Some(etag) = self.storage.get(format!("etag {}", self.key).as_bytes())? else {
            return Ok(None);
        };
        if self.pre_v2() && !legacy::receipt_is(&self.storage, &self.key, &etag)? {
            return Ok(None);
        }
        Ok(Some(String::from_utf8(etag.to_vec())?))
    }

    /// Forget a completed upload of this file to this key: its saved `ETag` and its
    /// multipart `upload_id`. The next upload then starts from scratch instead of
    /// reporting the cached `ETag` or resuming an upload the server already completed.
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not update the db
    pub fn forget_upload(&self) -> Result<()> {
        self.storage
            .remove(format!("etag {}", self.key).as_bytes())?;
        self.remove_multipart_records()?;
        self.flush()?;
        Ok(())
    }

    /// Record that the multipart upload saved for this file was replaced by a
    /// single-part upload but could not be aborted: it is still open on the server.
    /// The saved `ETag` is kept (the object is stored), the state doesn't count as
    /// complete (`streams clean` keeps it), and the next run retries the abort.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn mark_abort_pending(&self) -> Result<()> {
        self.storage
            .insert(format!("abort {}", self.key).as_bytes(), &b"1"[..])?;
        self.flush()?;
        Ok(())
    }

    /// Whether the multipart upload saved here may still be open on its server, beside
    /// what is done or not: see `stream::legacy::may_be_open`. With a cached `ETag`, it
    /// was replaced (an earlier release did not abort it) or its completion was
    /// stopped half way: it is to be aborted, which costs nothing if it is not open.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be read.
    pub fn may_be_open(&self) -> Result<bool> {
        Ok(super::legacy::may_be_open(&self.storage, &self.key)?)
    }

    /// Whether [`Db::mark_abort_pending`] recorded an upload that still has to be
    /// aborted.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be read.
    pub fn abort_pending(&self) -> Result<bool> {
        if self
            .storage
            .contains_key(format!("abort {}", self.key).as_bytes())?
        {
            return Ok(true);
        }
        // A retirement stopped half way ([`Db::retire_upload`]): the id saved here is
        // on record as retired, and is to be aborted all the same.
        let Some(upload_id) = self.upload_id()? else {
            return Ok(false);
        };
        if !super::legacy::has_tree(&self.storage, DB_RETIRED) {
            return Ok(false);
        }
        Ok(self
            .storage
            .open_tree(DB_RETIRED)?
            .get(upload_id.as_bytes())?
            .is_some_and(|key| key == self.key.as_bytes()))
    }

    /// Forget the saved `ETag` only, keeping the multipart upload id and parts (and a
    /// pending abort).
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn forget_etag(&self) -> Result<()> {
        self.storage
            .remove(format!("etag {}", self.key).as_bytes())?;
        self.flush()?;
        Ok(())
    }

    /// Clear the multipart upload id and parts while keeping the saved `ETag`.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn forget_multipart_upload(&self) -> Result<()> {
        self.db_parts()?.clear()?;
        self.db_uploaded()?.clear()?;
        self.remove_multipart_records()?;
        self.flush()?;
        Ok(())
    }

    fn remove_multipart_records(&self) -> Result<()> {
        self.storage.open_tree(DB_COMPLETED)?.remove(&self.key)?;
        self.storage
            .remove(format!("checksum {}", self.key).as_bytes())?;
        self.storage
            .remove(format!("abort {}", self.key).as_bytes())?;
        self.storage.remove(&self.key)?;
        Ok(())
    }

    /// # Errors
    ///
    /// Will return `Err` if can not query the db
    pub fn upload_id(&self) -> Result<Option<String>> {
        // The stored value is an S3 upload id, not a user id. A binding named
        // `uid` is what CodeQL's cleartext-logging query treats as sensitive,
        // and the operator has to see this id to abort the upload.
        let stored = self
            .storage
            .get(&self.key)?
            .map(|bytes| String::from_utf8(bytes.to_vec()))
            .transpose()?;
        Ok(stored)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not open the tree
    pub fn db_parts(&self) -> Result<sled::Tree> {
        Ok(self.storage.open_tree(DB_PARTS)?)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not open the tree
    pub fn db_uploaded(&self) -> Result<sled::Tree> {
        Ok(self.storage.open_tree(DB_UPLOADED)?)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not insert the `upload_id`
    pub fn save_upload_id(&self, uid: &str) -> Result<Option<sled::IVec>> {
        let previous = self.storage.insert(&self.key, uid)?;
        self.storage.flush()?;
        state::touch_metadata(&self.state_dir)?;
        Ok(previous)
    }

    /// Record the additional checksum algorithm the multipart upload is created with
    /// (`None`: no additional checksum), so a resume uses the same one.
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not update the db
    pub fn save_upload_checksum(&self, algorithm: Option<&ChecksumAlgorithm>) -> Result<()> {
        self.storage.insert(
            format!("checksum {}", self.key).as_bytes(),
            algorithm.map_or("", ChecksumAlgorithm::name),
        )?;
        self.storage.flush()?;
        Ok(())
    }

    /// The additional checksum algorithm recorded for the multipart upload in
    /// progress. The outer `None` means nothing was recorded (a state written by an
    /// older s3m); `Some(None)` means the upload has no additional checksum.
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not query the db, or if the record is not a known
    /// algorithm
    pub fn upload_checksum(&self) -> Result<Option<Option<ChecksumAlgorithm>>> {
        let Some(saved) = self
            .storage
            .get(format!("checksum {}", self.key).as_bytes())?
        else {
            return Ok(None);
        };
        let name = String::from_utf8(saved.to_vec())?;
        if name.is_empty() {
            return Ok(Some(None));
        }
        name.parse::<ChecksumAlgorithm>()
            .map(|algorithm| Some(Some(algorithm)))
            .map_err(|()| anyhow::anyhow!("unknown checksum algorithm in the upload state: {name}"))
    }

    /// The additional checksum algorithm to continue the upload in progress with:
    /// the one it was created with, never what a later run asks for, because the
    /// server's upload is bound to it.
    ///
    /// The record made at creation decides. A state written by an older s3m has no
    /// record: its recorded parts decide then (they were sent with that algorithm, or
    /// with none), and `requested` only when no part was recorded yet.
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not query the db
    pub fn resume_checksum(
        &self,
        requested: Option<&ChecksumAlgorithm>,
    ) -> Result<Option<ChecksumAlgorithm>> {
        if let Some(saved) = self.upload_checksum()? {
            return Ok(saved);
        }
        if self.db_parts()?.is_empty() && self.db_uploaded()?.is_empty() {
            return Ok(requested.cloned());
        }
        self.parts_checksum_algorithm()
    }

    /// The checksum algorithm of the recorded parts, pending and uploaded: what a
    /// state without [`Db::upload_checksum`] still knows. `None` unless there are
    /// parts and every one of them has a checksum of the same algorithm.
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not read the parts
    pub fn parts_checksum_algorithm(&self) -> Result<Option<ChecksumAlgorithm>> {
        let mut algorithm = None;
        for tree in [self.db_uploaded()?, self.db_parts()?] {
            for part in tree.iter().values() {
                let part = from_bytes::<Part, RkyvError>(&part?)?;
                let Some(checksum) = part.get_checksum() else {
                    return Ok(None);
                };
                match &algorithm {
                    None => algorithm = Some(checksum.algorithm),
                    Some(first) if *first != checksum.algorithm => return Ok(None),
                    Some(_) => {}
                }
            }
        }
        Ok(algorithm)
    }

    /// Record that the server completed the multipart upload saved here, and the
    /// `ETag` it gave: the upload is no longer open, whatever is left of its parts
    /// (#117). Killed between the two, it is recorded as completed without an `ETag`,
    /// never as open.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn save_completion(&self, upload_id: &str, etag: &str) -> Result<()> {
        use sled::Transactional as _;
        let completed = self.storage.open_tree(DB_COMPLETED)?;
        let records: &sled::Tree = &self.storage;
        // Both or neither: a completion is never on record without its `ETag`.
        (records, &completed)
            .transaction(|(records, completed)| {
                completed.insert(self.key.as_bytes(), upload_id.as_bytes())?;
                records.insert(format!("etag {}", self.key).as_bytes(), etag.as_bytes())?;
                Ok::<_, sled::transaction::ConflictableTransactionError<()>>(())
            })
            .map_err(|error| anyhow::anyhow!("could not record the completion: {error:?}"))?;
        // After the `ETag`: a receipt counts only where it is the `ETag` on record.
        self.save_receipt(etag)?;
        self.flush()?;
        Ok(())
    }

    /// Record `etag` as this release's receipt: in a pre-v2 state, only such an `ETag`
    /// is taken (#115); in a v2 state, it tells it from one that 0.25.0 or 0.26.0
    /// copied from a pre-v2 state (#118).
    fn save_receipt(&self, etag: &str) -> Result<()> {
        self.storage
            .open_tree(DB_RECEIPTS)?
            .insert(self.key.as_bytes(), etag.as_bytes())?;
        Ok(())
    }

    /// Whether this is a state of a release before 0.25.0 (its key does not name a
    /// route of its own).
    fn pre_v2(&self) -> bool {
        self.key
            .split_once(' ')
            .is_some_and(|(host, _)| !host.starts_with("v2-"))
    }

    /// Record that a single PUT is about to replace the multipart upload saved here: it
    /// is to be aborted ([`Db::mark_abort_pending`]), never resumed (#115). Returns
    /// whether this call set the mark, so that a PUT the server refused can take it
    /// back ([`Db::clear_abort_pending`]).
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn mark_replaced(&self) -> Result<bool> {
        self.mark_replaced_in()
    }

    /// Serialize the uploads of this state, single PUT and multipart (see
    /// [`Db::mark_replaced`]).
    pub(crate) async fn replacing(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.replacing.lock().await
    }

    fn mark_replaced_in(&self) -> Result<bool> {
        if self.storage.contains_key(&self.key)? && !self.abort_pending()? {
            self.mark_abort_pending()?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Retire the multipart upload saved here: it is to be aborted, and the server would
    /// not abort it now. Its id goes on record apart ([`DB_RETIRED`]) before it leaves
    /// this state, so it is never resumed and never forgotten, and the file can go in a
    /// new upload. Returns the id retired, if any.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn retire_upload(&self) -> Result<Option<String>> {
        let Some(upload_id) = self.upload_id()? else {
            return Ok(None);
        };
        self.storage
            .open_tree(DB_RETIRED)?
            .insert(upload_id.as_bytes(), self.key.as_bytes())?;
        self.flush()?;
        self.forget_multipart_upload()?;
        Ok(Some(upload_id))
    }

    /// The multipart uploads retired from this state ([`Db::retire_upload`]), still to
    /// be aborted.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be read.
    pub fn retired_uploads(&self) -> Result<Vec<String>> {
        if !super::legacy::has_tree(&self.storage, DB_RETIRED) {
            return Ok(Vec::new());
        }
        let mut retired = Vec::new();
        for entry in &self.storage.open_tree(DB_RETIRED)? {
            let (upload_id, key) = entry?;
            if key == self.key.as_bytes() {
                retired.push(String::from_utf8(upload_id.to_vec())?);
            }
        }
        Ok(retired)
    }

    /// Take a retired upload off record: it was aborted, or the server no longer has it.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn forget_retired(&self, upload_id: &str) -> Result<()> {
        self.storage
            .open_tree(DB_RETIRED)?
            .remove(upload_id.as_bytes())?;
        self.flush()?;
        Ok(())
    }

    /// Take back [`Db::mark_abort_pending`]: the upload is not to be aborted.
    ///
    /// # Errors
    /// Returns an error if the saved state cannot be updated.
    pub fn clear_abort_pending(&self) -> Result<()> {
        #[cfg(test)]
        if FAIL_NEXT_CLEAR.take() {
            return Err(anyhow::anyhow!("the state could not be updated"));
        }
        self.storage
            .remove(format!("abort {}", self.key).as_bytes())?;
        self.flush()?;
        Ok(())
    }

    /// # Errors
    ///
    /// Will return `Err` if can not insert the itag
    pub fn save_etag(&self, etag: &str) -> Result<Option<sled::IVec>> {
        let previous = self
            .storage
            .insert(format!("etag {}", self.key).as_bytes(), etag)?;
        self.save_receipt(etag)?;
        self.storage.flush()?;
        state::touch_metadata(&self.state_dir)?;
        Ok(previous)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not `flush`
    pub fn flush(&self) -> Result<usize> {
        let flushed = self.storage.flush()?;
        state::touch_metadata(&self.state_dir)?;
        Ok(flushed)
    }

    /// # Errors
    ///
    /// Will return `Err` if can not insert a `Part`
    pub fn create_part(
        &self,
        number: u16,
        seek: u64,
        chunk: u64,
        checksum: Option<Checksum>,
    ) -> Result<Option<sled::IVec>> {
        let part = Part::new(number, seek, chunk, checksum);
        let bytes = to_bytes::<RkyvError>(&part)?;
        let previous = self
            .db_parts()?
            .insert(number.to_be_bytes(), bytes.as_slice())?;
        state::touch_metadata(&self.state_dir)?;
        Ok(previous)
    }

    /// Record the parts to upload, `(number, seek, chunk)` each, in one atomic write:
    /// after a crash the state has all of them or none. A plan written part by part
    /// could be cut short, and an upload resumed from it would be completed without
    /// the missing parts (<https://github.com/s3m/s3m/issues/83>).
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not write the parts
    pub fn create_parts(
        &self,
        parts: impl IntoIterator<Item = (u16, u64, u64)>,
        checksum: Option<&Checksum>,
    ) -> Result<()> {
        let mut batch = sled::Batch::default();
        for (number, seek, chunk) in parts {
            let part = Part::new(number, seek, chunk, checksum.cloned());
            let bytes = to_bytes::<RkyvError>(&part)?;
            batch.insert(&number.to_be_bytes(), bytes.as_slice());
        }
        let tree = self.db_parts()?;
        tree.apply_batch(batch)?;
        tree.flush()?;
        state::touch_metadata(&self.state_dir)?;
        Ok(())
    }

    /// The byte range, `(seek, chunk)`, of every part still to upload, by part number.
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not read the parts
    pub fn pending_part_ranges(&self) -> Result<BTreeMap<u16, (u64, u64)>> {
        Self::ranges(&self.db_parts()?)
    }

    /// The byte range, `(seek, chunk)`, of every uploaded part, by part number.
    ///
    /// # Errors
    ///
    /// Will return `Err` if can not read the parts
    pub fn uploaded_part_ranges(&self) -> Result<BTreeMap<u16, (u64, u64)>> {
        Self::ranges(&self.db_uploaded()?)
    }

    fn ranges(tree: &sled::Tree) -> Result<BTreeMap<u16, (u64, u64)>> {
        tree.iter()
            .values()
            .map(|part| {
                let part = from_bytes::<Part, RkyvError>(&part?)?;
                Ok((part.get_number(), (part.get_seek(), part.get_chunk())))
            })
            .collect()
    }

    /// # Errors
    ///
    /// Will return `Err` if can not insert a `Part`
    pub fn get_part(&self, number: u16) -> Result<Option<Part>> {
        let part = &self
            .db_parts()?
            .get(number.to_be_bytes())?
            .map(|part| from_bytes::<Part, RkyvError>(&part))
            .transpose()?;
        Ok(part.clone())
    }

    /// # Errors
    ///
    /// Will return `Err` if can not create the `BTreeMap<u16, actions::Part>`
    pub fn uploaded_parts(&self) -> Result<BTreeMap<u16, actions::Part>> {
        // A part that can't be read is an error: left out, the upload would be
        // completed without it.
        self.db_uploaded()?
            .iter()
            .values()
            .map(|part| {
                let part = from_bytes::<Part, RkyvError>(&part?)?;
                Ok((
                    part.get_number(),
                    actions::Part {
                        etag: part.get_etag().to_string(),
                        number: part.get_number(),
                        checksum: part.get_checksum(),
                    },
                ))
            })
            .collect()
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
    use crate::s3::{Region, S3, credentials::Credentials};
    use anyhow::Result;
    use secrecy::SecretString;
    use std::path::PathBuf;
    use tempfile::tempdir;

    // sled can keep the lock for a moment after a handle is dropped in this process;
    // opening the same state again waits for it instead of failing.
    #[test]
    fn test_open_state_waits_for_a_lock_that_is_being_released() {
        let dir = tempdir().unwrap();
        let held = open_state(dir.path()).unwrap();
        let release = std::thread::spawn(move || {
            sleep(Duration::from_millis(50));
            drop(held);
        });

        // A budget of several seconds, so a slow machine can't run out of attempts.
        let reopened = retry_sled_lock(500, Duration::from_millis(10), || {
            open_state_once(dir.path())
        });

        release.join().unwrap();
        assert!(reopened.unwrap().is_some());
    }

    #[test]
    fn listing_reports_a_sled_lock_even_if_released_within_the_retry_window() {
        let dir = tempdir().unwrap();
        let held = open_state(dir.path()).unwrap();
        let release = std::thread::spawn(move || {
            sleep(Duration::from_millis(100));
            drop(held);
        });
        let result = open_state_once(dir.path());
        release.join().unwrap();
        assert!(is_lock_error(&result.unwrap_err().to_string()));
    }

    // A lock that stays held (another s3m is uploading) is still reported.
    #[test]
    fn test_open_state_reports_a_lock_that_stays_held() {
        let dir = tempdir().unwrap();
        let held = open_state(dir.path()).unwrap();

        let error = open_state(dir.path()).unwrap_err().to_string();
        assert!(is_lock_error(&error), "{error}");
        let error = open_state_once(dir.path()).unwrap_err().to_string();
        assert!(is_lock_error(&error), "{error}");
        drop(held);
    }

    // #77 review: the parts of an older state name an algorithm only when all of them
    // agree. A part without a checksum, or with another algorithm, means there is no
    // single algorithm to continue with.
    #[test]
    fn test_parts_checksum_algorithm_needs_every_part_to_agree() {
        let checksum = |algorithm| Some(Checksum::new(algorithm));
        let dir = tempdir().unwrap();
        let db = Db::new(&test_s3(), "key", "checksum", 1, dir.path()).unwrap();
        assert_eq!(db.parts_checksum_algorithm().unwrap(), None);

        db.create_part(1, 0, 5, checksum(ChecksumAlgorithm::Sha256))
            .unwrap();
        db.create_part(2, 5, 5, checksum(ChecksumAlgorithm::Sha256))
            .unwrap();
        assert_eq!(
            db.parts_checksum_algorithm().unwrap(),
            Some(ChecksumAlgorithm::Sha256)
        );

        db.create_part(3, 10, 5, None).unwrap();
        assert_eq!(db.parts_checksum_algorithm().unwrap(), None);

        db.db_parts().unwrap().clear().unwrap();
        db.create_part(1, 0, 5, checksum(ChecksumAlgorithm::Sha256))
            .unwrap();
        db.create_part(2, 5, 5, checksum(ChecksumAlgorithm::Crc32c))
            .unwrap();
        assert_eq!(db.parts_checksum_algorithm().unwrap(), None);
    }

    // <https://github.com/s3m/s3m/issues/83>: the plan is written in one batch, with
    // its checksum algorithm, and the ranges of pending and uploaded parts read back
    // by part number.
    #[test]
    fn test_create_parts_and_part_ranges() {
        let dir = tempdir().unwrap();
        let db = Db::new(&test_s3(), "key", "checksum", 1, dir.path()).unwrap();
        assert!(db.pending_part_ranges().unwrap().is_empty());

        let checksum = Checksum::new(ChecksumAlgorithm::Crc32c);
        db.create_parts([(1, 0, 5), (2, 5, 5), (3, 10, 1)], Some(&checksum))
            .unwrap();

        assert_eq!(db.db_parts().unwrap().len(), 3);
        assert_eq!(
            db.parts_checksum_algorithm().unwrap(),
            Some(ChecksumAlgorithm::Crc32c)
        );
        assert_eq!(
            db.pending_part_ranges().unwrap(),
            BTreeMap::from([(1, (0, 5)), (2, (5, 5)), (3, (10, 1))])
        );
        assert!(db.uploaded_part_ranges().unwrap().is_empty());

        // Part 2 uploaded: it moves to the other tree.
        let part = db
            .get_part(2)
            .unwrap()
            .unwrap()
            .set_etag("\"e\"".to_string());
        db.db_uploaded()
            .unwrap()
            .insert(
                2_u16.to_be_bytes(),
                to_bytes::<RkyvError>(&part).unwrap().as_slice(),
            )
            .unwrap();
        db.db_parts().unwrap().remove(2_u16.to_be_bytes()).unwrap();
        assert_eq!(
            db.pending_part_ranges().unwrap(),
            BTreeMap::from([(1, (0, 5)), (3, (10, 1))])
        );
        assert_eq!(
            db.uploaded_part_ranges().unwrap(),
            BTreeMap::from([(2, (5, 5))])
        );
        assert_eq!(
            db.uploaded_parts().unwrap().keys().collect::<Vec<_>>(),
            [&2]
        );
    }

    #[test]
    fn test_create_parts_publishes_the_whole_plan_at_once() {
        let dir = tempdir().unwrap();
        let db = Db::new(&test_s3(), "key", "checksum", 1, dir.path()).unwrap();
        let parts = [(1, 0, 5), (2, 5, 3)]
            .into_iter()
            .inspect(|(number, _, _)| {
                if *number == 2 {
                    let visible = db.pending_part_ranges().unwrap();
                    assert!(
                        visible.is_empty(),
                        "a partial part plan was visible before yielding part two: {visible:?}"
                    );
                }
            });

        db.create_parts(parts, None).unwrap();

        assert_eq!(
            db.pending_part_ranges().unwrap(),
            BTreeMap::from([(1, (0, 5)), (2, (5, 3))])
        );
    }

    // #83: an uploaded part that can't be decoded is an error for both readers, never a
    // part left out of the completion.
    #[test]
    fn test_uploaded_parts_reports_a_part_it_cannot_read() {
        let dir = tempdir().unwrap();
        let db = Db::new(&test_s3(), "key", "checksum", 1, dir.path()).unwrap();
        db.db_uploaded()
            .unwrap()
            .insert(1_u16.to_be_bytes(), &b"not a part"[..])
            .unwrap();

        assert!(db.uploaded_parts().is_err());
        assert!(db.uploaded_part_ranges().is_err());
    }

    // <https://github.com/s3m/s3m/issues/77>: the algorithm of the upload in progress
    // is recorded with it, and forgotten with it.
    #[test]
    fn test_upload_checksum_is_saved_and_forgotten() {
        let dir = tempdir().unwrap();
        let db = Db::new(&test_s3(), "key", "checksum", 1, dir.path()).unwrap();
        assert_eq!(db.upload_checksum().unwrap(), None);

        db.save_upload_checksum(None).unwrap();
        assert_eq!(db.upload_checksum().unwrap(), Some(None));

        for algorithm in [
            ChecksumAlgorithm::Crc32,
            ChecksumAlgorithm::Crc32c,
            ChecksumAlgorithm::Sha1,
            ChecksumAlgorithm::Sha256,
        ] {
            db.save_upload_checksum(Some(&algorithm)).unwrap();
            assert_eq!(db.upload_checksum().unwrap(), Some(Some(algorithm)));
        }

        db.forget_upload().unwrap();
        assert_eq!(db.upload_checksum().unwrap(), None);
    }

    /// A v2 state under the earlier spelling of the route (the endpoint as configured,
    /// trailing slash included) takes from the pre-v2 state of the file too: an `ETag`
    /// that 0.25.0 or 0.26.0 copied there is forgotten (#118).
    #[test]
    fn a_state_of_the_earlier_spelling_forgets_a_copied_etag() -> Result<()> {
        let s3 = S3::new(
            &Credentials::new("AKIA", &SecretString::new("secret".into())),
            &Region::custom("us-east-1", "http://127.0.0.1:9000/"),
            Some("bucket".to_string()),
            false,
        );
        let previous = s3
            .previous_upload_host()
            .ok_or_else(|| anyhow::anyhow!("none"))?;
        assert_ne!(previous, s3.upload_host());
        let dir = tempdir()?;
        let previous_key = format!("{previous} key 2");
        let previous_dir = Db::destination_dir(dir.path(), "checksum", &previous_key);
        let copy = Db::open(&previous_dir, previous_key.clone())?;
        copy.db()
            .insert(format!("etag {previous_key}"), "\"copied\"")?;
        copy.flush()?;
        drop(copy);
        let old_key = format!("{} key 2", &s3.hash()[..8]);
        let legacy = open_state(&Db::state_dir(dir.path(), "checksum"))?;
        legacy.insert(format!("etag {old_key}"), "\"copied\"")?;
        legacy.flush()?;
        drop(legacy);
        let db = Db::new(&s3, "key", "checksum", 2, dir.path())?;
        assert_eq!(db.cached_etag()?, None);
        drop(db);
        let copy = Db::open(&previous_dir, previous_key.clone())?;
        assert_eq!(copy.db().get(format!("etag {previous_key}"))?, None);
        Ok(())
    }

    /// A state under the earlier spelling of the route that holds nothing does not
    /// hide the upload saved in the pre-v2 state of the file, as the client's own
    /// does not (#123); one that holds something is the one.
    #[test]
    fn an_empty_state_of_the_earlier_spelling_does_not_hide_a_saved_upload() -> Result<()> {
        let s3 = S3::new(
            &Credentials::new("AKIA", &SecretString::new("secret".into())),
            &Region::custom("us-east-1", "http://127.0.0.1:9000/"),
            Some("bucket".to_string()),
            false,
        );
        let previous = s3
            .previous_upload_host()
            .ok_or_else(|| anyhow::anyhow!("none"))?;
        let dir = tempdir()?;
        let previous_key = format!("{previous} key 2");
        let previous_dir = Db::destination_dir(dir.path(), "checksum", &previous_key);
        drop(Db::open(&previous_dir, previous_key.clone())?);
        let old_dir = Db::state_dir(dir.path(), "checksum");
        let old_key = format!("{} key 2", &s3.hash()[..8]);
        let legacy = open_state(&old_dir)?;
        legacy.insert(&old_key, "uid-old")?;
        // An upload retired there for this route: the empty state does not take it,
        // which would make it hold something (#128).
        legacy
            .open_tree(DB_ROUTES)?
            .insert(old_key.as_bytes(), s3.upload_host().as_bytes())?;
        legacy
            .open_tree(DB_RETIRED)?
            .insert("uid-retired", old_key.as_bytes())?;
        legacy.flush()?;
        drop(legacy);
        let db = Db::new(&s3, "key", "checksum", 2, dir.path())?;
        assert_eq!(db.path(), old_dir);
        assert_eq!(db.upload_id()?.as_deref(), Some("uid-old"));
        assert_eq!(db.retired_uploads()?, ["uid-retired"]);
        drop(db);
        assert!(legacy::holds_nothing(&open_state(&previous_dir)?)?);
        let held = Db::open(&previous_dir, previous_key.clone())?;
        held.save_upload_id("uid-previous")?;
        drop(held);
        let db = Db::new(&s3, "key", "checksum", 2, dir.path())?;
        assert_eq!(db.path(), previous_dir);
        assert_eq!(db.upload_id()?.as_deref(), Some("uid-previous"));
        Ok(())
    }

    fn test_s3() -> S3 {
        S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        )
    }

    #[test]
    fn test_forget_upload_clears_etag_and_upload_id_of_this_key_only() -> Result<()> {
        let dir = tempdir()?;
        let s3 = test_s3();
        let db = Db::new(&s3, "key", "checksum", 0, dir.path())?;
        // Another key in the same state directory (same content): sled locks the directory,
        // so the second handle shares the storage, as two keys of one file do.
        let other = Db {
            storage: db.storage.clone(),
            key: format!("{} other 0", &s3.hash()[0..8]),
            state_dir: db.state_dir.clone(),
            replacing: std::sync::Arc::default(),
        };

        db.save_upload_id("uid")?;
        db.save_etag("\"abc\"")?;
        other.save_upload_id("other-uid")?;
        other.save_etag("\"def\"")?;
        assert_eq!(db.cached_etag()?, Some("\"abc\"".to_string()));

        db.forget_upload()?;

        assert_eq!(db.cached_etag()?, None);
        assert_eq!(db.check()?, None);
        assert_eq!(db.upload_id()?, None);
        assert_eq!(other.cached_etag()?, Some("\"def\"".to_string()));
        assert_eq!(other.upload_id()?, Some("other-uid".to_string()));
        Ok(())
    }

    #[test]
    fn independent_endpoints_and_buckets_can_hold_the_same_key_open() {
        let dir = tempdir().unwrap();
        let host = |endpoint, bucket: &str| {
            S3::new(
                &Credentials::new("mock-access", &SecretString::new("mock-secret".into())),
                &Region::custom("test", endpoint),
                Some(bucket.to_owned()),
                false,
            )
        };
        let original = Db::new(
            &host("http://127.0.0.1:1", "bucket"),
            "key",
            "file",
            1,
            dir.path(),
        )
        .unwrap();
        original.save_upload_id("pending-abort").unwrap();
        original.mark_abort_pending().unwrap();
        original.save_etag("single-put").unwrap();
        for destination in [
            host("http://127.0.0.1:2", "bucket"),
            host("http://127.0.0.1:1", "other"),
        ] {
            let other = Db::new(&destination, "key", "file", 1, dir.path()).unwrap();
            assert_ne!(other.path(), original.path());
            assert_eq!(other.upload_id().unwrap(), None);
            assert!(!other.abort_pending().unwrap());
            assert_eq!(other.cached_etag().unwrap(), None);
            other.save_upload_id("second").unwrap();
            other.forget_upload().unwrap();
        }
        assert!(original.abort_pending().unwrap());
        assert_eq!(
            original.upload_id().unwrap().as_deref(),
            Some("pending-abort")
        );
        assert_eq!(
            original.cached_etag().unwrap().as_deref(),
            Some("single-put")
        );
        assert!(!original.state_key().contains("mock-access"));
        assert!(!original.state_key().contains("mock-secret"));
    }

    #[test]
    fn test_db() -> Result<()> {
        let dir = tempdir()?;
        let path = PathBuf::from(dir.path());
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );
        let db = Db::new(&s3, "key", "checksum", 0, &path)?;
        assert_eq!(db.db().len(), 0);
        assert_eq!(db.db_parts()?.len(), 0);
        assert_eq!(db.db_uploaded()?.len(), 0);
        assert_eq!(db.check()?, None);
        assert_eq!(db.upload_id()?, None);
        assert_eq!(db.save_upload_id("uid")?, None);
        assert_eq!(db.upload_id()?, Some("uid".to_string()));
        assert_eq!(db.save_etag("etag")?, None);
        assert!(db.flush().is_ok());
        assert_eq!(db.flush()?, 0);
        assert_eq!(db.check()?, Some("ETag: etag".to_string()));
        assert_eq!(db.cached_etag()?.as_deref(), Some("etag"));
        // This release's receipt, in a v2 state too (#118).
        assert!(legacy::receipt_is(db.db(), db.state_key(), b"etag")?);
        assert_eq!(db.upload_id()?, Some("uid".to_string()));
        assert_eq!(db.db().len(), 2);
        assert_eq!(db.db_parts()?.len(), 0);
        assert_eq!(db.db_uploaded()?.len(), 0);
        assert_eq!(db.create_part(1, 0, 0, None)?, None);
        assert_eq!(db.create_part(2, 0, 0, None)?, None);
        assert_eq!(db.db().len(), 2);
        assert_eq!(db.db_parts()?.len(), 2);
        assert_eq!(db.db_uploaded()?.len(), 0);
        assert_eq!(db.get_part(1)?.unwrap().get_number(), 1);
        assert_eq!(db.get_part(2)?.unwrap().get_number(), 2);
        assert_eq!(db.uploaded_parts()?.len(), 0);
        assert!(db.flush().is_ok());
        assert_eq!(db.db_parts()?.len(), 2);
        assert_eq!(db.db_uploaded()?.len(), 0);
        assert_eq!(db.uploaded_parts()?.len(), 0);
        assert_eq!(db.get_part(1)?.unwrap().get_number(), 1);
        assert_eq!(db.get_part(2)?.unwrap().get_number(), 2);
        Ok(())
    }

    #[test]
    fn test_db_parts() -> Result<()> {
        let dir = tempdir()?;
        let path = PathBuf::from(dir.path());
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );
        let db = Db::new(&s3, "key", "checksum", 0, &path)?;
        assert_eq!(db.db_parts()?.len(), 0);
        assert_eq!(db.create_part(1, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 1);
        assert_eq!(db.create_part(2, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 2);
        assert_eq!(db.create_part(3, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 3);
        assert_eq!(db.create_part(4, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 4);
        assert_eq!(db.create_part(5, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 5);
        assert_eq!(db.create_part(6, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 6);
        assert_eq!(db.create_part(7, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 7);
        assert_eq!(db.create_part(8, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 8);
        assert_eq!(db.create_part(9, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 9);
        assert_eq!(db.create_part(10, 0, 0, None)?, None);
        assert_eq!(db.db_parts()?.len(), 10);
        assert_eq!(db.db_parts()?.iter().count(), 10);
        Ok(())
    }

    #[test]
    fn test_db_uploaded() -> Result<()> {
        let dir = tempdir()?;
        let path = PathBuf::from(dir.path());
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );
        let db = Db::new(&s3, "key", "checksum", 0, &path)?;
        assert_eq!(db.db_uploaded()?.len(), 0);
        assert_eq!(
            db.db_uploaded()?
                .insert(1_i32.to_be_bytes(), "etag".as_bytes())?,
            None
        );
        assert_eq!(db.db_uploaded()?.len(), 1);
        assert_eq!(
            db.db_uploaded()?
                .insert(2_i32.to_be_bytes(), "etag".as_bytes())?,
            None
        );
        assert_eq!(db.db_uploaded()?.len(), 2);
        Ok(())
    }

    #[test]
    fn test_db_part_rkyv_roundtrip() -> Result<()> {
        let dir = tempdir()?;
        let path = PathBuf::from(dir.path());
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );
        let db = Db::new(&s3, "key", "checksum", 0, &path)?;

        // Create a part with all fields populated
        let checksum =
            crate::s3::checksum::Checksum::new(crate::s3::checksum::ChecksumAlgorithm::Sha256);
        db.create_part(1, 1024, 5_242_880, Some(checksum))?;

        // Retrieve and verify
        let part = db.get_part(1)?.unwrap();
        assert_eq!(part.get_number(), 1);
        assert_eq!(part.get_seek(), 1024);
        assert_eq!(part.get_chunk(), 5_242_880);
        assert!(part.get_checksum().is_some());
        assert_eq!(
            part.get_checksum().unwrap().algorithm,
            crate::s3::checksum::ChecksumAlgorithm::Sha256
        );
        Ok(())
    }

    #[test]
    fn test_db_part_rkyv_multiple_parts() -> Result<()> {
        let dir = tempdir()?;
        let path = PathBuf::from(dir.path());
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );
        let db = Db::new(&s3, "key", "checksum", 0, &path)?;

        // Create multiple parts with different checksums
        for i in 1..=10 {
            let checksum =
                crate::s3::checksum::Checksum::new(crate::s3::checksum::ChecksumAlgorithm::Crc32c);
            db.create_part(i, u64::from(i) * 5_242_880, 5_242_880, Some(checksum))?;
        }

        // Verify all parts
        for i in 1..=10 {
            let part = db.get_part(i)?.unwrap();
            assert_eq!(part.get_number(), i);
            assert_eq!(part.get_seek(), u64::from(i) * 5_242_880);
            assert_eq!(part.get_chunk(), 5_242_880);
        }
        Ok(())
    }

    #[test]
    fn test_db_part_rkyv_without_checksum() -> Result<()> {
        let dir = tempdir()?;
        let path = PathBuf::from(dir.path());
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );
        let db = Db::new(&s3, "key", "checksum", 0, &path)?;

        // Create part without checksum
        db.create_part(1, 0, 1024, None)?;

        let part = db.get_part(1)?.unwrap();
        assert_eq!(part.get_number(), 1);
        assert!(part.get_checksum().is_none());
        Ok(())
    }

    #[test]
    fn test_db_uploaded_parts_rkyv() -> Result<()> {
        use rkyv::{rancor::Error as RkyvError, to_bytes};

        let dir = tempdir()?;
        let path = PathBuf::from(dir.path());
        let s3 = S3::new(
            &Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ),
            &"us-west-1".parse::<Region>().unwrap(),
            Some("awsexamplebucket1".to_string()),
            false,
        );
        let db = Db::new(&s3, "key", "checksum", 0, &path)?;

        // Manually insert serialized parts into uploaded tree
        let mut checksum =
            crate::s3::checksum::Checksum::new(crate::s3::checksum::ChecksumAlgorithm::Crc32c);
        checksum.checksum = "yZRlqg==".to_string();

        let part = Part::new(1, 0, 5_242_880, Some(checksum))
            .set_etag("\"d41d8cd98f00b204e9800998ecf8427e\"".to_string());

        let bytes = to_bytes::<RkyvError>(&part)?;
        db.db_uploaded()?
            .insert(1_u16.to_be_bytes(), bytes.as_slice())?;

        // Verify uploaded_parts() can deserialize
        let uploaded = db.uploaded_parts()?;
        assert_eq!(uploaded.len(), 1);
        let action_part = uploaded.get(&1).unwrap();
        assert_eq!(action_part.number, 1);
        assert_eq!(action_part.etag, "\"d41d8cd98f00b204e9800998ecf8427e\"");
        assert!(action_part.checksum.is_some());
        Ok(())
    }

    // #86: an upload replaced by a single PUT whose abort failed is marked; the mark
    // goes with the multipart records when the abort succeeds later.
    #[test]
    fn test_abort_pending_is_marked_and_forgotten_with_the_upload() {
        let dir = tempdir().unwrap();
        let db = Db::new(&test_s3(), "key", "checksum", 1, dir.path()).unwrap();
        db.save_upload_id("UP1").unwrap();
        db.save_etag("\"single\"").unwrap();
        assert!(!db.abort_pending().unwrap());

        db.mark_abort_pending().unwrap();
        assert!(db.abort_pending().unwrap());
        assert_eq!(db.cached_etag().unwrap().as_deref(), Some("\"single\""));

        db.forget_multipart_upload().unwrap();
        assert!(!db.abort_pending().unwrap());
        assert_eq!(db.upload_id().unwrap(), None);
        assert_eq!(db.cached_etag().unwrap().as_deref(), Some("\"single\""));
    }
}
