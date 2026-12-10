use crate::{
    cli::{actions::Action, globals::GlobalArgs, progressbar::Bar},
    s3::{
        S3, actions,
        checksum::{Checksum, ChecksumAlgorithm},
        limits::MAX_OBJECT_SIZE_BYTES,
        tools,
    },
    stream::{
        FileStreamUpload, StreamAbortFailed,
        db::Db,
        state::{StreamMetadata, StreamMode, load_metadata, write_metadata},
        upload_compressed::stream_compressed,
        upload_compressed_encrypted::stream_compressed_encrypted,
        upload_default::{UploadRequest, upload},
        upload_encrypted::stream_encrypted,
        upload_multipart::{MultipartUploadRequest, UploadKept, upload_multipart},
        upload_stdin::stream_stdin,
        upload_stdin_compressed::stream_stdin_compressed,
        upload_stdin_compressed_encrypted::stream_stdin_compressed_encrypted,
        upload_stdin_encrypted::stream_stdin_encrypted,
    },
};
use anyhow::{Context, Result, anyhow};
use std::{
    collections::BTreeMap,
    fs::metadata,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

#[cfg_attr(test, derive(Clone))]
struct PutObjectRequest {
    acl: Option<String>,
    meta: Option<BTreeMap<String, String>>,
    buf_size: usize,
    file: Option<String>,
    host: String,
    key: String,
    pipe: bool,
    s3m_dir: PathBuf,
    quiet: bool,
    tmp_dir: PathBuf,
    checksum_algorithm: Option<String>,
    number: u8,
}

struct LocalFile {
    path: PathBuf,
    size: u64,
    mtime: u128,
}

/// # Errors
/// Will return an error if the action fails
pub async fn handle(s3: &S3, action: Action, globals: GlobalArgs) -> Result<()> {
    if let Action::PutObject {
        acl,
        meta,
        buf_size,
        file,
        host,
        key,
        pipe,
        s3m_dir,
        quiet,
        tmp_dir,
        checksum_algorithm,
        number,
    } = action
    {
        let has_object_lock = globals.object_lock.is_some();
        return handle_put_object(
            s3,
            PutObjectRequest {
                acl,
                meta,
                buf_size,
                file,
                host: host.clone(),
                key,
                pipe,
                s3m_dir,
                quiet,
                tmp_dir,
                checksum_algorithm,
                number,
            },
            globals,
        )
        .await
        .map_err(|mut error| {
            if let Some(abort) = error.downcast_mut::<StreamAbortFailed>() {
                abort.set_host_alias(host);
            }
            augment_object_lock_error(error, has_object_lock)
        });
    }

    Ok(())
}

/// When an upload carrying Object Lock headers is rejected with `InvalidRequest`,
/// the usual cause is a bucket that was not created with Object Lock enabled.
/// Attach an actionable hint instead of forcing a pre-flight check on every upload.
fn augment_object_lock_error(err: anyhow::Error, has_object_lock: bool) -> anyhow::Error {
    let missing_lock_config = has_object_lock
        && err
            .downcast_ref::<crate::s3::Error>()
            .is_some_and(|e| !e.is_redirect() && e.code() == Some("InvalidRequest"));

    if missing_lock_config {
        err.context(
            "the target bucket is not Object-Lock-enabled; create it with `s3m cb --object-lock`",
        )
    } else {
        err
    }
}

async fn handle_put_object(s3: &S3, request: PutObjectRequest, globals: GlobalArgs) -> Result<()> {
    let quiet = request.quiet;

    if request.pipe {
        let report = handle_pipe_upload(s3, request, globals).await?;
        print_report(&report, quiet);
        return Ok(());
    }

    let local_file = request.load_local_file()?;
    let report = handle_file_upload(s3, request, globals, local_file).await?;
    print_report(&report, quiet);

    Ok(())
}

async fn handle_pipe_upload(
    s3: &S3,
    request: PutObjectRequest,
    globals: GlobalArgs,
) -> Result<String> {
    let PutObjectRequest {
        acl,
        meta,
        key,
        quiet,
        tmp_dir,
        ..
    } = request;

    log::debug!("PIPE - streaming from stdin");

    match (globals.compress, globals.encrypt) {
        (true, true) => {
            log::info!("COMPRESS + ENCRYPT - streaming compressed and encrypted data from stdin");
            stream_stdin_compressed_encrypted(s3, &key, acl, meta, quiet, tmp_dir, globals).await
        }
        (true, false) => {
            log::info!("COMPRESS - streaming compressed data from stdin");
            stream_stdin_compressed(s3, &key, acl, meta, quiet, tmp_dir, globals).await
        }
        (false, true) => {
            log::info!("ENCRYPT - streaming encrypted data from stdin");
            stream_stdin_encrypted(s3, &key, acl, meta, quiet, tmp_dir, globals).await
        }
        (false, false) => stream_stdin(s3, &key, acl, meta, quiet, tmp_dir, globals).await,
    }
}

async fn handle_file_upload(
    s3: &S3,
    request: PutObjectRequest,
    globals: GlobalArgs,
    local_file: LocalFile,
) -> Result<String> {
    let file_path = local_file.path.as_path();

    // A compressed or encrypted upload is streamed in transformed parts and sends no
    // additional checksum. The --compress flag conflicts with --checksum already; this
    // covers a host that compresses or encrypts through its config.
    if request.checksum_algorithm.is_some() && (globals.compress || globals.encrypt) {
        return Err(anyhow!(
            "--checksum can't be used with compression or encryption: the upload is streamed \
             and sends no additional checksum. Upload without --checksum, or to a host that \
             doesn't compress or encrypt"
        ));
    }

    match (globals.compress, globals.encrypt) {
        (true, true) => {
            log::info!("COMPRESS + ENCRYPT - streaming encrypted and compressed file");
            stream_compressed_encrypted(FileStreamUpload {
                s3,
                object_key: &request.key,
                acl: request.acl,
                meta: request.meta,
                quiet: request.quiet,
                tmp_dir: request.tmp_dir,
                globals,
                file_path,
            })
            .await
        }
        (true, false) => {
            log::info!("COMPRESS - streaming compressed file");
            stream_compressed(FileStreamUpload {
                s3,
                object_key: &request.key,
                acl: request.acl,
                meta: request.meta,
                quiet: request.quiet,
                tmp_dir: request.tmp_dir,
                globals,
                file_path,
            })
            .await
        }
        (false, true) => {
            log::info!("ENCRYPT - streaming encrypted file");
            stream_encrypted(FileStreamUpload {
                s3,
                object_key: &request.key,
                acl: request.acl,
                meta: request.meta,
                quiet: request.quiet,
                tmp_dir: request.tmp_dir,
                globals,
                file_path,
            })
            .await
        }
        (false, false) => handle_standard_file_upload(s3, request, globals, local_file).await,
    }
}

async fn handle_standard_file_upload(
    s3: &S3,
    request: PutObjectRequest,
    globals: GlobalArgs,
    local_file: LocalFile,
) -> Result<String> {
    if local_file.size > MAX_OBJECT_SIZE_BYTES {
        log::error!("object size limit 5 TB");
        return Err(anyhow!("object size limit 5 TB"));
    }

    let part_size = tools::calculate_part_size(local_file.size, request.buf_size as u64)?;
    log::info!(
        "file path: {}\nfile size: {}\nlast modified time: {}\npart size: {part_size}",
        local_file.path.display(),
        local_file.size,
        local_file.mtime,
    );

    let blake3_checksum = blake3_checksum(&local_file.path, request.quiet)?;
    log::info!("blake3: {blake3_checksum}");

    let db = Db::new(
        s3,
        &request.key,
        &blake3_checksum,
        local_file.mtime,
        &request.s3m_dir,
    )
    .context("could not open upload state")?;
    let db = state_for(
        s3,
        &request,
        &local_file,
        &blake3_checksum,
        db,
        local_file.size > part_size,
    )
    .await?;

    maybe_write_stream_metadata(s3, &request, &local_file, &db, &blake3_checksum, part_size)?;

    if db.recorded_for(s3)? {
        abort_retired_uploads(s3, &request.host, &request.key, &db).await?;
    }

    // A multipart upload of this client's that may still be open beside a stored
    // object (an earlier release did not abort the upload a single PUT replaced, or a
    // completion stopped half way) is to be aborted, never forgotten (#117).
    // The object is on record as stored (`check`, whoever saved it: an `ETag` of a
    // pre-v2 state that is not this release's receipt is not taken, #115).
    if db.is_own(s3) && db.check()?.is_some() && !db.abort_pending()? && db.may_be_open()? {
        abort_presumed_open(s3, &request.host, &request.key, &db).await?;
    }

    if let Some(etag) = cached_upload_still_current(s3, &request.key, &db).await? {
        // The object is current, but the multipart upload it replaced may still be
        // open: retry its abort.
        if db.abort_pending()? {
            abort_replaced_multipart_upload(s3, &request.host, &request.key, &db).await;
        }
        return Ok(etag_report(&etag));
    }

    let requested_checksum = request.checksum_algorithm.clone();
    let additional_checksum = requested_checksum.as_deref().and_then(additional_checksum);
    log::debug!("additional checksum: {additional_checksum:#?}");

    if local_file.size > part_size {
        // The upload an earlier one replaced is aborted, never completed with what it
        // was created with (here it is the client's own: `state_for`).
        if db.abort_pending()? {
            match abort_replaced_multipart_upload(s3, &request.host, &request.key, &db).await {
                Aborted::Done => {}
                Aborted::MayChange => {
                    return Err(anyhow!(
                        "the multipart upload that an earlier upload of this file replaced \
                         could not be aborted, so no new one was started: run the upload \
                         again"
                    ));
                }
                // Refused: retired, on record apart, and the file goes in a new upload.
                Aborted::Refused => {
                    db.retire_upload()?;
                }
            }
        }
        warn_if_resume_keeps_another_checksum(&db, requested_checksum.as_deref())?;
        let upload = InParts {
            s3,
            request: &request,
            local_file: &local_file,
            checksum: &blake3_checksum,
            part_size,
            additional_checksum,
            globals,
        };
        return upload.run(db).await;
    }

    // A multipart upload saved here is replaced by this PUT: the library records that
    // it is to be aborted before the PUT is sent, and takes that back when the server
    // refuses the PUT, which stores nothing (#115).
    let etag = upload(UploadRequest {
        s3,
        key: &request.key,
        file: &local_file.path,
        file_size: local_file.size,
        file_mtime: Some(local_file.mtime),
        file_blake3: &blake3_checksum,
        sdb: &db,
        acl: request.acl,
        meta: request.meta,
        quiet: request.quiet,
        additional_checksum,
        globals,
    })
    .await;

    // Whatever came of the PUT, the upload it marked as replaced is aborted now: when
    // the PUT failed after the object may have been stored (the file changed while it
    // was read, an answer that cannot be read), the next run of the file may be in
    // another state and never find it (#122).
    if etag.is_ok() || db.abort_pending()? {
        abort_replaced_multipart_upload(s3, &request.host, &request.key, &db).await;
    }

    etag
}

/// The state an upload goes in: the one [`Db::new`] gives, unless that is not the
/// client's own (#115) and this upload does not resume it. A single PUT has no parts
/// to resume, and an upload whose abort is pending is never resumed: they go in the
/// state of the client's own route, and leave the other as it is for the host it was
/// started with.
async fn state_for(
    s3: &S3,
    request: &PutObjectRequest,
    local_file: &LocalFile,
    checksum: &str,
    db: Db,
    multipart: bool,
) -> Result<Db> {
    if db.is_own(s3) {
        return Ok(db);
    }
    if multipart && may_resume_unowned(s3, request, local_file, checksum, &db).await? {
        return Ok(db);
    }
    if multipart
        && !request.quiet
        && let Some(upload_id) = db.upload_id()?
    {
        let abort = actions::AbortMultipartUpload::new(&request.key, &upload_id)
            .command(&request.host, s3.bucket().unwrap_or_default());
        eprintln!("{}", unowned_upload_note(&upload_id, &abort, db.path()));
    }
    // Let go of it first: another client may be waiting to open it. Nothing of it
    // goes with the file, not its ETag either: what it says is of the route it was
    // started on.
    drop(db);
    Db::own(
        s3,
        &request.key,
        checksum,
        local_file.mtime,
        &request.s3m_dir,
    )
    .context("could not open upload state")
}

/// Whether a saved upload this client cannot tell is its own may be resumed: only while
/// nothing says the object was stored since it was started. Not when its abort is
/// pending, nor beside an object on record (a single PUT replaced it, #127), nor once
/// the client's own route has a state of the file (its upload may have stored the
/// object, its answer lost, #123), nor while the server has an object at the key, or
/// cannot say it has none (a local `streams clean` may have taken the rest away).
/// Completing it then would put back what it was created with.
async fn may_resume_unowned(
    s3: &S3,
    request: &PutObjectRequest,
    local_file: &LocalFile,
    checksum: &str,
    db: &Db,
) -> Result<bool> {
    if db.abort_pending()?
        || db.check()?.is_some()
        || Db::own_exists(
            s3,
            &request.key,
            checksum,
            local_file.mtime,
            &request.s3m_dir,
        )?
    {
        return Ok(false);
    }
    Ok(no_object_at(s3, &request.key).await.unwrap_or(false))
}

/// Whether the server says there is no object at `key` (a `HEAD` answered "not
/// found") or that there is one; the error, as text, when it cannot say.
/// What `put` says of an upload it keeps and does not resume. The state may be shared
/// by the uploads of other routes (a pre-v2 state): it is to be deleted only once
/// `s3m streams` names no other upload in it.
fn unowned_upload_note(upload_id: &str, abort: &str, state: &Path) -> String {
    format!(
        "note: the multipart upload {upload_id} saved in {} cannot be told to be this \
         client's, and the object may have been stored since it was started: it is kept \
         as it is, not resumed, and the file goes in a new upload. If it is not of \
         another client, abort it with `{abort}`, then delete {0} if `s3m streams` names \
         no other upload in it",
        state.display()
    )
}

pub(crate) async fn no_object_at(s3: &S3, key: &str) -> std::result::Result<bool, String> {
    match actions::HeadObject::new(key, None).request(s3).await {
        Ok(_) => Ok(false),
        Err(error) if error.is_not_found() => Ok(true),
        Err(error) => Err(error.to_string().trim().to_owned()),
    }
}

/// A file uploaded in parts.
struct InParts<'a> {
    s3: &'a S3,
    request: &'a PutObjectRequest,
    local_file: &'a LocalFile,
    checksum: &'a str,
    part_size: u64,
    additional_checksum: Option<Checksum>,
    globals: GlobalArgs,
}

impl InParts<'_> {
    /// Upload in the state `db`. A saved upload this client cannot tell is its own,
    /// and that the server does not have, is left as it is ([`UploadKept`]): the file
    /// is uploaded again in the state of the client's own route, once.
    async fn run(&self, db: Db) -> Result<String> {
        match self.attempt(&db).await {
            Err(error) if error.is::<UploadKept>() && !db.is_own(self.s3) => {
                if !self.request.quiet {
                    eprintln!(
                        "note: {error}\nThe file is uploaded in a new multipart upload; the \
                         saved one is left as it is (`s3m streams` lists it)."
                    );
                }
                drop(db);
                let own = Db::own(
                    self.s3,
                    &self.request.key,
                    self.checksum,
                    self.local_file.mtime,
                    &self.request.s3m_dir,
                )
                .context("could not open upload state")?;
                maybe_write_stream_metadata(
                    self.s3,
                    self.request,
                    self.local_file,
                    &own,
                    self.checksum,
                    self.part_size,
                )?;
                self.attempt(&own).await
            }
            result => result,
        }
        .context("multipart upload failed")
    }

    async fn attempt(&self, db: &Db) -> Result<String> {
        upload_multipart(MultipartUploadRequest {
            s3: self.s3,
            key: &self.request.key,
            file: &self.local_file.path,
            file_size: self.local_file.size,
            file_mtime: Some(self.local_file.mtime),
            chunk_size: self.part_size,
            sdb: db,
            acl: self.request.acl.clone(),
            meta: self.request.meta.clone(),
            quiet: self.request.quiet,
            additional_checksum: self.additional_checksum.clone(),
            max_requests: self.request.number,
            globals: self.globals.clone(),
        })
        .await
    }
}

/// What came of the abort of a replaced multipart upload.
enum Aborted {
    /// Aborted, gone, or nothing to abort here.
    Done,
    /// Not aborted, by an answer that may change: the next run asks again.
    MayChange,
    /// Not aborted: the server refuses.
    Refused,
}

async fn abort_replaced_multipart_upload(s3: &S3, host: &str, key: &str, db: &Db) -> Aborted {
    // Only an upload this client started is aborted (#115): another one may still be
    // open where it was started, and an answer from here says nothing of it.
    if !db.is_own(s3) {
        return Aborted::Done;
    }
    let upload_id = match db.upload_id() {
        Ok(Some(upload_id)) => upload_id,
        Ok(None) => return Aborted::Done,
        Err(error) => {
            eprintln!("warning: could not read the previous multipart upload id ({error})");
            return Aborted::MayChange;
        }
    };
    let abort = actions::AbortMultipartUpload::new(key, &upload_id);
    if let Err(error) = abort.request_if_open(s3).await {
        let outcome = if error.may_change() {
            Aborted::MayChange
        } else {
            Aborted::Refused
        };
        let command = abort.command(host, s3.bucket().unwrap_or_default());
        // The object is stored, but the multipart upload stays open. The mark keeps the
        // state from counting as complete (`streams clean` keeps it), and the next run
        // retries the abort without uploading the file again.
        let kept = match db.mark_abort_pending() {
            Ok(()) => "the next run retries the abort",
            Err(_) => "its state could not be updated",
        };
        eprintln!(
            "warning: could not abort the previous multipart upload ({error}); {kept}. Abort it with `{command}`"
        );
        return outcome;
    }
    if let Err(error) = db.forget_multipart_upload() {
        eprintln!(
            "warning: could not clear the state of aborted multipart upload {upload_id} ({error})"
        );
    }
    Aborted::Done
}

/// Abort the multipart uploads retired from this state ([`Db::retire_upload`]); each
/// one aborted, or gone, is taken off record, and one the server still refuses stays,
/// said with the command that aborts it. Nothing here stops the run.
async fn abort_retired_uploads(s3: &S3, host: &str, key: &str, db: &Db) -> Result<()> {
    for upload_id in db.retired_uploads()? {
        let abort = actions::AbortMultipartUpload::new(key, &upload_id);
        match abort.request_if_open(s3).await {
            Ok(()) => {
                // A retirement stopped half way left its id in the state too: it goes
                // first, so that it is never resumed.
                if db.upload_id()?.as_deref() == Some(upload_id.as_str()) {
                    db.forget_multipart_upload()?;
                }
                db.forget_retired(&upload_id)?;
            }
            Err(error) => {
                let command = abort.command(host, s3.bucket().unwrap_or_default());
                eprintln!(
                    "warning: could not abort multipart upload {upload_id}, retired by an \
                     earlier run ({error}); it stays on record. Abort it with `{command}`"
                );
            }
        }
    }
    Ok(())
}

/// Abort a multipart upload of the client's own that is only presumed open: a state of
/// an earlier release keeps its id beside an `ETag` that does not say it was completed
/// (#117). Aborted, or gone, it is forgotten. An answer that may change stops the
/// command, with the state as it was. A refusal does not block the upload of the file
/// for good: the upload may well be gone, so it is said, with the command that aborts
/// it, and the run goes on.
async fn abort_presumed_open(s3: &S3, host: &str, key: &str, db: &Db) -> Result<()> {
    let Some(upload_id) = db.upload_id()? else {
        return Ok(());
    };
    let abort = actions::AbortMultipartUpload::new(key, &upload_id);
    match abort.request_if_open(s3).await {
        Ok(()) => db.forget_multipart_upload(),
        Err(error) if error.may_change() => Err(anyhow!(
            "could not abort multipart upload {upload_id}, which an earlier release left \
             open ({error}): nothing was uploaded; run the upload again"
        )),
        // Refused: retired, so that it is never resumed, and kept on record until an
        // abort succeeds; the file is uploaded as usual.
        Err(error) => {
            let command = abort.command(host, s3.bucket().unwrap_or_default());
            eprintln!(
                "warning: could not abort multipart upload {upload_id}, which an earlier \
                 release may have left open ({error}); it is kept on record and the next \
                 run asks again. Abort it with `{command}`"
            );
            db.retire_upload()?;
            Ok(())
        }
    }
}

/// The local state only records that this file was once uploaded to this key. Before
/// skipping the upload, ask the server: the object may have been deleted or replaced since.
/// Only a matching `ETag` skips it. A redirect leaves the cached upload intact and
/// stops the command. A missing object, another `ETag`, or other `HEAD` errors (for
/// example write-only access) clear the cached upload so the file is uploaded again.
async fn cached_upload_still_current(s3: &S3, key: &str, db: &Db) -> Result<Option<String>> {
    let Some(cached) = db.cached_etag()? else {
        return Ok(None);
    };

    match actions::HeadObject::new(key, None).request(s3).await {
        Ok(headers) => match headers.get("etag") {
            Some(remote) if same_etag(remote, &cached) => {
                log::info!("{key} is already uploaded with ETag {cached}, skipping");
                return Ok(Some(cached));
            }
            remote => log::info!(
                "{key} changed on the server (ETag {remote:?}, uploaded {cached}), uploading again"
            ),
        },
        Err(error) if error.is_redirect() => return Err(error.into()),
        Err(error) => {
            log::info!("could not confirm the earlier upload of {key} ({error}), uploading again");
        }
    }

    // The object changed: forget its ETag. A multipart upload whose abort is still
    // pending, or that may still be open, is kept: it is the only record of it (#117).
    if db.abort_pending()? || db.may_be_open()? {
        db.forget_etag()?;
    } else {
        db.forget_upload()?;
    }
    Ok(None)
}

/// `ETag`s compare without their quotes or a weak `W/` prefix: `CompleteMultipartUpload`
/// and `HEAD` do not always quote them the same way.
fn same_etag(a: &str, b: &str) -> bool {
    fn bare(etag: &str) -> &str {
        etag.trim().trim_start_matches("W/").trim_matches('"')
    }
    let a = bare(a);
    !a.is_empty() && a == bare(b)
}

fn maybe_write_stream_metadata(
    s3: &S3,
    request: &PutObjectRequest,
    local_file: &LocalFile,
    db: &Db,
    blake3_checksum: &str,
    part_size: u64,
) -> Result<()> {
    let id = db
        .path()
        .file_name()
        .and_then(|id| id.to_str())
        .context("invalid stream state directory name")?;
    // A single PUT has no parts to resume.
    if local_file.size <= part_size {
        return Ok(());
    }
    // A pre-v2 directory (named by the file's hash) keeps the metadata it has: what
    // this client wrote there would name it as the one that started the upload,
    // which only that metadata can tell (#115). Where it does name this client, the
    // file is now where it was read from, through the host as it is named now, for
    // `streams resume`; the bucket, the key and the state key stay as they are.
    if id == blake3_checksum {
        if !db.is_own(s3) {
            return Ok(());
        }
        let mut metadata =
            load_metadata(db.path()).context("could not read stream state metadata")?;
        metadata.source_path.clone_from(&local_file.path);
        metadata.host.clone_from(&request.host);
        id.clone_into(&mut metadata.id);
        metadata.updated_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|duration| duration.as_secs());
        return write_metadata(&request.s3m_dir, &metadata)
            .context("could not write stream state metadata");
    }
    let bucket = s3.bucket().unwrap_or_default();

    let created_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or_default(|duration| duration.as_secs());

    write_metadata(
        &request.s3m_dir,
        &StreamMetadata {
            version: 1,
            id: id.to_owned(),
            host: request.host.clone(),
            bucket: bucket.to_string(),
            key: request.key.clone(),
            source_path: local_file.path.clone(),
            checksum: blake3_checksum.to_string(),
            file_size: local_file.size,
            file_mtime: local_file.mtime,
            part_size,
            db_key: db.state_key().to_string(),
            created_at,
            updated_at: Some(created_at),
            pipe: false,
            compress: false,
            encrypt: false,
            mode: StreamMode::FileMultipart,
        },
    )
    .context("could not write stream state metadata")
}

impl PutObjectRequest {
    fn load_local_file(&self) -> Result<LocalFile> {
        let file = self.file.as_ref().ok_or_else(|| {
            anyhow!(
                "Invalid state: neither pipe mode nor source file specified. \
                This indicates a validation bug in dispatch logic."
            )
        })?;

        let metadata = metadata(file).map(|m| {
            if m.is_file() {
                Ok(m)
            } else {
                Err(anyhow!(
                    "cannot read the file: {file}, verify file exist and is not a directory."
                ))
            }
        })??;

        Ok(LocalFile {
            path: PathBuf::from(file),
            size: metadata.len(),
            mtime: metadata
                .modified()
                .unwrap_or_else(|_| SystemTime::now())
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_millis())?,
        })
    }
}

/// A multipart upload in progress keeps the additional checksum it was created with:
/// the server's upload is bound to it. When this run asks for another one, say so,
/// because the checksum the user asked for is not the one the object gets.
fn warn_if_resume_keeps_another_checksum(db: &Db, requested: Option<&str>) -> Result<()> {
    let Some(requested) = requested.and_then(|name| name.parse::<ChecksumAlgorithm>().ok()) else {
        return Ok(());
    };
    if db.upload_id()?.is_none() {
        return Ok(());
    }
    let used = db.resume_checksum(Some(&requested))?;
    if used.as_ref() != Some(&requested) {
        eprintln!(
            "warning: resuming the upload in progress with the checksum it was created with ({}), not {}",
            used.as_ref().map_or("none", ChecksumAlgorithm::name),
            requested.name()
        );
    }
    Ok(())
}

/// The report of an upload that was skipped because the object is already there: only
/// its cached `ETag` is known.
fn etag_report(etag: &str) -> String {
    format!("ETag: {etag}")
}

/// Print the upload's report unless in quiet mode
fn print_report(report: &str, quiet: bool) {
    if !quiet {
        println!("{}", report.trim_end());
    }
}

/// Calculate the blake3 checksum of a file
/// # Errors
/// Will return an error if the checksum fails
pub fn blake3_checksum(file: &Path, quiet: bool) -> Result<String> {
    let pb = if quiet {
        Bar::default()
    } else {
        Bar::new_spinner()
    };

    let checksum = tools::blake3(file).context("could not calculate the checksum")?;

    if let Some(pb) = pb.progress.as_ref() {
        pb.finish_and_clear();
        println!("blake3: {checksum}");
    }

    Ok(checksum)
}

fn additional_checksum(algorithm: &str) -> Option<Checksum> {
    let Ok(algorithm) = algorithm.parse::<ChecksumAlgorithm>() else {
        log::warn!("Invalid checksum algorithm: {algorithm}. Upload will continue without it.");
        return None;
    };
    Some(Checksum::new(algorithm))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{
        augment_object_lock_error, cached_upload_still_current, same_etag, unowned_upload_note,
    };
    use crate::{
        s3::{ApiError, Credentials, Error, Region, S3},
        stream::db::Db,
    };
    use mockito::Server;
    use secrecy::SecretString;
    use tempfile::TempDir;

    /// The note names the command that aborts the upload, and says to delete the state
    /// only once no other upload is named in it: a pre-v2 state may hold the upload of
    /// another route still to be aborted (#123, #127).
    #[test]
    fn the_note_of_a_kept_upload_says_what_to_do() {
        let note = unowned_upload_note(
            "uid",
            "s3m rm s3/bucket/key --abort uid",
            std::path::Path::new("/state"),
        );
        assert!(
            note.contains("abort it with `s3m rm s3/bucket/key --abort uid`"),
            "{note}"
        );
        assert!(
            note.ends_with("then delete /state if `s3m streams` names no other upload in it"),
            "{note}"
        );
        assert!(!note.contains("  "), "{note}");
    }

    fn mock_s3(endpoint: &str) -> S3 {
        S3::new(
            &Credentials::new("AKIA", &SecretString::new("secret".into())),
            &Region::custom("us-east-1", endpoint),
            Some("bucket".to_string()),
            false,
        )
    }

    #[tokio::test]
    async fn multipart_put_rejects_a_same_size_source_rewrite_after_stat() {
        assert_rewrite_after_stat(5 * 1024 * 1024 + 1, "POST").await;
    }

    #[tokio::test]
    async fn single_part_put_rejects_a_same_size_source_rewrite_after_stat() {
        assert_rewrite_after_stat(4, "PUT").await;
    }

    async fn assert_rewrite_after_stat(size: usize, method: &str) {
        use super::{GlobalArgs, PutObjectRequest, handle_standard_file_upload};
        use std::{
            fs::File,
            io::Write as _,
            time::{Duration, UNIX_EPOCH},
        };

        const PART_SIZE: usize = 5 * 1024 * 1024;
        let mut server = Server::new_async().await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let source = dir.path().join("source.bin");
        let mut file = File::create(&source).unwrap();
        file.write_all(&vec![0; size]).unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(10))
            .unwrap();
        let request = PutObjectRequest {
            acl: None,
            meta: None,
            buf_size: PART_SIZE,
            file: Some(source.to_str().unwrap().to_owned()),
            host: "s3".into(),
            key: "key".into(),
            pipe: false,
            s3m_dir: dir.path().to_owned(),
            quiet: true,
            tmp_dir: dir.path().to_owned(),
            checksum_algorithm: None,
            number: 1,
        };
        let local_file = request.load_local_file().unwrap();
        drop(file);
        let mut replacement = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
        replacement.write_all(&vec![1; size]).unwrap();
        replacement
            .as_file()
            .set_modified(UNIX_EPOCH + Duration::from_secs(20))
            .unwrap();
        replacement.persist(&source).unwrap();

        let unexpected = server
            .mock(method, "/bucket/key")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_header("etag", "\"unexpected\"")
            .expect(0)
            .create_async()
            .await;
        let result = handle_standard_file_upload(&s3, request, GlobalArgs::new(), local_file).await;
        let error =
            result.expect_err("a same-size rewrite after stat must fail before the first PUT");

        assert!(
            format!("{error:#}").contains("modification time changed since it was read"),
            "{method} must reject a same-size rewrite after stat: {error:#}"
        );
        unexpected.assert_async().await;
    }

    /// A source of `size` bytes in `dir`, and a pre-v2 state of it that a 0.24.0 client
    /// with the same keys, without a bucket of its own, left: the upload `upload-1` with
    /// one part pending and no metadata. A client with a bucket cannot tell it is its own.
    fn unclaimed_legacy_upload(
        s3: &S3,
        dir: &TempDir,
        size: usize,
    ) -> (
        super::PutObjectRequest,
        super::LocalFile,
        std::path::PathBuf,
        String,
    ) {
        use std::{
            io::Write as _,
            time::{Duration, UNIX_EPOCH},
        };
        let source = dir.path().join("source.bin");
        let mut file = std::fs::File::create(&source).unwrap();
        file.write_all(&vec![7; size]).unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(10))
            .unwrap();
        drop(file);
        let request = super::PutObjectRequest {
            acl: None,
            meta: None,
            buf_size: 5 * 1024 * 1024,
            file: Some(source.to_str().unwrap().to_owned()),
            host: "s3".into(),
            key: "key".into(),
            pipe: false,
            s3m_dir: dir.path().to_owned(),
            quiet: true,
            tmp_dir: dir.path().to_owned(),
            checksum_algorithm: None,
            number: 1,
        };
        let local_file = request.load_local_file().unwrap();
        let checksum = super::blake3_checksum(&local_file.path, true).unwrap();
        let legacy = Db::state_dir(dir.path(), &checksum);
        std::fs::create_dir_all(&legacy).unwrap();
        let key = format!("{} key {}", &s3.hash()[..8], local_file.mtime);
        let db = Db::open_existing(&legacy, key.clone()).unwrap();
        db.save_upload_id("upload-1").unwrap();
        db.create_part(1, 0, 5 * 1024 * 1024, None).unwrap();
        db.flush().unwrap();
        (request, local_file, legacy, key)
    }

    /// The pre-v2 state still has its upload and its pending part, and no metadata
    /// names this client in it.
    fn kept(legacy: &std::path::Path, key: String) {
        assert!(!legacy.join(crate::stream::state::STATE_FILE).exists());
        let db = Db::open_existing(legacy, key).unwrap();
        assert_eq!(db.upload_id().unwrap().as_deref(), Some("upload-1"));
        assert_eq!(db.db_parts().unwrap().len(), 1);
        assert_eq!(db.cached_etag().unwrap(), None);
    }

    /// A single PUT stores the file, and neither aborts nor marks as done an upload
    /// this client cannot tell is its own (#115): it is kept for the host it was
    /// started with.
    #[tokio::test]
    async fn a_single_put_leaves_an_upload_it_cannot_tell_is_its_own() {
        let mut server = Server::new_async().await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let (request, local_file, legacy, key) = unclaimed_legacy_upload(&s3, &dir, 4);
        let put = server
            .mock("PUT", "/bucket/key")
            .with_status(200)
            .with_header("etag", "\"stored\"")
            .create_async()
            .await;
        let abort = server
            .mock("DELETE", mockito::Matcher::Any)
            .match_query(mockito::Matcher::Any)
            .expect(0)
            .create_async()
            .await;
        super::handle_standard_file_upload(&s3, request, super::GlobalArgs::new(), local_file)
            .await
            .unwrap();
        put.assert_async().await;
        abort.assert_async().await;
        kept(&legacy, key);
    }

    /// The abort that a client left pending, of an upload this client cannot tell is
    /// its own, is not retried from here, and its `ETag` is not taken as this route's
    /// (#115): the file goes again in a new upload in the client's own state.
    #[tokio::test]
    async fn a_pending_abort_of_an_upload_it_cannot_tell_is_its_own_is_not_retried() {
        let mut server = Server::new_async().await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let (request, local_file, legacy, key) =
            unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
        {
            let db = Db::open_existing(&legacy, key.clone()).unwrap();
            db.save_etag("\"stored\"").unwrap();
            db.mark_abort_pending().unwrap();
        }
        let head = server
            .mock("HEAD", "/bucket/key")
            .with_status(200)
            .with_header("etag", "\"stored\"")
            .expect(0)
            .create_async()
            .await;
        let mut expected = serve_new_upload(&mut server).await;
        expected.extend(untouched(&mut server).await);
        super::handle_standard_file_upload(&s3, request, super::GlobalArgs::new(), local_file)
            .await
            .unwrap();
        head.assert_async().await;
        for mock in expected {
            mock.assert_async().await;
        }
        let db = Db::open_existing(&legacy, key).unwrap();
        assert_eq!(db.upload_id().unwrap().as_deref(), Some("upload-1"));
        assert_eq!(db.cached_etag().unwrap().as_deref(), Some("\"stored\""));
        assert!(db.abort_pending().unwrap());
    }

    /// The multipart upload a single PUT replaces is to be aborted, never resumed with
    /// what it was created with: on record before the PUT is sent, it stays when the run
    /// is stopped on the way or when the PUT is stored and something fails after (here
    /// the file changed while it was sent). A PUT that the server refuses stored
    /// nothing, and the upload stays to be resumed (#115).
    #[tokio::test]
    async fn the_upload_a_single_put_replaces_is_to_be_aborted_once_it_is_stored() {
        for case in ["refused", "stopped", "stored", "unreadable"] {
            let mut server = Server::new_async().await;
            let s3 = mock_s3(&server.url());
            let dir = TempDir::new().unwrap();
            let (request, local_file, legacy, _) = unclaimed_legacy_upload(&s3, &dir, 4);
            std::fs::remove_dir_all(&legacy).unwrap();
            let checksum = super::blake3_checksum(&local_file.path, true).unwrap();
            {
                let db = Db::own(&s3, "key", &checksum, local_file.mtime, dir.path()).unwrap();
                db.save_upload_id("upload-1").unwrap();
                db.create_part(1, 0, 4, None).unwrap();
            }
            let source = local_file.path.clone();
            let put = server.mock("PUT", "/bucket/key").expect_at_least(1);
            let put = match case {
                "refused" => put
                    .with_status(403)
                    .with_body("<Error><Code>AccessDenied</Code><Message>no</Message></Error>"),
                // Stored, but the answer says two things.
                "unreadable" => put
                    .with_header("etag", "\"one\"")
                    .with_header("etag", "\"two\""),
                "stopped" => put.with_body_from_request(|_| {
                    std::thread::sleep(std::time::Duration::from_secs(3));
                    Vec::new()
                }),
                _ => put
                    .with_header("etag", "\"stored\"")
                    .with_body_from_request(move |_| {
                        let mut file = std::fs::OpenOptions::new()
                            .append(true)
                            .open(&source)
                            .unwrap();
                        std::io::Write::write_all(&mut file, b"!").unwrap();
                        Vec::new()
                    }),
            }
            .create_async()
            .await;
            // Stored, whatever the command says: the replaced upload is aborted now.
            let aborted = matches!(case, "stored" | "unreadable");
            let abort = server
                .mock("DELETE", "/bucket/key")
                .match_query(mockito::Matcher::UrlEncoded(
                    "uploadId".into(),
                    "upload-1".into(),
                ))
                .with_status(204)
                .expect(usize::from(aborted))
                .create_async()
                .await;
            let mtime = local_file.mtime;
            let run = super::handle_standard_file_upload(
                &s3,
                request,
                super::GlobalArgs::new(),
                local_file,
            );
            if case == "stopped" {
                let gone = tokio::time::timeout(std::time::Duration::from_millis(500), run).await;
                assert!(gone.is_err(), "the PUT was not on its way");
            } else {
                assert!(run.await.is_err(), "{case}");
            }
            put.assert_async().await;
            abort.assert_async().await;
            let db = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
            let saved = (!aborted).then_some("upload-1");
            assert_eq!(db.upload_id().unwrap().as_deref(), saved, "{case}");
            assert_eq!(db.abort_pending().unwrap(), case == "stopped", "{case}");
            assert_eq!(db.cached_etag().unwrap(), None);
        }
    }

    /// A new multipart upload `upload-2` of a 5 MiB + 1 byte file at `key`: its
    /// creation, its two parts and its completion, each expected once (or twice).
    async fn serve_new_upload(server: &mut mockito::ServerGuard) -> Vec<mockito::Mock> {
        use mockito::Matcher;
        let new = Matcher::UrlEncoded("uploadId".into(), "upload-2".into());
        vec![
            server
                .mock("POST", "/bucket/key")
                .match_query(Matcher::Regex("^uploads".into()))
                .with_body(
                    "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key>\
                     <UploadId>upload-2</UploadId></InitiateMultipartUploadResult>",
                )
                .expect(1)
                .create_async()
                .await,
            server
                .mock("PUT", "/bucket/key")
                .match_query(new.clone())
                .with_header("etag", "\"part\"")
                .expect(2)
                .create_async()
                .await,
            server
                .mock("POST", "/bucket/key")
                .match_query(new)
                .with_body(
                    "<CompleteMultipartUploadResult><Location>here</Location>\
                     <Bucket>bucket</Bucket><Key>key</Key><ETag>\"new-2\"</ETag>\
                     </CompleteMultipartUploadResult>",
                )
                .expect(1)
                .create_async()
                .await,
        ]
    }

    /// Nothing goes to `upload-1`, and nothing is aborted.
    async fn untouched(server: &mut mockito::ServerGuard) -> Vec<mockito::Mock> {
        use mockito::Matcher;
        vec![
            server
                .mock("PUT", "/bucket/key")
                .match_query(Matcher::UrlEncoded("uploadId".into(), "upload-1".into()))
                .expect(0)
                .create_async()
                .await,
            server
                .mock("DELETE", Matcher::Any)
                .match_query(Matcher::Any)
                .expect(0)
                .create_async()
                .await,
        ]
    }

    /// An upload this client cannot tell is its own, that the server says it does not
    /// have, or will not say it has, keeps its saved state (#115) and has nothing sent
    /// to it (#116); the file is uploaded in the state of the client's own route, which
    /// the next run takes.
    #[tokio::test]
    async fn an_upload_not_known_here_that_is_not_its_own_is_left_for_a_new_one() {
        for (status, code) in [
            (404, "NoSuchUpload"),
            (403, "AccessDenied"),
            (501, "NotImplemented"),
        ] {
            let mut server = Server::new_async().await;
            let s3 = mock_s3(&server.url());
            let dir = TempDir::new().unwrap();
            let (request, local_file, legacy, key) =
                unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
            // No object at the key yet: the upload may be resumed, once looked up.
            let absent = server
                .mock("HEAD", "/bucket/key")
                .with_status(404)
                .expect(1)
                .create_async()
                .await;
            let lookup = server
                .mock("GET", "/bucket/key")
                .match_query(mockito::Matcher::UrlEncoded(
                    "uploadId".into(),
                    "upload-1".into(),
                ))
                .with_status(status)
                .with_body(format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code>\
                     <Message>no</Message></Error>"
                ))
                .expect(1)
                .create_async()
                .await;
            let mut expected = serve_new_upload(&mut server).await;
            expected.extend(untouched(&mut server).await);
            let (mtime, path) = (local_file.mtime, local_file.path.clone());
            let report = super::handle_standard_file_upload(
                &s3,
                request,
                super::GlobalArgs::new(),
                local_file,
            )
            .await
            .unwrap();
            assert!(report.contains("new-2"), "{code}: {report}");
            absent.assert_async().await;
            lookup.assert_async().await;
            for mock in expected {
                mock.assert_async().await;
            }
            kept(&legacy, key);
            let checksum = super::blake3_checksum(&path, true).unwrap();
            let own = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
            assert_eq!(own.cached_etag().unwrap().as_deref(), Some("\"new-2\""));
            drop(own);
            let next = Db::new(&s3, "key", &checksum, mtime, dir.path()).unwrap();
            assert!(next.is_own(&s3));
        }
    }

    /// The client's own upload that an earlier release left open beside the object a
    /// single PUT stored (its `ETag` is not a multipart one, and its parts are there) is
    /// aborted, never forgotten (#117): here the object is current, so nothing is
    /// uploaded and the abort is all that is sent.
    #[tokio::test]
    async fn its_own_upload_left_open_beside_a_stored_object_is_aborted() {
        let mut server = Server::new_async().await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let (request, local_file, legacy, _) =
            unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
        std::fs::remove_dir_all(&legacy).unwrap();
        let checksum = super::blake3_checksum(&local_file.path, true).unwrap();
        {
            let db = Db::own(&s3, "key", &checksum, local_file.mtime, dir.path()).unwrap();
            db.save_upload_id("upload-1").unwrap();
            db.create_part(2, 5 * 1024 * 1024, 1, None).unwrap();
            db.save_etag("\"0123456789abcdef0123456789abcdef\"")
                .unwrap();
        }
        let head = server
            .mock("HEAD", "/bucket/key")
            .with_header("etag", "\"0123456789abcdef0123456789abcdef\"")
            .expect(1)
            .create_async()
            .await;
        let abort = server
            .mock("DELETE", "/bucket/key")
            .match_query(mockito::Matcher::UrlEncoded(
                "uploadId".into(),
                "upload-1".into(),
            ))
            .with_status(204)
            .expect(1)
            .create_async()
            .await;
        let mtime = local_file.mtime;
        super::handle_standard_file_upload(&s3, request, super::GlobalArgs::new(), local_file)
            .await
            .unwrap();
        head.assert_async().await;
        abort.assert_async().await;
        let db = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
        assert_eq!(db.upload_id().unwrap(), None);
        assert!(!db.abort_pending().unwrap());
    }

    /// An upload only presumed open whose abort the server refuses does not block the
    /// file for good: it is said, and the run goes on (here the object is current). An
    /// answer that may change stops the run before anything else is sent, with the
    /// state as it was (#117).
    #[tokio::test]
    async fn an_upload_presumed_open_whose_abort_is_refused_does_not_block() {
        for (status, goes_on) in [(403, true), (503, false)] {
            let mut server = Server::new_async().await;
            let s3 = mock_s3(&server.url());
            let dir = TempDir::new().unwrap();
            let (request, local_file, legacy, _) = unclaimed_legacy_upload(&s3, &dir, 4);
            std::fs::remove_dir_all(&legacy).unwrap();
            let checksum = super::blake3_checksum(&local_file.path, true).unwrap();
            let etag = "\"0123456789abcdef0123456789abcdef\"";
            {
                let db = Db::own(&s3, "key", &checksum, local_file.mtime, dir.path()).unwrap();
                db.save_upload_id("upload-1").unwrap();
                db.save_etag(etag).unwrap();
            }
            let abort = server
                .mock("DELETE", "/bucket/key")
                .match_query(mockito::Matcher::UrlEncoded(
                    "uploadId".into(),
                    "upload-1".into(),
                ))
                .with_status(status)
                .with_body("<Error><Code>Refused</Code><Message>no</Message></Error>")
                .expect_at_least(1)
                .create_async()
                .await;
            let head = server
                .mock("HEAD", "/bucket/key")
                .with_header("etag", etag)
                .expect(usize::from(goes_on))
                .create_async()
                .await;
            let mtime = local_file.mtime;
            let again = request.clone();
            let result = super::handle_standard_file_upload(
                &s3,
                request,
                super::GlobalArgs::new(),
                local_file,
            )
            .await;
            assert_eq!(result.is_ok(), goes_on, "{status}: {result:?}");
            abort.assert_async().await;
            head.assert_async().await;
            let db = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
            // Refused: retired, never to be resumed, and kept on record to be aborted.
            let (saved, retired) = if goes_on {
                (None, vec!["upload-1".to_string()])
            } else {
                (Some("upload-1"), Vec::new())
            };
            assert_eq!(db.upload_id().unwrap().as_deref(), saved, "{status}");
            assert_eq!(db.retired_uploads().unwrap(), retired, "{status}");
            assert_eq!(db.cached_etag().unwrap().as_deref(), Some(etag));
            assert!(!db.abort_pending().unwrap());
            drop(db);
            if !goes_on {
                continue;
            }

            // The next run asks again: one it aborts, or that is gone, leaves the record;
            // one still refused stays.
            for (status, stays) in [(403, true), (404, false)] {
                server.reset();
                let abort = server
                    .mock("DELETE", "/bucket/key")
                    .match_query(mockito::Matcher::UrlEncoded(
                        "uploadId".into(),
                        "upload-1".into(),
                    ))
                    .with_status(status)
                    .with_body("<Error><Code>NoSuchUpload</Code><Message>no</Message></Error>")
                    .expect(1)
                    .create_async()
                    .await;
                let _head = server
                    .mock("HEAD", "/bucket/key")
                    .with_header("etag", etag)
                    .create_async()
                    .await;
                let local_file = again.load_local_file().unwrap();
                super::handle_standard_file_upload(
                    &s3,
                    again.clone(),
                    super::GlobalArgs::new(),
                    local_file,
                )
                .await
                .unwrap();
                abort.assert_async().await;
                let db = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
                assert_eq!(db.retired_uploads().unwrap().is_empty(), !stays, "{status}");
            }
        }
    }

    /// A multipart upload whose abort is pending was replaced by another upload of
    /// the file: when the object that upload stored is gone, the file is uploaded
    /// again in a new multipart upload, never by completing the replaced one. The
    /// client's own is aborted first; one it cannot tell is its own is left as it is
    /// (#115), with its `ETag` and its pending abort, which say nothing of this route.
    #[tokio::test]
    async fn an_upload_whose_abort_is_pending_is_never_completed() {
        use mockito::Matcher;
        // A refused abort retires the upload: it is kept on record apart, to be aborted
        // by a later run, and the file goes in a new upload all the same.
        for (own, refused) in [(true, false), (true, true), (false, false)] {
            let mut server = Server::new_async().await;
            let s3 = mock_s3(&server.url());
            let dir = TempDir::new().unwrap();
            let (request, local_file, legacy, key) =
                unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
            let checksum = super::blake3_checksum(&local_file.path, true).unwrap();
            let replaced = if own {
                std::fs::remove_dir_all(&legacy).unwrap();
                let db = Db::own(&s3, "key", &checksum, local_file.mtime, dir.path()).unwrap();
                db.save_upload_id("upload-1").unwrap();
                db.create_part(1, 0, 5 * 1024 * 1024, None).unwrap();
                db
            } else {
                Db::open_existing(&legacy, key.clone()).unwrap()
            };
            replaced.save_etag("\"stored\"").unwrap();
            replaced.mark_abort_pending().unwrap();
            drop(replaced);
            let mtime = local_file.mtime;
            // Only the client's own ETag is checked: another's stays with its state.
            let head = server
                .mock("HEAD", "/bucket/key")
                .with_status(404)
                .expect(usize::from(own))
                .create_async()
                .await;
            let abort = server
                .mock("DELETE", "/bucket/key")
                .match_query(Matcher::UrlEncoded("uploadId".into(), "upload-1".into()))
                .with_status(if refused { 403 } else { 204 })
                .with_body("<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
                .expect(usize::from(own))
                .create_async()
                .await;
            let parts = server
                .mock("PUT", "/bucket/key")
                .match_query(Matcher::UrlEncoded("uploadId".into(), "upload-1".into()))
                .expect(0)
                .create_async()
                .await;
            let completion = server
                .mock("POST", "/bucket/key")
                .match_query(Matcher::UrlEncoded("uploadId".into(), "upload-1".into()))
                .expect(0)
                .create_async()
                .await;
            let expected = serve_new_upload(&mut server).await;
            let report = super::handle_standard_file_upload(
                &s3,
                request,
                super::GlobalArgs::new(),
                local_file,
            )
            .await
            .unwrap();
            assert!(report.contains("new-2"), "own={own}: {report}");
            for mock in [head, abort, parts, completion].into_iter().chain(expected) {
                mock.assert_async().await;
            }
            if !own {
                let db = Db::open_existing(&legacy, key).unwrap();
                assert_eq!(db.upload_id().unwrap().as_deref(), Some("upload-1"));
                assert_eq!(db.cached_etag().unwrap().as_deref(), Some("\"stored\""));
                assert!(db.abort_pending().unwrap());
            } else if refused {
                let db = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
                assert_eq!(db.retired_uploads().unwrap(), ["upload-1"]);
                assert!(!db.abort_pending().unwrap());
            }
        }
    }

    /// A retirement stopped half way leaves the retired id in the state as well: once
    /// the next run aborts it, it goes from both, and is never resumed; the file goes in
    /// a new upload (#117).
    #[tokio::test]
    async fn an_upload_aborted_after_a_retirement_stopped_half_way_is_not_resumed() {
        use mockito::Matcher;
        let mut server = Server::new_async().await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let (request, local_file, legacy, _) =
            unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
        std::fs::remove_dir_all(&legacy).unwrap();
        let checksum = super::blake3_checksum(&local_file.path, true).unwrap();
        let mtime = local_file.mtime;
        {
            let db = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
            db.save_upload_id("upload-1").unwrap();
            db.create_part(1, 0, 5 * 1024 * 1024, None).unwrap();
            db.retire_upload().unwrap();
            // Stopped before the id left the state.
            db.save_upload_id("upload-1").unwrap();
        }
        let old = Matcher::UrlEncoded("uploadId".into(), "upload-1".into());
        let abort = server
            .mock("DELETE", "/bucket/key")
            .match_query(old.clone())
            .with_status(204)
            .expect(1)
            .create_async()
            .await;
        let resumed = server
            .mock("PUT", "/bucket/key")
            .match_query(old.clone())
            .expect(0)
            .create_async()
            .await;
        let completed = server
            .mock("POST", "/bucket/key")
            .match_query(old)
            .expect(0)
            .create_async()
            .await;
        let expected = serve_new_upload(&mut server).await;
        let report =
            super::handle_standard_file_upload(&s3, request, super::GlobalArgs::new(), local_file)
                .await
                .unwrap();
        assert!(report.contains("new-2"), "{report}");
        for mock in [abort, resumed, completed].into_iter().chain(expected) {
            mock.assert_async().await;
        }
        let db = Db::own(&s3, "key", &checksum, mtime, dir.path()).unwrap();
        assert_eq!(db.retired_uploads().unwrap(), Vec::<String>::new());
    }

    /// Write the metadata of the pre-v2 state `legacy`, naming this client (`s3`, the
    /// bucket `bucket`) for `key`.
    fn names_this_client(
        dir: &TempDir,
        legacy: &std::path::Path,
        key: &str,
        local_file: &super::LocalFile,
    ) {
        use crate::stream::state::{StreamMetadata, StreamMode, write_metadata};
        let id = legacy.file_name().unwrap().to_str().unwrap().to_owned();
        write_metadata(
            dir.path(),
            &StreamMetadata {
                version: 1,
                id: id.clone(),
                host: "s3".into(),
                bucket: "bucket".into(),
                key: "key".into(),
                source_path: local_file.path.clone(),
                checksum: id,
                file_size: local_file.size,
                file_mtime: local_file.mtime,
                part_size: 5 * 1024 * 1024,
                db_key: key.to_owned(),
                created_at: 7,
                updated_at: Some(7),
                pipe: false,
                compress: false,
                encrypt: false,
                mode: StreamMode::FileMultipart,
            },
        )
        .unwrap();
    }

    /// A saved upload this client cannot tell is its own is not resumed, and kept as it
    /// is, where the object may have been stored since: an object is on record beside
    /// it, in a state taken up for another route (#127), or the client's own route has a
    /// state of the file, which an upload whose answer was lost may have left empty
    /// (#123). Completing it would put back what it was created with.
    #[tokio::test]
    async fn an_upload_that_may_be_another_clients_is_not_completed_over_a_newer_object() {
        use mockito::Matcher;
        for case in [
            "object beside it",
            "own state",
            "object on the server",
            "server cannot say",
            "abort pending",
        ] {
            let mut server = Server::new_async().await;
            let s3 = mock_s3(&server.url());
            let dir = TempDir::new().unwrap();
            let (request, local_file, legacy, key) =
                unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
            let checksum = super::blake3_checksum(&local_file.path, true).unwrap();
            if case == "object beside it" {
                names_this_client(&dir, &legacy, &key, &local_file);
                let db = Db::open_existing(&legacy, key.clone()).unwrap();
                db.db().insert(format!("etag {key}"), "\"single\"").unwrap();
                db.db()
                    .open_tree(crate::stream::db::DB_ROUTES)
                    .unwrap()
                    .insert(key.as_bytes(), "v2-another-route")
                    .unwrap();
                db.flush().unwrap();
            } else if case == "own state" {
                drop(Db::own(&s3, "key", &checksum, local_file.mtime, dir.path()).unwrap());
            } else if case == "abort pending" {
                let db = Db::open_existing(&legacy, key.clone()).unwrap();
                db.mark_abort_pending().unwrap();
            }
            // Whatever the server says of the object (a `streams clean` may have taken
            // the local evidence away): only "not found" lets the upload be resumed.
            let head = server.mock("HEAD", "/bucket/key").with_status(match case {
                "object on the server" => 200,
                "server cannot say" => 403,
                _ => 404,
            });
            let _head = head.create_async().await;
            let old = Matcher::UrlEncoded("uploadId".into(), "upload-1".into());
            let untouched: Vec<_> = [
                ("GET", old.clone()),
                ("PUT", old.clone()),
                ("POST", old.clone()),
                ("DELETE", old),
            ]
            .into_iter()
            .map(|(method, query)| {
                server
                    .mock(method, "/bucket/key")
                    .match_query(query)
                    .expect(0)
            })
            .collect();
            let mut mocks = Vec::new();
            for mock in untouched {
                mocks.push(mock.create_async().await);
            }
            let expected = serve_new_upload(&mut server).await;
            let report = super::handle_standard_file_upload(
                &s3,
                request,
                super::GlobalArgs::new(),
                local_file,
            )
            .await
            .unwrap();
            assert!(report.contains("new-2"), "{case}: {report}");
            for mock in mocks.into_iter().chain(expected) {
                mock.assert_async().await;
            }
            let db = Db::open_existing(&legacy, key).unwrap();
            assert_eq!(
                db.upload_id().unwrap().as_deref(),
                Some("upload-1"),
                "{case}"
            );
        }
    }

    /// The upload retired in a pre-v2 state is asked about by the route the state was
    /// taken up for, and by no other: one whose fields run together into the same key
    /// may share the state, and its metadata (#127).
    #[tokio::test]
    async fn an_upload_retired_in_a_pre_v2_state_is_aborted_only_by_its_route() {
        use mockito::Matcher;
        for ours in [true, false] {
            let mut server = Server::new_async().await;
            let s3 = mock_s3(&server.url());
            let dir = TempDir::new().unwrap();
            let (request, local_file, legacy, key) =
                unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
            names_this_client(&dir, &legacy, &key, &local_file);
            {
                let db = Db::open_existing(&legacy, key.clone()).unwrap();
                db.retire_upload().unwrap();
                // Taken up for another route first; for this one, `put` claims it.
                if !ours {
                    db.db()
                        .open_tree(crate::stream::db::DB_ROUTES)
                        .unwrap()
                        .insert(key.as_bytes(), "v2-another-route")
                        .unwrap();
                }
                db.flush().unwrap();
            }
            let abort = server
                .mock("DELETE", "/bucket/key")
                .match_query(Matcher::UrlEncoded("uploadId".into(), "upload-1".into()))
                .with_status(204)
                .expect(usize::from(ours))
                .create_async()
                .await;
            let expected = serve_new_upload(&mut server).await;
            let report = super::handle_standard_file_upload(
                &s3,
                request,
                super::GlobalArgs::new(),
                local_file,
            )
            .await
            .unwrap();
            assert!(report.contains("new-2"), "{report}");
            for mock in std::iter::once(abort).chain(expected) {
                mock.assert_async().await;
            }
            let db = Db::open_existing(&legacy, key).unwrap();
            let left: &[&str] = if ours { &[] } else { &["upload-1"] };
            assert_eq!(db.retired_uploads().unwrap(), left, "ours {ours}");
        }
    }

    /// A pre-v2 state whose metadata names this client, where 0.24.0 stored the file
    /// by a single PUT beside the multipart upload it had started: the upload is
    /// aborted, and the file is uploaded again, once, since the `ETag` on record is not
    /// this release's (#119).
    #[tokio::test]
    async fn an_upload_a_single_put_of_0_24_0_left_open_is_aborted() {
        use mockito::Matcher;
        let mut server = Server::new_async().await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let (request, local_file, legacy, key) =
            unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
        names_this_client(&dir, &legacy, &key, &local_file);
        {
            let db = Db::open_existing(&legacy, key.clone()).unwrap();
            db.db().insert(format!("etag {key}"), "\"single\"").unwrap();
            db.flush().unwrap();
        }
        let abort = server
            .mock("DELETE", "/bucket/key")
            .match_query(Matcher::UrlEncoded("uploadId".into(), "upload-1".into()))
            .with_status(204)
            .expect(1)
            .create_async()
            .await;
        let resumed = server
            .mock("PUT", "/bucket/key")
            .match_query(Matcher::UrlEncoded("uploadId".into(), "upload-1".into()))
            .expect(0)
            .create_async()
            .await;
        let expected = serve_new_upload(&mut server).await;
        let report =
            super::handle_standard_file_upload(&s3, request, super::GlobalArgs::new(), local_file)
                .await
                .unwrap();
        assert!(report.contains("new-2"), "{report}");
        for mock in [abort, resumed].into_iter().chain(expected) {
            mock.assert_async().await;
        }
        let db = Db::open_existing(&legacy, key).unwrap();
        assert_eq!(db.cached_etag().unwrap().as_deref(), Some("\"new-2\""));
        assert!(!db.may_be_open().unwrap());
    }

    /// Where the metadata of a pre-v2 state names this client, the file is recorded
    /// where it is now read from, for `streams resume`; the rest of it is kept. It is
    /// recorded in the state's own directory, whatever id the metadata gives (#126).
    #[tokio::test]
    async fn a_moved_file_of_its_own_pre_v2_upload_is_recorded_where_it_is() {
        for given_id in [None, Some("elsewhere")] {
            moved_file_recorded_where_it_is(given_id).await;
        }
    }

    async fn moved_file_recorded_where_it_is(given_id: Option<&str>) {
        use crate::stream::state::{StreamMetadata, StreamMode, load_metadata, write_metadata};
        let mut server = Server::new_async().await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let (request, local_file, legacy, key) =
            unclaimed_legacy_upload(&s3, &dir, 5 * 1024 * 1024 + 1);
        let id = legacy.file_name().unwrap().to_str().unwrap().to_owned();
        let before = StreamMetadata {
            version: 1,
            id: id.clone(),
            host: "an-alias-since-renamed".into(),
            bucket: "bucket".into(),
            key: "key".into(),
            source_path: dir.path().join("where-it-was.bin"),
            checksum: id,
            file_size: local_file.size,
            file_mtime: local_file.mtime,
            part_size: 5 * 1024 * 1024,
            db_key: key,
            created_at: 7,
            updated_at: Some(7),
            pipe: false,
            compress: false,
            encrypt: false,
            mode: StreamMode::FileMultipart,
        };
        write_metadata(dir.path(), &before).unwrap();
        if let Some(given_id) = given_id {
            // A file edited by hand, or damaged: its id is not its directory's.
            let file = legacy.join("state.yml");
            let text = std::fs::read_to_string(&file).unwrap();
            let text = text.replace(&format!("id: {}", before.id), &format!("id: {given_id}"));
            std::fs::write(&file, text).unwrap();
            assert_eq!(load_metadata(&legacy).unwrap().id, given_id);
        }
        // Stopped at its first part: what is recorded before it is what counts.
        let refused = server
            .mock("PUT", "/bucket/key")
            .match_query(mockito::Matcher::Any)
            .with_status(403)
            .with_body("<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
            .expect_at_least(1)
            .create_async()
            .await;
        let path = local_file.path.clone();
        let result =
            super::handle_standard_file_upload(&s3, request, super::GlobalArgs::new(), local_file)
                .await;
        assert!(result.is_err());
        refused.assert_async().await;
        let after = load_metadata(&legacy).unwrap();
        assert_eq!(after.source_path, path);
        assert_eq!(after.host, "s3");
        assert_eq!(after.db_key, before.db_key);
        assert_eq!(after.bucket, before.bucket);
        assert_eq!(after.created_at, 7);
        assert_ne!(after.updated_at, Some(7));
        assert_eq!(after.id, before.id);
        if let Some(given_id) = given_id {
            let elsewhere = crate::stream::state::state_dir(dir.path(), given_id);
            assert!(!elsewhere.exists(), "{}", elsewhere.display());
        }
    }

    /// A state db that already holds a completed multipart upload of this file to `key`.
    fn completed_upload(s3: &S3, dir: &TempDir, etag: &str) -> Db {
        let db = Db::new(s3, "key", "checksum", 1, dir.path()).unwrap();
        db.save_upload_id("completed-upload-id").unwrap();
        db.save_completion("completed-upload-id", etag).unwrap();
        db
    }

    #[test]
    fn test_same_etag_ignores_quotes_and_weak_prefix() {
        assert!(same_etag("\"abc-2\"", "abc-2"));
        assert!(same_etag("W/\"abc\"", "\"abc\""));
        assert!(!same_etag("\"abc\"", "\"abd\""));
        assert!(!same_etag("\"\"", ""));
    }

    #[tokio::test]
    async fn test_cache_hit_skips_when_server_has_same_etag() {
        let mut server = Server::new_async().await;
        let head = server
            .mock("HEAD", "/bucket/key")
            .with_status(200)
            .with_header("etag", "\"abc-2\"")
            .create_async()
            .await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let db = completed_upload(&s3, &dir, "\"abc-2\"");

        let skipped = cached_upload_still_current(&s3, "key", &db).await.unwrap();

        head.assert_async().await;
        assert_eq!(skipped, Some("\"abc-2\"".to_string()));
        assert_eq!(
            db.upload_id().unwrap().as_deref(),
            Some("completed-upload-id")
        );
    }

    // Regression: a cached ETag used to report success with no request at all, even when
    // the object had been deleted on the server.
    #[tokio::test]
    async fn test_cache_hit_uploads_again_when_object_is_gone() {
        let mut server = Server::new_async().await;
        let head = server
            .mock("HEAD", "/bucket/key")
            .with_status(404)
            .create_async()
            .await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let db = completed_upload(&s3, &dir, "\"abc-2\"");

        let skipped = cached_upload_still_current(&s3, "key", &db).await.unwrap();

        head.assert_async().await;
        assert_eq!(skipped, None);
        assert_eq!(db.check().unwrap(), None);
        // The completed upload id must go too, or the re-upload resumes a finished upload.
        assert_eq!(db.upload_id().unwrap(), None);

        // One that may still be open stays: its id is the only record of it (#117).
        let dir = TempDir::new().unwrap();
        let db = Db::new(&s3, "key", "checksum", 1, dir.path()).unwrap();
        db.save_upload_id("open-upload-id").unwrap();
        db.save_etag("\"0123456789abcdef0123456789abcdef\"")
            .unwrap();
        assert_eq!(
            cached_upload_still_current(&s3, "key", &db).await.unwrap(),
            None
        );
        assert_eq!(db.check().unwrap(), None);
        assert_eq!(db.upload_id().unwrap().as_deref(), Some("open-upload-id"));
    }

    #[tokio::test]
    async fn test_cache_hit_uploads_again_when_object_changed() {
        let mut server = Server::new_async().await;
        let _head = server
            .mock("HEAD", "/bucket/key")
            .with_status(200)
            .with_header("etag", "\"other\"")
            .create_async()
            .await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let db = completed_upload(&s3, &dir, "\"abc-2\"");

        assert_eq!(
            cached_upload_still_current(&s3, "key", &db).await.unwrap(),
            None
        );
        assert_eq!(db.cached_etag().unwrap(), None);
    }

    #[tokio::test]
    async fn test_cache_hit_uploads_again_when_head_is_forbidden() {
        let mut server = Server::new_async().await;
        let _head = server
            .mock("HEAD", "/bucket/key")
            .with_status(403)
            .create_async()
            .await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let db = completed_upload(&s3, &dir, "\"abc-2\"");

        assert_eq!(
            cached_upload_still_current(&s3, "key", &db).await.unwrap(),
            None
        );
        assert_eq!(db.cached_etag().unwrap(), None);
    }

    #[tokio::test]
    async fn test_no_cached_upload_sends_no_request() {
        let mut server = Server::new_async().await;
        let head = server
            .mock("HEAD", "/bucket/key")
            .expect(0)
            .create_async()
            .await;
        let s3 = mock_s3(&server.url());
        let dir = TempDir::new().unwrap();
        let db = Db::new(&s3, "key", "checksum", 1, dir.path()).unwrap();

        assert_eq!(
            cached_upload_still_current(&s3, "key", &db).await.unwrap(),
            None
        );
        head.assert_async().await;
    }

    fn api_error(code: &str) -> anyhow::Error {
        anyhow::Error::new(Error::Api(ApiError {
            status: 400,
            code: Some(code.to_string()),
            message: None,
            details: String::new(),
        }))
    }

    #[test]
    fn test_hint_added_for_invalid_request_with_object_lock() {
        let err = augment_object_lock_error(api_error("InvalidRequest"), true);
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("cb --object-lock") && rendered.contains("not Object-Lock-enabled"),
            "expected the Object Lock hint, got: {rendered}"
        );
    }

    #[test]
    fn test_no_hint_when_object_lock_not_requested() {
        let err = augment_object_lock_error(api_error("InvalidRequest"), false);
        assert!(!format!("{err:#}").contains("cb --object-lock"));
    }

    #[test]
    fn test_no_hint_for_other_error_codes() {
        let err = augment_object_lock_error(api_error("AccessDenied"), true);
        assert!(!format!("{err:#}").contains("cb --object-lock"));
    }
}
