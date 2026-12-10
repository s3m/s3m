use crate::{
    progressbar::Bar,
    s3::{
        Error, RequestOptions, S3, actions,
        checksum::Checksum,
        request::{has_permanent_tls_error, is_transient_send_error, source_changed},
    },
    stream::{
        db::Db,
        retry::retry_delay,
        source_file::{SourceFile, unverified_file},
        track_progress,
    },
};
use anyhow::{Result, anyhow};
use indicatif::ProgressBar;
use std::{collections::BTreeMap, fmt::Write, path::Path, pin::pin};
use tokio::{sync::mpsc::unbounded_channel, time::sleep};

pub struct UploadRequest<'a> {
    pub s3: &'a S3,
    pub key: &'a str,
    pub file: &'a Path,
    pub file_size: u64,
    /// The modification time in milliseconds since the Unix epoch, read with
    /// `file_size` before hashing. `None` skips comparison with a pre-hash mtime.
    pub file_mtime: Option<u128>,
    /// The lowercase hexadecimal BLAKE3 checksum used to open `sdb`.
    /// The contents must match this checksum and `file_size` on every attempt.
    pub file_blake3: &'a str,
    pub sdb: &'a Db,
    pub acl: Option<String>,
    pub meta: Option<BTreeMap<String, String>>,
    pub quiet: bool,
    /// The requested algorithm. Each attempt computes the value from the
    /// BLAKE3-verified file read.
    pub additional_checksum: Option<Checksum>,
    pub globals: RequestOptions,
}

/// # Errors
/// Will return an error if the upload fails, or if `request.sdb` is not the state of
/// `request.key` (then nothing is sent).
pub async fn upload(request: UploadRequest<'_>) -> Result<String> {
    // The state is of one object: the multipart upload of another key is not this
    // PUT's to replace.
    if request.sdb.saved_key() != Some(request.key) {
        return Err(anyhow!(
            "the upload state given is not of the key {}: nothing was sent",
            request.key
        ));
    }
    // The multipart upload saved here is replaced once the server stores the object.
    // It is on record before the PUT is sent, so neither a stop nor an answer that is
    // lost or cannot be read leaves it to be resumed with what it was created with; it
    // is taken back when every attempt was refused, which stores nothing (#115).
    // Only an upload of this route is this PUT's to replace, and only this route's
    // ETag is recorded here.
    let own = request.sdb.is_own(request.s3);
    let _replacing = request.sdb.replacing().await;
    let marked = own && request.sdb.mark_replaced()?;
    let mut maybe_stored = false;
    let result = put_and_record(&request, own, &mut maybe_stored).await;
    // The PUT's own error is the one reported: a mark that cannot be taken back stays,
    // and the upload is aborted, not resumed, by the next run.
    if result.is_err()
        && marked
        && !maybe_stored
        && let Err(error) = request.sdb.clear_abort_pending()
    {
        log::warn!("could not take back the mark of the upload to be aborted: {error}");
    }
    result
}

async fn put_and_record(
    request: &UploadRequest<'_>,
    own: bool,
    maybe_stored: &mut bool,
) -> Result<String> {
    let progress = if request.quiet {
        None
    } else {
        Bar::new(request.file_size).progress
    };
    let attempts = request.globals.retries.max(1);
    let mut attempt = 1;
    let (response, checksum) = loop {
        let source = source_before_attempt(request).await?;
        let (answer, started) = put_object(request, progress.as_ref()).await;
        // Only a redirect or a refusal (3xx, 4xx), or a request that was never sent
        // (the file found changed or unreadable before, the request not made) or
        // surely never left, stored nothing.
        if started
            && !matches!(&answer, Err(error) if error.nothing_sent()
                || error.status().is_some_and(|status| (300..500).contains(&status)))
        {
            *maybe_stored = true;
        }
        match answer {
            Ok(response) => {
                if let Some(change) = source.change(request.file).await {
                    return Err(source_changed(&change).into());
                }
                break response;
            }
            Err(error) if attempt == attempts || !is_retryable(&error) => {
                return Err(error.into());
            }
            Err(error) => {
                attempt += 1;
                let delay = retry_delay(attempt);
                log::warn!(
                    "PutObject failed: {error}. Retrying (attempt {attempt}/{attempts}) in {:.1} seconds",
                    delay.as_secs_f64()
                );
                sleep(delay).await;
            }
        }

        if let Some(pb) = &progress {
            pb.reset();
        }
    };
    if let Some(pb) = &progress {
        pb.finish();
    }

    let etag = &response.get("ETag").ok_or_else(|| anyhow!("no etag"))?;
    if own {
        request.sdb.save_etag(etag)?;
    }

    let mut report = response.iter().fold(String::new(), |mut output, (k, v)| {
        let _ = writeln!(output, "{k}: {v}");
        output
    });

    if let Some(checksum) = checksum {
        let checksum = checksum.report();
        log::info!("{checksum}");
        let _ = writeln!(report, "{checksum}");
    }

    Ok(report)
}

async fn source_before_attempt(request: &UploadRequest<'_>) -> Result<SourceFile> {
    let source = SourceFile::read(request.file)
        .await
        .map_err(|error| source_changed(&unverified_file(&error)))?;
    if let Some(change) = source.change_since_hash(request.file_size, request.file_mtime) {
        return Err(source_changed(&change).into());
    }
    Ok(source)
}

fn is_retryable(error: &Error) -> bool {
    if error.is_redirect() {
        return false;
    }
    match error {
        Error::Api(error) => error.is_transient(),
        Error::Http(error) => is_transient_send_error(error),
        Error::Transport { source, .. } => !has_permanent_tls_error(source.as_ref()),
        Error::ResponseTimeout { .. } => true,
        _ => false,
    }
}

/// Send one attempt of the PUT. Returns its answer, and whether the request was
/// started: until then nothing has left.
async fn put_object(
    request: &UploadRequest<'_>,
    progress: Option<&ProgressBar>,
) -> (
    crate::s3::error::Result<(BTreeMap<&'static str, String>, Option<Checksum>)>,
    bool,
) {
    let mut started = false;
    let answer = send_attempt(request, progress, &mut started).await;
    (answer, started)
}

async fn send_attempt(
    request: &UploadRequest<'_>,
    progress: Option<&ProgressBar>,
    started: &mut bool,
) -> crate::s3::error::Result<(BTreeMap<&'static str, String>, Option<Checksum>)> {
    let (sender, receiver) = progress.map(|_| unbounded_channel()).unzip();
    let send = actions::PutObject::new(
        request.key,
        request.file,
        request.acl.clone(),
        request.meta.clone(),
        sender,
        request.additional_checksum.clone(),
        request.globals.object_lock.clone(),
    )
    .request_checked(
        request.s3,
        request.globals.clone(),
        request.file_size,
        request.file_blake3,
        started,
    );

    // Dropping this attempt's receiver keeps any late body updates off the next attempt's bar.
    if let (Some(pb), Some(receiver)) = (progress, receiver) {
        let mut send = pin!(send);
        tokio::select! {
            result = &mut send => result,
            _ = track_progress(receiver, pb, request.file_size) => send.await,
        }
    } else {
        send.await
    }
}

#[cfg(test)]
#[path = "upload_default_tests.rs"]
mod tests;
