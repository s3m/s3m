//! Ownership of the single database older s3m versions kept for a file hash.
use super::{
    db::{is_lock_error, open_state_once, wait_for_sled},
    state::{StreamEntry, StreamMetadata, StreamStatus, load_metadata, read_record},
};
use anyhow::Result;
use std::{collections::BTreeSet, path::Path};

/// An unlocked legacy database can list several destinations even when the YAML
/// names just one. If it is busy, only wait for a matching or unknown owner.
pub(super) fn open_for_key(path: &Path, key: &str) -> Result<Option<sled::Db>> {
    let result = wait_for_sled(|| match open_state_once(path) {
        Err(error)
            if is_lock_error(&error.to_string())
                && load_metadata(path).is_ok_and(|metadata| metadata.db_key != key) =>
        {
            Ok(None)
        }
        result => result,
    });
    match result {
        Err(error) if is_lock_error(&error.to_string()) && load_metadata(path).is_err() => {
            anyhow::bail!(
                "Cannot read the legacy upload's destination from state.yml ({error}). Please wait for the active upload to finish and retry."
            )
        }
        result => Ok(result?),
    }
}

pub(super) fn unfinished_owners(
    db: &sled::Db,
    metadata: Option<&StreamMetadata>,
) -> Result<BTreeSet<String>> {
    let mut owners = BTreeSet::new();
    if let Some(metadata) = metadata {
        owners.insert(metadata.db_key.clone());
    }
    for key in db.iter().keys() {
        let key = key?;
        let key = std::str::from_utf8(&key)?;
        let owner = record_owner(key).unwrap_or(key);
        owners.insert(owner.to_owned());
    }
    let mut unfinished = BTreeSet::new();
    for key in owners {
        if !is_complete(db, &key)? {
            unfinished.insert(key);
        }
    }
    Ok(unfinished)
}

/// Whether the upload of the pre-v2 `key` may have been started by `s3`.
/// The key hashes the keys, the endpoint and the bucket as one string (see
/// `S3::hash`), so `<endpoint>` with the bucket `bucket` and
/// `<endpoint>bucket` without one have the same key: a client without a
/// bucket never takes one up, and a client with one does not where the
/// metadata names the upload with another bucket.
pub(crate) fn may_have_started(
    metadata: Option<&StreamMetadata>,
    key: &str,
    s3: &crate::s3::S3,
) -> bool {
    let Some(bucket) = s3.bucket() else {
        return false;
    };
    metadata
        .filter(|metadata| metadata.db_key == key)
        .is_none_or(|metadata| metadata.bucket == bucket)
}

/// Whether the metadata of a pre-v2 state says that `s3` started the upload
/// of `key`: it names the key with the bucket of `s3`. Only then is the
/// state removed when the server says the upload is gone, or the upload
/// aborted; without it, the answer may be of another route.
pub(crate) fn started_by(metadata: Option<&StreamMetadata>, key: &str, s3: &crate::s3::S3) -> bool {
    s3.bucket().is_some_and(|bucket| {
        metadata.is_some_and(|metadata| metadata.db_key == key && metadata.bucket == bucket)
    })
}

pub(super) fn is_complete(db: &sled::Db, key: &str) -> sled::Result<bool> {
    Ok(db.contains_key(format!("etag {key}"))? && !db.contains_key(format!("abort {key}"))?)
}

/// Whether the multipart upload saved under `key` in `db` may still be open on its
/// server: it has an upload id, and its abort is pending, or it is not recorded as
/// completed. This release records a completion
/// ([`DB_COMPLETED`](super::db::DB_COMPLETED)); for one recorded by an earlier
/// release, only an `ETag` with no part left is, and only when it is an `ETag` of a
/// multipart upload (`<digest>-<parts>`): a single PUT of those releases saved its
/// own `ETag` beside the upload it replaced, without aborting it, at any point of
/// that upload (#117).
pub(crate) fn may_be_open(db: &sled::Db, key: &str) -> sled::Result<bool> {
    let Some(upload_id) = db.get(key)? else {
        return Ok(false);
    };
    if db.contains_key(format!("abort {key}"))? {
        return Ok(true);
    }
    // Looked at without making them: a listing does not write a state.
    if let Some(completed) = existing_tree(db, super::db::DB_COMPLETED)?
        && completed.get(key)? == Some(upload_id)
    {
        return Ok(false);
    }
    if !is_complete(db, key)? {
        return Ok(true);
    }
    if tree_has_any(db, super::db::DB_PARTS)? || tree_has_any(db, super::db::DB_UPLOADED)? {
        return Ok(true);
    }
    let etag = db.get(format!("etag {key}"))?;
    Ok(etag.is_none_or(|etag| !is_multipart_etag(&etag)))
}

/// Whether `db` has the tree `name`, looked at without making it.
pub(crate) fn has_tree(db: &sled::Db, name: &str) -> bool {
    db.tree_names().iter().any(|tree| tree == name.as_bytes())
}

/// The tree `name` of `db`, if it has one: looked at without making it, so that
/// reading a state writes nothing to it. A tree that is not there is empty.
pub(crate) fn existing_tree(db: &sled::Db, name: &str) -> sled::Result<Option<sled::Tree>> {
    if has_tree(db, name) {
        db.open_tree(name).map(Some)
    } else {
        Ok(None)
    }
}

/// Whether the `ETag` saved for `key` in `db` is a receipt this release wrote there
/// ([`DB_RECEIPTS`](super::db::DB_RECEIPTS)): what a release before 0.25.0 saved is
/// not, nor anything after it.
pub(crate) fn receipt_is_its_own(db: &sled::Db, key: &str) -> sled::Result<bool> {
    let Some(etag) = db.get(format!("etag {key}"))? else {
        return Ok(false);
    };
    Ok(receipt_is(db, key, &etag)? && !db.contains_key(format!("abort {key}"))?)
}

/// Whether `etag` is the receipt this release wrote for `key` in `db`
/// ([`DB_RECEIPTS`](super::db::DB_RECEIPTS)).
pub(crate) fn receipt_is(db: &sled::Db, key: &str, etag: &[u8]) -> sled::Result<bool> {
    Ok(existing_tree(db, super::db::DB_RECEIPTS)?
        .map(|receipts| receipts.get(key))
        .transpose()?
        .flatten()
        .is_some_and(|receipt| receipt == etag))
}

/// Whether `db` keeps an upload retired from the state of `key`
/// ([`DB_RETIRED`](super::db::DB_RETIRED)).
pub(crate) fn has_retired(db: &sled::Db, key: &str) -> sled::Result<bool> {
    let Some(retired) = existing_tree(db, super::db::DB_RETIRED)? else {
        return Ok(false);
    };
    for entry in &retired {
        if entry?.1 == key.as_bytes() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a state has nothing in it: no record, no part, no upload completed or
/// retired, no receipt.
pub(crate) fn holds_nothing(db: &sled::Db) -> sled::Result<bool> {
    if !db.is_empty() {
        return Ok(false);
    }
    for tree in [
        super::db::DB_PARTS,
        super::db::DB_UPLOADED,
        super::db::DB_COMPLETED,
        super::db::DB_RETIRED,
        super::db::DB_RECEIPTS,
    ] {
        if tree_has_any(db, tree)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Record that this release took the pre-v2 state of `key` up for the route of `s3`,
/// unless a route is on record already ([`DB_ROUTES`](super::db::DB_ROUTES)).
pub(crate) fn claim_route(db: &sled::Db, key: &str, s3: &crate::s3::S3) -> Result<()> {
    let routes = db.open_tree(super::db::DB_ROUTES)?;
    // Another route on record keeps it: `route_is_of` says so.
    let _claimed =
        routes.compare_and_swap(key, None::<&[u8]>, Some(s3.upload_host().as_bytes()))?;
    routes.flush()?;
    Ok(())
}

/// Whether this release took the pre-v2 state of `key` up for the route of `s3`: only
/// then are its receipt and its retired uploads this client's (#127).
pub(crate) fn route_is_of(db: &sled::Db, key: &str, s3: &crate::s3::S3) -> sled::Result<bool> {
    let Some(routes) = existing_tree(db, super::db::DB_ROUTES)? else {
        return Ok(false);
    };
    Ok(routes.get(key)?.is_some_and(|route| {
        std::str::from_utf8(&route).is_ok_and(|route| s3.matches_upload_host(route))
    }))
}

/// Whether the pre-v2 state of `key` may be of the route of `s3`: no route is on record
/// for it, or this one is.
pub(crate) fn route_allows(db: &sled::Db, key: &str, s3: &crate::s3::S3) -> sled::Result<bool> {
    let on_record = existing_tree(db, super::db::DB_ROUTES)?
        .map(|routes| routes.get(key))
        .transpose()?
        .flatten();
    Ok(on_record.is_none() || route_is_of(db, key, s3)?)
}

/// Whether the tree `name` of `db` has anything, looked at without making it.
pub(crate) fn tree_has_any(db: &sled::Db, name: &str) -> sled::Result<bool> {
    Ok(existing_tree(db, name)?.is_some_and(|tree| !tree.is_empty()))
}

/// Whether `etag` is one a multipart completion gives: the hex MD5 of the parts'
/// digests, `-`, and the number of parts (1 to 10 000).
fn is_multipart_etag(etag: &[u8]) -> bool {
    let etag = std::str::from_utf8(etag)
        .unwrap_or_default()
        .trim()
        .trim_start_matches("W/")
        .trim_matches('"');
    etag.split_once('-').is_some_and(|(digest, parts)| {
        digest.len() == 32
            && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            && !parts.starts_with('0')
            && parts.bytes().all(|byte| byte.is_ascii_digit())
            && parts
                .parse::<u16>()
                .is_ok_and(|parts| (1..=10_000).contains(&parts))
    })
}

pub(super) fn record_owner(key: &str) -> Option<&str> {
    ["etag ", "checksum ", "abort "]
        .iter()
        .find_map(|prefix| key.strip_prefix(prefix))
}

pub(super) const SHARED: &str = "destinations share this legacy state and its parts cannot be \
    attributed. Check each saved upload ID on its original server and abort any open uploads \
    before removing this directory and uploading again";

pub(super) fn shared_entries(
    id: &str,
    path: &Path,
    db: &sled::Db,
    metadata: Option<&StreamMetadata>,
    owners: &BTreeSet<String>,
) -> Result<Vec<StreamEntry>> {
    let original = metadata
        .map(|m| &m.db_key)
        .filter(|key| owners.contains(*key))
        .or_else(|| owners.first());
    owners
        .iter()
        .map(|key| {
            let metadata = metadata.filter(|m| m.db_key == *key).cloned();
            Ok(StreamEntry {
                id: if Some(key) == original {
                    id.to_owned()
                } else {
                    format!("{id}.{}", blake3::hash(key.as_bytes()).to_hex())
                },
                state_dir: path.to_owned(),
                updated_at: metadata.as_ref().and_then(|m| m.updated_at),
                metadata,
                status: StreamStatus::Broken,
                upload_id: read_record(db, key)?,
                etag: read_record(db, &format!("etag {key}"))?,
                parts_pending: 0,
                parts_uploaded: 0,
                parts_total: 0,
                bytes_uploaded: 0,
                error: Some(format!("saved destination {key:?}: {SHARED}")),
            })
        })
        .collect()
}
