//! On-disk records from 0.24.0 and the pre-v2 sandbox.
use super::*;

const PART_SIZE: u64 = 5 * 1024 * 1024;

struct Fixture {
    home: tempfile::TempDir,
    hash: String,
    s3: S3,
}

impl Fixture {
    fn new() -> Self {
        Self {
            home: tempdir().unwrap(),
            hash: blake3::hash(&vec![0; usize::try_from(PART_SIZE).unwrap() + 1])
                .to_hex()
                .to_string(),
            s3: test_s3(),
        }
    }

    fn dir(&self) -> PathBuf {
        state_dir(self.home.path(), &self.hash)
    }

    fn key(&self, object: &str, mtime: u128) -> String {
        format!("{} {object} {mtime}", &self.s3.hash()[..8])
    }

    fn put(&self, object: &str, mtime: u128) -> Result<Db> {
        Db::new(&self.s3, object, &self.hash, mtime, self.home.path())
    }

    // Bypass destination selection just as the old writer did. Each multipart
    // put overwrote the one YAML file. A plain PUT wrote only its ETag record.
    fn multipart(&self, object: &str, mtime: u128, checksum_record: bool, complete: bool) {
        let key = self.key(object, mtime);
        let storage = open_state(&self.dir()).unwrap();
        write_metadata(
            self.home.path(),
            &StreamMetadata {
                version: 1,
                id: self.hash.clone(),
                host: "s3".into(),
                bucket: "bucket".into(),
                key: object.into(),
                source_path: self.home.path().join("source"),
                checksum: self.hash.clone(),
                file_size: PART_SIZE + 1,
                file_mtime: mtime,
                part_size: PART_SIZE,
                db_key: key.clone(),
                created_at: now_secs(),
                updated_at: Some(now_secs()),
                pipe: false,
                compress: false,
                encrypt: false,
                mode: StreamMode::FileMultipart,
            },
        )
        .unwrap();
        if checksum_record {
            storage.insert(format!("checksum {key}"), "").unwrap();
        }
        storage
            .insert(&key, format!("uid-{mtime}").as_bytes())
            .unwrap();
        let parts = storage.open_tree(DB_PARTS).unwrap();
        storage.open_tree(DB_UPLOADED).unwrap();
        if complete {
            storage
                .insert(
                    format!("etag {key}"),
                    "\"9b2cf535f27731c974343645a3985328-2\"",
                )
                .unwrap();
        } else {
            for (number, seek, chunk) in [(1_u16, 0, PART_SIZE), (2, PART_SIZE, 1)] {
                let bytes =
                    rkyv::to_bytes::<RkyvError>(&Part::new(number, seek, chunk, None)).unwrap();
                parts
                    .insert(number.to_be_bytes(), bytes.as_slice())
                    .unwrap();
            }
        }
        storage.flush().unwrap();
    }

    /// `carried`: the `ETag` each of the two takes up: none, whatever the metadata
    /// names (#115).
    fn complete_pair(&self, second: &str, carried: [Option<&str>; 2]) {
        wait_for_state_lock(&self.dir());
        let entries = scan_streams(self.home.path()).unwrap();
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(entries[0].status, StreamStatus::Complete);
        for ((object, mtime), etag) in [("first", 1), (second, 2)].into_iter().zip(carried) {
            let db = self.put(object, mtime).unwrap();
            assert_eq!(
                db.cached_etag().unwrap().as_deref(),
                etag,
                "{object} {mtime}"
            );
            let path = db.path().to_owned();
            drop(db);
            wait_for_state_lock(&path);
        }
        let summary = clean_streams(self.home.path()).unwrap();
        assert!(summary.removed.contains(&self.hash));
        assert_eq!(summary.kept, Vec::<String>::new());
    }
}

#[test]
fn open_existing_rejects_each_owner_of_a_shared_legacy_upload() {
    let fixture = Fixture::new();
    fixture.multipart("first", 1, true, false);
    fixture.multipart("second", 2, true, false);
    let path = fixture.dir();
    wait_for_state_lock(&path);

    for (object, mtime) in [("first", 1), ("second", 2)] {
        let Err(error) = Db::open_existing(&path, fixture.key(object, mtime)) else {
            panic!("open_existing accepted shared legacy multipart parts for {object}");
        };
        assert!(
            error.to_string().contains("parts cannot be attributed"),
            "{object} should be rejected as an owner of shared parts: {error}"
        );
    }
}

#[test]
fn completed_legacy_single_puts_are_removable_and_rerunnable() {
    let f = Fixture::new();
    let storage = open_state(&f.dir()).unwrap();
    for (object, mtime) in [("first", 1), ("second", 2)] {
        storage
            .insert(format!("etag {}", f.key(object, mtime)), "\"done\"")
            .unwrap();
    }
    storage.flush().unwrap();
    drop(storage);
    // No metadata names either: nothing is carried.
    f.complete_pair("second", [None, None]);
}

#[test]
fn completed_legacy_multiparts_are_removable_and_rerunnable() {
    for checksum_record in [false, true] {
        for second in ["first", "second"] {
            let f = Fixture::new();
            f.multipart("first", 1, checksum_record, true);
            f.multipart(second, 2, checksum_record, true);
            // Not even the one the metadata names.
            f.complete_pair(second, [None, None]);
        }
    }
}

#[test]
fn unfinished_legacy_mtime_owns_the_parts() {
    for checksum_record in [false, true] {
        let f = Fixture::new();
        f.multipart("key", 1, checksum_record, true);
        f.multipart("key", 2, checksum_record, false);
        let open = f.put("key", 2).unwrap();
        assert_eq!(open.upload_id().unwrap().as_deref(), Some("uid-2"));
        assert_eq!(open.path(), f.dir());
        assert_eq!(open.pending_part_ranges().unwrap().len(), 2);
        drop(open);
        let done = f.put("key", 1).unwrap();
        assert!(done.db_parts().unwrap().is_empty());
        // The ETag of a completed one is not taken.
        assert_eq!(done.cached_etag().unwrap(), None);
        drop(done);
        wait_for_state_lock(&f.dir());
        let entries = scan_streams(f.home.path()).unwrap();
        let entry = entries.iter().find(|e| e.id == f.hash).unwrap();
        assert_eq!(entry.status, StreamStatus::Active);
        assert_eq!(entry.parts_pending, 2);
        assert_eq!(clean_streams(f.home.path()).unwrap().kept, [f.hash]);
    }
}

#[test]
fn pending_legacy_abort_still_owns_the_parts() {
    let f = Fixture::new();
    f.multipart("done", 1, true, true);
    f.multipart("pending", 2, true, false);
    let key = f.key("pending", 2);
    let storage = open_state(&f.dir()).unwrap();
    storage
        .insert(format!("etag {key}"), "\"replacement\"")
        .unwrap();
    storage.insert(format!("abort {key}"), "1").unwrap();
    storage.flush().unwrap();
    drop(storage);
    let db = f.put("pending", 2).unwrap();
    assert!(db.abort_pending().unwrap());
    assert_eq!(db.upload_id().unwrap().as_deref(), Some("uid-2"));
    drop(db);
    wait_for_state_lock(&f.dir());
    assert_eq!(clean_streams(f.home.path()).unwrap().kept, [f.hash]);
}

#[test]
fn locked_legacy_upload_only_blocks_its_own_destination() {
    let f = Fixture::new();
    f.multipart("active", 1, true, false);
    let held = f.put("active", 1).unwrap();
    let other = f.put("other", 1).unwrap();
    assert_ne!(held.path(), other.path());
    assert!(other.upload_id().unwrap().is_none());
    assert!(is_lock_error(&f.put("active", 1).unwrap_err().to_string()));
    fs::remove_file(f.dir().join(STATE_FILE)).unwrap();
    let error = f.put("unknown", 1).unwrap_err().to_string();
    assert!(is_lock_error(&error));
    assert!(
        error.contains("wait for the active upload to finish") && error.contains("retry"),
        "{error}"
    );
}

#[test]
fn another_destination_can_start_when_the_locked_owner_becomes_readable() {
    let f = Fixture::new();
    f.multipart("active", 1, true, false);
    let held = f.put("active", 1).unwrap();
    let metadata = load_metadata(held.path()).unwrap();
    fs::remove_file(held.path().join(STATE_FILE)).unwrap();
    let home = f.home.path().to_owned();
    let repair = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(60));
        write_metadata(&home, &metadata).unwrap();
    });
    let other = f.put("other", 1);
    repair.join().unwrap();
    assert_ne!(other.unwrap().path(), held.path());
}

/// The old key hashes the keys, the endpoint and the bucket as one string,
/// so `<endpoint>` with the bucket `bucket` and `<endpoint>bucket` without
/// one have the same key (#115). A client without a bucket never takes the
/// upload up, nor one whose bucket is not the one its metadata names; it is
/// kept, and the upload starts on its own.
#[test]
fn a_legacy_upload_is_taken_up_only_with_the_bucket_it_was_started_with() {
    let f = Fixture::new();
    f.multipart("key", 2, false, false);
    let region = "us-west-1".parse::<Region>().unwrap();
    let credentials = Credentials::new(
        "AKIAIOSFODNN7EXAMPLE",
        &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
    );
    let bucketless = S3::new(
        &credentials,
        &Region::custom("us-west-1", format!("{}bucket", region.endpoint())),
        None,
        false,
    );
    assert_eq!(bucketless.hash(), f.s3.hash());

    let other = Db::new(&bucketless, "key", &f.hash, 2, f.home.path()).unwrap();
    assert_eq!(other.upload_id().unwrap(), None);
    assert_ne!(other.path(), f.dir());
    drop(other);
    let legacy = Db::open_existing(&f.dir(), f.key("key", 2)).unwrap();
    assert!(!crate::stream::upload_multipart::started_here(
        &bucketless,
        &legacy
    ));
    assert!(crate::stream::upload_multipart::started_here(
        &f.s3, &legacy
    ));
    drop(legacy);
    wait_for_state_lock(&f.dir());
    let own = f.put("key", 2).unwrap();
    assert_eq!(own.upload_id().unwrap().as_deref(), Some("uid-2"));
    assert_eq!(own.path(), f.dir());
    drop(own);
    wait_for_state_lock(&f.dir());

    // Named with another bucket in its metadata: not this client's either.
    let mut metadata = load_metadata(&f.dir()).unwrap();
    metadata.bucket = String::new();
    write_metadata(f.home.path(), &metadata).unwrap();
    let named = f.put("key", 2).unwrap();
    assert_eq!(named.upload_id().unwrap(), None);
    assert_ne!(named.path(), f.dir());
    drop(named);
    let legacy = Db::open_existing(&f.dir(), f.key("key", 2)).unwrap();
    assert!(!crate::stream::upload_multipart::started_here(
        &f.s3, &legacy
    ));
    assert_eq!(legacy.upload_id().unwrap().as_deref(), Some("uid-2"));
}

/// Without its metadata (or with the metadata of another upload), a pre-v2
/// state is still taken up by a client with a bucket, but nothing says it
/// started it: an answer that the upload is gone does not remove it, and it
/// is not aborted (#115). A client without a bucket starts on its own even
/// where the state is shared by several uploads.
#[test]
fn a_legacy_upload_is_removed_only_by_the_client_its_metadata_names() {
    let f = Fixture::new();
    f.multipart("key", 2, false, false);
    std::fs::remove_file(f.dir().join(STATE_FILE)).unwrap();
    let own = f.put("key", 2).unwrap();
    assert_eq!(own.upload_id().unwrap().as_deref(), Some("uid-2"));
    assert!(!crate::stream::upload_multipart::started_here(&f.s3, &own));
    drop(own);
    wait_for_state_lock(&f.dir());

    // Two uploads in progress share the state: a named client is told so,
    // one without a bucket starts on its own.
    f.multipart("key", 3, false, false);
    f.multipart("other", 3, false, false);
    let region = "us-west-1".parse::<Region>().unwrap();
    let bucketless = S3::new(
        &Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            &SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
        ),
        &Region::custom("us-west-1", format!("{}bucket", region.endpoint())),
        None,
        false,
    );
    let fresh = Db::new(&bucketless, "key", &f.hash, 3, f.home.path()).unwrap();
    assert_eq!(fresh.upload_id().unwrap(), None);
    assert_ne!(fresh.path(), f.dir());
    drop(fresh);
    // Nor does it take the ETag of an upload that is done there.
    f.multipart("done", 4, false, true);
    let done = Db::new(&bucketless, "done", &f.hash, 4, f.home.path()).unwrap();
    assert_eq!(done.cached_etag().unwrap(), None);
    drop(done);
    let Err(shared) = f.put("key", 3) else {
        panic!("a shared state was taken up");
    };
    assert!(shared.to_string().contains(legacy::SHARED), "{shared}");

    // The metadata names another upload, which is done: nothing says this
    // one is the client's.
    let f = Fixture::new();
    f.multipart("key", 1, false, false);
    f.multipart("other", 1, false, true);
    let own = f.put("key", 1).unwrap();
    assert_eq!(own.upload_id().unwrap().as_deref(), Some("uid-1"));
    assert!(!crate::stream::upload_multipart::started_here(&f.s3, &own));
}

/// A pre-v2 upload this release completes, or stores a single PUT over, is taken up
/// again by the client its metadata names: the `ETag` there is this release's own
/// receipt. One saved by an earlier release is not, nor one of another client
/// (#115).
#[test]
fn a_receipt_this_release_wrote_in_a_legacy_state_is_taken_up_again() {
    for completion in [true, false] {
        let f = Fixture::new();
        f.multipart("key", 2, false, false);
        wait_for_state_lock(&f.dir());
        let etag = "\"9b2cf535f27731c974343645a3985328-2\"";
        {
            let own = f.put("key", 2).unwrap();
            assert_eq!(own.path(), f.dir());
            if completion {
                own.save_completion("uid-2", etag).unwrap();
            } else {
                own.forget_multipart_upload().unwrap();
                own.save_etag(etag).unwrap();
            }
        }
        wait_for_state_lock(&f.dir());
        let again = f.put("key", 2).unwrap();
        assert_eq!(again.path(), f.dir(), "completion={completion}");
        assert_eq!(again.cached_etag().unwrap().as_deref(), Some(etag));
        drop(again);
        wait_for_state_lock(&f.dir());

        // An `ETag` saved after it by another writer is not this release's.
        let storage = open_state(&f.dir()).unwrap();
        storage
            .insert(format!("etag {}", f.key("key", 2)), "\"other\"")
            .unwrap();
        storage.flush().unwrap();
        drop(storage);
        wait_for_state_lock(&f.dir());
        let fresh = f.put("key", 2).unwrap();
        assert_ne!(fresh.path(), f.dir());
        assert_eq!(fresh.cached_etag().unwrap(), None);
        let fresh_dir = fresh.path().to_owned();
        drop(fresh);
        wait_for_state_lock(&fresh_dir);
        std::fs::remove_dir_all(&fresh_dir).unwrap();
        wait_for_state_lock(&f.dir());

        // Nor is one of another client: the metadata names another bucket.
        let storage = open_state(&f.dir()).unwrap();
        storage
            .insert(format!("etag {}", f.key("key", 2)), etag)
            .unwrap();
        storage.flush().unwrap();
        drop(storage);
        let mut metadata = load_metadata(&f.dir()).unwrap();
        metadata.bucket = "another".into();
        write_metadata(f.home.path(), &metadata).unwrap();
        wait_for_state_lock(&f.dir());
        let other = f.put("key", 2).unwrap();
        assert_ne!(other.path(), f.dir());
    }
}

/// A pre-v2 state with an upload this release retired is taken up again by the
/// client its metadata names, so that the upload is asked about again (#117).
/// A receipt counts only while nothing is to be aborted in the state: an upload it
/// replaced and could not abort is taken up by what aborts it, not by the receipt.
#[test]
fn a_receipt_with_an_abort_pending_is_not_its_own() {
    let f = Fixture::new();
    f.multipart("key", 2, false, false);
    wait_for_state_lock(&f.dir());
    let own = f.put("key", 2).unwrap();
    let key = f.key("key", 2);
    own.save_etag("\"stored\"").unwrap();
    assert!(legacy::receipt_is_its_own(own.db(), &key).unwrap());
    own.mark_abort_pending().unwrap();
    assert!(!legacy::receipt_is_its_own(own.db(), &key).unwrap());
}

#[test]
fn a_legacy_state_with_a_retired_upload_is_taken_up_again() {
    let f = Fixture::new();
    f.multipart("key", 2, false, false);
    wait_for_state_lock(&f.dir());
    {
        let own = f.put("key", 2).unwrap();
        assert_eq!(own.retire_upload().unwrap().as_deref(), Some("uid-2"));
        // Complete there, with an `ETag` that is not this release's receipt.
        own.db()
            .insert(
                format!("etag {}", f.key("key", 2)),
                "\"9b2cf535f27731c974343645a3985328-2\"",
            )
            .unwrap();
        own.flush().unwrap();
        assert!(!legacy::receipt_is_its_own(own.db(), &f.key("key", 2)).unwrap());
    }
    wait_for_state_lock(&f.dir());
    let again = f.put("key", 2).unwrap();
    assert_eq!(again.path(), f.dir());
    assert_eq!(again.retired_uploads().unwrap(), ["uid-2"]);
    // Taken up for its retired upload, not for an `ETag` another release saved.
    assert_eq!(again.cached_etag().unwrap(), None);
    // One this release saves there is its own.
    again.save_etag("\"stored\"").unwrap();
    assert_eq!(again.cached_etag().unwrap().as_deref(), Some("\"stored\""));
}

/// An own state that an upload left before it saved anything does not hide the upload
/// saved in the pre-v2 state of the file: it is found again, until the own state holds
/// something (#123).
#[test]
fn an_empty_own_state_does_not_hide_a_saved_upload() {
    let f = Fixture::new();
    f.multipart("key", 2, false, false);
    wait_for_state_lock(&f.dir());
    let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
    let own_dir = own.path().to_owned();
    assert_ne!(own_dir, f.dir());
    drop(own);
    wait_for_state_lock(&own_dir);
    let again = f.put("key", 2).unwrap();
    assert_eq!(again.path(), f.dir());
    assert_eq!(again.upload_id().unwrap().as_deref(), Some("uid-2"));
    drop(again);
    wait_for_state_lock(&f.dir());
    // Once the own state holds an upload, it is the one.
    Db::own(&f.s3, "key", &f.hash, 2, f.home.path())
        .unwrap()
        .save_upload_id("uid-own")
        .unwrap();
    wait_for_state_lock(&own_dir);
    let own = f.put("key", 2).unwrap();
    assert_eq!(own.path(), own_dir);
    assert_eq!(own.upload_id().unwrap().as_deref(), Some("uid-own"));
}

/// What counts as a state that holds nothing: any record, part or tree entry is
/// something.
#[test]
fn a_state_holds_nothing_only_when_every_tree_is_empty() {
    let dir = tempdir().unwrap();
    let storage = open_state(dir.path()).unwrap();
    assert!(legacy::holds_nothing(&storage).unwrap());
    for tree in [
        crate::stream::db::DB_PARTS,
        crate::stream::db::DB_UPLOADED,
        crate::stream::db::DB_COMPLETED,
        crate::stream::db::DB_RETIRED,
        crate::stream::db::DB_RECEIPTS,
    ] {
        let t = storage.open_tree(tree).unwrap();
        t.insert("k", "v").unwrap();
        assert!(!legacy::holds_nothing(&storage).unwrap(), "{tree}");
        t.remove("k").unwrap();
    }
    storage.insert("k", "v").unwrap();
    assert!(!legacy::holds_nothing(&storage).unwrap());
}

/// A pre-v2 directory shared by two keys: the upload of `first` stopped, the one of
/// `second` completed (0.24.0 cleared the parts of both when it started), then a
/// single PUT of 0.24.0 stored `first` beside its upload. The directory is kept,
/// and its listing names the upload that may be open, not the completed one alone
/// (#124).
#[test]
fn a_shared_directory_lists_every_upload_that_may_be_open() {
    let f = Fixture::new();
    f.multipart("first", 1, false, false);
    f.multipart("second", 2, false, true);
    {
        let storage = open_state(&f.dir()).unwrap();
        storage.open_tree(DB_PARTS).unwrap().clear().unwrap();
        storage
            .insert(format!("etag {}", f.key("first", 1)), "\"plain\"")
            .unwrap();
        storage.flush().unwrap();
    }
    wait_for_state_lock(&f.dir());
    let entries = scan_streams(f.home.path()).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("{entries:?}");
    };
    assert_eq!(entry.status, StreamStatus::Broken, "{entry:?}");
    let reason = entry.error.as_deref().unwrap_or_default();
    assert!(reason.contains("uid-1"), "{reason}");
    assert_eq!(clean_streams(f.home.path()).unwrap().kept, [f.hash]);
}

/// An `ETag` that 0.25.0 or 0.26.0 copied from the pre-v2 state of the file into its
/// v2 state is forgotten when the v2 state is opened, and the file is uploaded again;
/// one this release saved there (its receipt) is kept, even when it is the same, and
/// so is one that is not the pre-v2 state's (#118).
#[test]
fn an_etag_copied_from_a_pre_v2_state_is_forgotten() {
    const COPIED: &str = "\"9b2cf535f27731c974343645a3985328-2\"";
    for (etag, receipt, kept, pre_v2_receipt) in [
        (COPIED, false, false, false),
        (COPIED, true, true, false),
        ("\"other\"", false, true, false),
        // Copied from this release's own receipt in the pre-v2 state: of its upload.
        (COPIED, false, true, true),
    ] {
        let f = Fixture::new();
        f.multipart("key", 2, false, true);
        if pre_v2_receipt {
            let storage = open_state(&f.dir()).unwrap();
            storage
                .open_tree(crate::stream::db::DB_RECEIPTS)
                .unwrap()
                .insert(f.key("key", 2).as_bytes(), COPIED)
                .unwrap();
            storage.flush().unwrap();
        }
        wait_for_state_lock(&f.dir());
        let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
        if receipt {
            own.save_etag(etag).unwrap();
        } else {
            // What 0.26.0 wrote: the `ETag` alone.
            own.db()
                .insert(format!("etag {}", own.state_key()), etag)
                .unwrap();
            own.flush().unwrap();
        }
        let own_dir = own.path().to_owned();
        drop(own);
        wait_for_state_lock(&own_dir);
        let db = f.put("key", 2).unwrap();
        assert_eq!(db.path(), own_dir, "{etag} {receipt}");
        assert_eq!(
            db.cached_etag().unwrap().as_deref(),
            kept.then_some(etag),
            "{etag} {receipt}"
        );
        if !kept {
            // Uploaded again, with the same bytes: the `ETag` is the same, and now
            // this release's own.
            db.save_etag(etag).unwrap();
            let path = db.path().to_owned();
            drop(db);
            wait_for_state_lock(&path);
            let again = f.put("key", 2).unwrap();
            assert_eq!(again.cached_etag().unwrap().as_deref(), Some(etag));
        }
    }
}

/// A pre-v2 state taken up for another route (one whose fields run together into the
/// same key, after 0.24.0 relabelled the metadata for it) is not taken up for its
/// receipt, and its retired upload is not asked about: they are of that route (#127).
/// One taken up for this route is, and its route stays the first one on record.
#[test]
fn a_pre_v2_state_is_taken_up_again_only_for_the_route_it_was_taken_up_for() {
    for (retired, ours) in [(false, true), (true, true), (false, false), (true, false)] {
        let f = Fixture::new();
        f.multipart("key", 2, false, false);
        wait_for_state_lock(&f.dir());
        let key = f.key("key", 2);
        {
            let own = f.put("key", 2).unwrap();
            assert_eq!(own.path(), f.dir());
            if retired {
                own.retire_upload().unwrap();
            } else {
                own.save_completion("uid-2", "\"stored\"").unwrap();
            }
            if !ours {
                own.db()
                    .open_tree(crate::stream::db::DB_ROUTES)
                    .unwrap()
                    .insert(key.as_bytes(), "v2-another-route")
                    .unwrap();
                own.flush().unwrap();
            }
        }
        wait_for_state_lock(&f.dir());
        let again = f.put("key", 2).unwrap();
        // A retired one is still taken up, as an upload its metadata names that is
        // not done: but its retired upload is not asked about.
        assert_eq!(
            again.path() == f.dir(),
            ours || retired,
            "retired {retired} ours {ours}"
        );
        if again.path() == f.dir() {
            assert_eq!(
                again.recorded_for(&f.s3).unwrap(),
                ours,
                "retired {retired}"
            );
            // Nothing of it is this client's to abort, retire or forget.
            assert_eq!(again.is_own(&f.s3), ours, "retired {retired}");
        }
        let path = again.path().to_owned();
        drop(again);
        wait_for_state_lock(&path);
        let storage = open_state(&f.dir()).unwrap();
        let route = storage
            .open_tree(crate::stream::db::DB_ROUTES)
            .unwrap()
            .get(key.as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(
            route.as_ref() == f.s3.upload_host().as_bytes(),
            ours,
            "the route on record is not replaced"
        );
    }
}

/// An upload retired in the pre-v2 state of a file, for this route, goes with the v2
/// state of the file once there is one, and is asked about there (#128); one retired
/// for another route stays where it is. A retirement stopped half way left the id
/// saved in the pre-v2 state too: it leaves with it, and is never resumed there.
#[test]
fn an_upload_retired_in_a_pre_v2_state_goes_with_the_v2_state() {
    for (ours, half) in [(true, false), (true, true), (false, false)] {
        let f = Fixture::new();
        f.multipart("key", 2, false, false);
        wait_for_state_lock(&f.dir());
        let key = f.key("key", 2);
        {
            let legacy = f.put("key", 2).unwrap();
            assert_eq!(legacy.path(), f.dir());
            legacy.retire_upload().unwrap();
            if half {
                legacy.save_upload_id("uid-2").unwrap();
            }
            // Retired for another key of the directory: it stays.
            legacy
                .db()
                .open_tree(crate::stream::db::DB_RETIRED)
                .unwrap()
                .insert("uid-other", "abcdefgh other 1")
                .unwrap();
            legacy.flush().unwrap();
            if !ours {
                legacy
                    .db()
                    .open_tree(crate::stream::db::DB_ROUTES)
                    .unwrap()
                    .insert(key.as_bytes(), "v2-another-route")
                    .unwrap();
                legacy.flush().unwrap();
            }
        }
        wait_for_state_lock(&f.dir());
        // A run of 0.26.0 made the v2 state of the route.
        let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
        own.save_upload_id("uid-own").unwrap();
        let own_dir = own.path().to_owned();
        drop(own);
        wait_for_state_lock(&own_dir);
        let db = f.put("key", 2).unwrap();
        assert_eq!(db.path(), own_dir);
        let taken: &[&str] = if ours { &["uid-2"] } else { &[] };
        assert_eq!(
            db.retired_uploads().unwrap(),
            taken,
            "ours {ours} half {half}"
        );
        assert_eq!(db.upload_id().unwrap().as_deref(), Some("uid-own"));
        drop(db);
        wait_for_state_lock(&own_dir);
        let legacy = open_state(&f.dir()).unwrap();
        let left = legacy::has_retired(&legacy, &key).unwrap();
        assert_eq!(left, !ours, "ours {ours} half {half}");
        assert!(legacy::has_retired(&legacy, "abcdefgh other 1").unwrap());
        if ours {
            assert_eq!(legacy.get(&key).unwrap(), None, "half {half}");
        }
    }
}

/// A single PUT of 0.26.0 stopped before it aborted the upload it replaced leaves the
/// upload saved beside its `ETag`, which is the one 0.24.0 saved for the same bytes:
/// when that `ETag` is forgotten as a copy (#118), the upload is marked to be aborted,
/// never resumed and completed over the object.
#[test]
fn an_upload_beside_a_forgotten_etag_is_to_be_aborted() {
    const ETAG: &str = "\"9b2cf535f27731c974343645a3985328-2\"";
    let f = Fixture::new();
    f.multipart("key", 2, false, true);
    wait_for_state_lock(&f.dir());
    let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
    own.save_upload_id("uid-own").unwrap();
    own.create_part(1, 0, PART_SIZE, None).unwrap();
    own.db()
        .insert(format!("etag {}", own.state_key()), ETAG)
        .unwrap();
    own.flush().unwrap();
    let own_dir = own.path().to_owned();
    drop(own);
    wait_for_state_lock(&own_dir);
    let db = f.put("key", 2).unwrap();
    assert_eq!(db.path(), own_dir);
    assert_eq!(db.cached_etag().unwrap(), None);
    assert_eq!(db.upload_id().unwrap().as_deref(), Some("uid-own"));
    assert!(db.abort_pending().unwrap());
}

/// While another s3m holds the pre-v2 state of the file, the v2 state is opened all
/// the same: an `ETag` there that may be a copy is not taken, and the retired uploads
/// wait for a later open (#118, #128). So too when its metadata names another key,
/// whose upload is not waited for.
#[test]
fn a_busy_pre_v2_state_does_not_stop_the_v2_state() {
    for named in ["key", "other"] {
        a_busy_pre_v2_state_named_for(named);
    }
}

fn a_busy_pre_v2_state_named_for(named: &str) {
    let f = Fixture::new();
    f.multipart("key", 2, false, true);
    // The metadata names the last key uploaded.
    f.multipart(named, 2, false, true);
    wait_for_state_lock(&f.dir());
    let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
    own.save_upload_id("uid-own").unwrap();
    own.db()
        .insert(format!("etag {}", own.state_key()), "\"other\"")
        .unwrap();
    own.flush().unwrap();
    let own_dir = own.path().to_owned();
    drop(own);
    wait_for_state_lock(&own_dir);
    // (A v2 state that holds nothing gives way to the pre-v2 one, which waits for the
    // s3m that holds it, as it always did.)
    let busy = open_state(&f.dir()).unwrap();
    let db = f.put("key", 2).unwrap();
    assert_eq!(db.path(), own_dir, "{named}");
    assert_eq!(db.cached_etag().unwrap(), None, "{named}");
    drop(busy);
}

/// A pre-v2 state taken up for an upload 0.24.0 left open beside the stored file
/// (#119) is recorded as taken up for this route (#127).
#[test]
fn a_state_taken_up_for_an_upload_left_open_records_its_route() {
    let f = Fixture::new();
    f.multipart("key", 2, false, false);
    let key = f.key("key", 2);
    {
        let storage = open_state(&f.dir()).unwrap();
        storage.insert(format!("etag {key}"), "\"single\"").unwrap();
        storage.flush().unwrap();
    }
    wait_for_state_lock(&f.dir());
    let db = f.put("key", 2).unwrap();
    assert_eq!(db.path(), f.dir());
    assert!(db.recorded_for(&f.s3).unwrap());
}

/// An own state that holds nothing takes nothing from the pre-v2 state of the file:
/// the retired uploads it would take would make it hold something, and hide the upload
/// this release saved in the pre-v2 state after it retired one there (#123, #128).
#[test]
fn an_empty_own_state_takes_no_retired_upload_and_hides_nothing() {
    let f = Fixture::new();
    f.multipart("key", 2, false, false);
    wait_for_state_lock(&f.dir());
    {
        // Taken up for this route; its upload retired and a new one saved there.
        let legacy = f.put("key", 2).unwrap();
        assert_eq!(legacy.path(), f.dir());
        assert_eq!(legacy.retire_upload().unwrap().as_deref(), Some("uid-2"));
        legacy.save_upload_id("uid-new").unwrap();
        legacy.flush().unwrap();
    }
    wait_for_state_lock(&f.dir());
    // An upload of the route stopped before it saved anything.
    let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
    let own_dir = own.path().to_owned();
    drop(own);
    wait_for_state_lock(&own_dir);
    let db = f.put("key", 2).unwrap();
    assert_eq!(db.path(), f.dir());
    assert_eq!(db.upload_id().unwrap().as_deref(), Some("uid-new"));
    assert_eq!(db.retired_uploads().unwrap(), ["uid-2"]);
    drop(db);
    wait_for_state_lock(&f.dir());
    let own = open_state(&own_dir).unwrap();
    assert!(legacy::holds_nothing(&own).unwrap());
}

/// A forgotten `ETag` takes the completed upload saved beside it (what 0.26.0 left of
/// a multipart upload it completed) with it: the next upload starts anew, and does not
/// fail resuming an upload that is done (#118).
#[test]
fn a_forgotten_etag_takes_its_completed_upload_with_it() {
    const COPIED: &str = "\"9b2cf535f27731c974343645a3985328-2\"";
    let f = Fixture::new();
    f.multipart("key", 2, false, true);
    wait_for_state_lock(&f.dir());
    let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
    own.save_upload_id("uid-done").unwrap();
    own.db()
        .insert(format!("checksum {}", own.state_key()), "")
        .unwrap();
    own.db()
        .open_tree(crate::stream::db::DB_COMPLETED)
        .unwrap()
        .insert(own.state_key().as_bytes(), "uid-done")
        .unwrap();
    own.db()
        .insert(format!("etag {}", own.state_key()), COPIED)
        .unwrap();
    own.flush().unwrap();
    let own_dir = own.path().to_owned();
    drop(own);
    wait_for_state_lock(&own_dir);
    let db = f.put("key", 2).unwrap();
    assert_eq!(db.path(), own_dir);
    assert_eq!(db.cached_etag().unwrap(), None);
    assert_eq!(db.upload_id().unwrap(), None);
    assert!(!db.abort_pending().unwrap());
    assert!(
        !db.db()
            .contains_key(format!("checksum {}", db.state_key()))
            .unwrap()
    );
    assert_eq!(
        db.db()
            .open_tree(crate::stream::db::DB_COMPLETED)
            .unwrap()
            .get(db.state_key().as_bytes())
            .unwrap(),
        None
    );
}

/// Every put of a file opens the pre-v2 state of the file for a moment: one that is
/// held a moment for another key is waited for, as for the key's own, and an `ETag`
/// that is not a copy of it is kept (#118).
#[test]
fn a_pre_v2_state_held_a_moment_for_another_key_is_waited_for() {
    let f = Fixture::new();
    f.multipart("key", 2, false, true);
    f.multipart("other", 2, false, true);
    wait_for_state_lock(&f.dir());
    let own = Db::own(&f.s3, "key", &f.hash, 2, f.home.path()).unwrap();
    own.db()
        .insert(format!("etag {}", own.state_key()), "\"own\"")
        .unwrap();
    own.flush().unwrap();
    let own_dir = own.path().to_owned();
    drop(own);
    wait_for_state_lock(&own_dir);
    let held = open_state(&f.dir()).unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(60));
        drop(held);
    });
    let db = f.put("key", 2).unwrap();
    release.join().unwrap();
    assert_eq!(db.path(), own_dir);
    assert_eq!(db.cached_etag().unwrap().as_deref(), Some("\"own\""));
}
