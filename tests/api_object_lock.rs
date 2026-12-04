//! Library-API test: proves a third-party consumer (e.g. the `backup` tool) can
//! drive S3 Object Lock end-to-end through the **public `s3m_core` API alone** —
//! no CLI types. Every call below goes through `s3m_core::*`.
//!
//! The `RustFS` container harness only provides an endpoint + credentials; the S3
//! client and all Object Lock operations are built purely from `s3m_core`.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::uninlined_format_args,
    clippy::missing_panics_doc
)]

mod common;

use common::{RustFSContext, create_test_file_with_content};
use s3m_core::{
    Credentials, ObjectLock, ObjectLockMode, Region, RequestOptions, S3,
    s3::actions::{
        CreateBucket, DeleteBucket, DeleteObjects, GetObjectLegalHold, GetObjectLockConfiguration,
        GetObjectRetention, ListObjectVersions, ObjectIdentifier, PutObject, PutObjectLegalHold,
        PutObjectLockConfiguration, PutObjectRetention,
    },
};
use secrecy::SecretString;
use std::time::{SystemTime, UNIX_EPOCH};

fn client(rustfs: &RustFSContext, bucket: &str) -> S3 {
    let credentials = Credentials::new(
        rustfs.access_key(),
        &SecretString::new(rustfs.secret_key().to_string().into()),
    );
    let region = Region::custom("us-east-1", rustfs.endpoint().to_string());
    S3::new(&credentials, &region, Some(bucket.to_string()), false)
}

#[tokio::test]
async fn test_object_lock_via_public_api() {
    let rustfs = RustFSContext::get_or_start().await;
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time must be after the Unix epoch")
        .as_nanos();
    let bucket = format!("api-objlock-{}-{unique}", std::process::id());
    let s3 = client(&rustfs, &bucket);

    // 1. Enable Object Lock at bucket creation (also enables versioning).
    CreateBucket::new("private", true)
        .request(&s3)
        .await
        .expect("create object-lock bucket");

    // 2. Upload an object carrying retention via the PutObject action. The
    //    same ObjectLock can also ride on RequestOptions::object_lock when going
    //    through the streaming engine.
    let file = create_test_file_with_content(1024, "API_OL_");
    let object_lock = ObjectLock {
        retention: Some((
            ObjectLockMode::Governance,
            "2099-01-01T00:00:00Z".to_string(),
        )),
        legal_hold: None,
    };
    PutObject::new(
        "locked.dat",
        file.path(),
        None,
        None,
        None,
        None,
        Some(object_lock),
    )
    .request(&s3, RequestOptions::new())
    .await
    .expect("put object with retention");

    // 3. Read the per-object retention back.
    let retention = GetObjectRetention::new("locked.dat", None)
        .request(&s3)
        .await
        .expect("get object retention");
    assert_eq!(retention.mode.as_deref(), Some("GOVERNANCE"));

    // 3b. Set retention on a second object explicitly via PutObjectRetention.
    let file2 = create_test_file_with_content(512, "API_OL2_");
    PutObject::new("explicit.dat", file2.path(), None, None, None, None, None)
        .request(&s3, RequestOptions::new())
        .await
        .expect("put plain object");
    PutObjectRetention::new(
        "explicit.dat",
        ObjectLockMode::Governance,
        "2099-01-01T00:00:00Z".to_string(),
        None,
        false,
    )
    .request(&s3)
    .await
    .expect("put object retention");
    let explicit = GetObjectRetention::new("explicit.dat", None)
        .request(&s3)
        .await
        .expect("get explicit retention");
    assert_eq!(explicit.mode.as_deref(), Some("GOVERNANCE"));

    // 4. Bucket-level default retention round-trip.
    PutObjectLockConfiguration::new(ObjectLockMode::Governance, Some(1), None)
        .request(&s3)
        .await
        .expect("put bucket object-lock configuration");
    let config = GetObjectLockConfiguration::new()
        .request(&s3)
        .await
        .expect("get bucket object-lock configuration");
    let default_retention = config
        .rule
        .expect("rule")
        .default_retention
        .expect("default retention");
    assert_eq!(default_retention.mode.as_deref(), Some("GOVERNANCE"));
    assert_eq!(default_retention.days, Some(1));

    // 5. Per-object legal hold round-trip.
    PutObjectLegalHold::new("locked.dat", true, None)
        .request(&s3)
        .await
        .expect("legal hold on");
    let hold = GetObjectLegalHold::new("locked.dat", None)
        .request(&s3)
        .await
        .expect("get legal hold");
    assert_eq!(hold.status.as_deref(), Some("ON"));

    PutObjectLegalHold::new("locked.dat", false, None)
        .request(&s3)
        .await
        .expect("legal hold off");
    let released = GetObjectLegalHold::new("locked.dat", None)
        .request(&s3)
        .await
        .expect("get released legal hold");
    assert_eq!(released.status.as_deref(), Some("OFF"));

    // 6. Retained versions refuse deletion until the GOVERNANCE bypass is sent;
    //    then the bucket can be removed.
    remove_retained_versions(&s3).await;
}

async fn remove_retained_versions(s3: &S3) {
    let mut retained: Vec<ObjectIdentifier> = ListObjectVersions::new("")
        .request(s3)
        .await
        .expect("list object versions")
        .versions
        .into_iter()
        .map(|version| ObjectIdentifier {
            key: version.key,
            version_id: Some(version.version_id),
        })
        .collect();
    retained.sort_by(|a, b| a.key.cmp(&b.key));
    let keys: Vec<&str> = retained.iter().map(|object| object.key.as_str()).collect();
    assert_eq!(keys, ["explicit.dat", "locked.dat"]);

    let refused = DeleteObjects::new(retained.clone(), false)
        .request(s3)
        .await
        .expect("delete without bypass returns per-key results");
    assert_eq!(refused.errors.len(), 2, "{refused:?}");
    assert!(refused.deleted.is_empty(), "{refused:?}");

    let removed = DeleteObjects::new(retained, false)
        .bypass_governance(true)
        .request(s3)
        .await
        .expect("delete with governance bypass");
    assert!(removed.errors.is_empty(), "{removed:?}");
    assert_eq!(removed.deleted.len(), 2, "{removed:?}");
    DeleteBucket::new()
        .request(s3)
        .await
        .expect("delete emptied bucket");
}
