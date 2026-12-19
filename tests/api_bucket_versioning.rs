//! Library-API test of `GetBucketVersioning` through the public `s3m_core` API
//! alone, against `RustFS`: what a tool that reports how a bucket protects what
//! is written to it relies on (#131).

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::missing_panics_doc
)]

mod common;

use common::{RustFSContext, owned_bucket::OwnedBucket};
use reqwest::Method;
use s3m_core::{
    Credentials, Region, S3,
    s3::{
        actions::{Action, CreateBucket, GetBucketVersioning},
        responses::VersioningStatus,
        tools,
    },
};
use secrecy::SecretString;
use std::collections::BTreeMap;

fn client(rustfs: &RustFSContext, bucket: &str) -> S3 {
    let credentials = Credentials::new(
        rustfs.access_key(),
        &SecretString::new(rustfs.secret_key().to_string().into()),
    );
    let region = Region::custom("us-east-1", rustfs.endpoint().to_string());
    S3::new(&credentials, &region, Some(bucket.to_string()), false)
}

/// `PutBucketVersioning`, which s3m-core does not have: the test sets the
/// state it reads back.
/// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html>
struct PutBucketVersioning;

impl Action for PutBucketVersioning {
    fn headers(&self) -> Option<BTreeMap<&str, &str>> {
        None
    }

    fn http_method(&self) -> s3m_core::Result<Method> {
        Ok(Method::PUT)
    }

    fn query_pairs(&self) -> Option<BTreeMap<&str, &str>> {
        Some(BTreeMap::from([("versioning", "")]))
    }

    fn path(&self) -> Option<Vec<&str>> {
        None
    }
}

async fn set_versioning(s3: &S3, status: &str) {
    let body = format!(
        "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Status>{status}</Status></VersioningConfiguration>"
    );
    let md5 = md5::compute(body.as_bytes());
    let (url, headers) = PutBucketVersioning
        .sign(
            s3,
            &tools::sha256_digest(&body),
            Some(md5.as_ref()),
            Some(body.len()),
        )
        .expect("sign PutBucketVersioning");
    let mut request = reqwest::Client::new().put(url).body(body);
    for (name, value) in &headers {
        request = request.header(name, value);
    }
    let response = request.send().await.expect("send PutBucketVersioning");
    let status_code = response.status();
    assert!(
        status_code.is_success(),
        "{status_code}: {}",
        response.text().await.unwrap_or_default()
    );
}

async fn versioning(s3: &S3) -> Option<VersioningStatus> {
    GetBucketVersioning::new()
        .request(s3)
        .await
        .expect("get the bucket versioning")
        .status
}

/// A new bucket's versioning is unset; then enabled, then suspended, as it is
/// set; and a bucket made with Object Lock has it enabled (#131).
#[tokio::test]
async fn the_versioning_of_a_bucket_is_read() {
    let rustfs = RustFSContext::get_or_start().await;
    let plain = OwnedBucket::create(&rustfs, "versioning").await;
    let s3 = client(&rustfs, &plain.name);
    assert_eq!(versioning(&s3).await, None);

    set_versioning(&s3, "Enabled").await;
    assert_eq!(versioning(&s3).await, Some(VersioningStatus::Enabled));

    set_versioning(&s3, "Suspended").await;
    assert_eq!(versioning(&s3).await, Some(VersioningStatus::Suspended));

    let locked = OwnedBucket::new(&rustfs, "versioning-lock");
    let s3 = client(&rustfs, &locked.name);
    CreateBucket::new("private", true)
        .request(&s3)
        .await
        .expect("create a bucket with Object Lock");
    assert_eq!(versioning(&s3).await, Some(VersioningStatus::Enabled));
}
