use crate::s3::{
    Credentials, Region, S3,
    actions::{ListBuckets, ListObjectsV2},
};
use anyhow::{Result, ensure};
use secrecy::SecretString;

const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";
const PAGE: &str = "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
    <Name>bucket</Name><IsTruncated>false</IsTruncated><MaxKeys>1000</MaxKeys>\
    <KeyCount>0</KeyCount></ListBucketResult>";

fn loopback_s3(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

/// The answer of `ListObjectsV2` to a `200` with `body`.
async fn listing(
    body: String,
) -> Result<crate::s3::error::Result<crate::s3::responses::ListBucketResult>> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let get = server
        .mock("GET", mockito::Matcher::Any)
        .with_body(body)
        .create_async()
        .await;
    let answer = ListObjectsV2::default().request(&s3).await;
    get.assert_async().await;
    Ok(answer)
}

/// A document type with an internal subset can give an element a namespace that
/// is not written on it (an attribute default), so no answer with one is read (#133).
#[tokio::test]
async fn a_document_type_with_an_internal_subset_is_refused() -> Result<()> {
    let subset = "<!DOCTYPE ListBucketResult [<!ATTLIST IsTruncated xmlns CDATA \"urn:other\">]>";
    let refused = listing(format!("{DECLARATION}{subset}{PAGE}")).await?;
    ensure!(
        refused
            .as_ref()
            .err()
            .is_some_and(|error| error.to_string().contains("internal subset")),
        "{refused:?}"
    );

    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let get = server
        .mock("GET", mockito::Matcher::Any)
        .with_body(format!(
            "{DECLARATION}<!DOCTYPE ListAllMyBucketsResult [<!ENTITY x \"y\">]>\
             <ListAllMyBucketsResult><Buckets/></ListAllMyBucketsResult>"
        ))
        .create_async()
        .await;
    let buckets = ListBuckets::default().request(&s3).await;
    get.assert_async().await;
    ensure!(buckets.is_err(), "{buckets:?}");
    Ok(())
}

/// A document type without an internal subset (a system identifier, or a name
/// alone) reads as it did before.
#[tokio::test]
async fn a_document_type_without_an_internal_subset_is_read() -> Result<()> {
    for doctype in [
        "<!DOCTYPE ListBucketResult>",
        "<!DOCTYPE ListBucketResult SYSTEM \"s3[1].dtd\">",
    ] {
        let page = listing(format!("{DECLARATION}{doctype}{PAGE}")).await?;
        ensure!(
            page.as_ref().is_ok_and(|page| page.name == "bucket"),
            "{doctype}: {page:?}"
        );
    }
    Ok(())
}
