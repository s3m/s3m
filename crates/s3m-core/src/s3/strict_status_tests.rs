use super::{Credentials, Region, S3};
use crate::s3::{
    actions::{DeleteObject, GetObject, HeadObject},
    options::RequestOptions,
};
use anyhow::{Result, bail, ensure};
use secrecy::SecretString;

fn client(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

async fn head_answered(status: usize) -> Result<(mockito::ServerGuard, S3)> {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("HEAD", "/bucket/key")
        .with_status(status)
        .with_header("etag", "\"e\"")
        .with_header("last-modified", "Wed, 09 Dec 2026 00:00:00 GMT")
        .create_async()
        .await;
    let s3 = client(server.url());
    Ok((server, s3))
}

/// A `202 Accepted` with every header of a stored object is taken by a client
/// as it is, and refused by a strict one: it says the request was received.
#[tokio::test]
async fn a_strict_client_refuses_a_2xx_the_operation_does_not_document() -> Result<()> {
    let (_server, s3) = head_answered(202).await?;
    ensure!(HeadObject::new("key", None).request(&s3).await.is_ok());

    let strict = s3.strict_status();
    let Err(error) = HeadObject::new("key", None).request(&strict).await else {
        bail!("a strict client took a 202");
    };
    ensure!(error.to_string().contains("202"), "{error}");

    // The setting survives a change of route.
    let direct = strict.without_proxy();
    ensure!(HeadObject::new("key", None).request(&direct).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_strict_client_takes_200() -> Result<()> {
    let (_server, s3) = head_answered(200).await?;
    let headers = HeadObject::new("key", None)
        .request(&s3.strict_status())
        .await?;
    ensure!(headers.get("etag").map(String::as_str) == Some("\"e\""));
    Ok(())
}

/// `204` is a DELETE's answer, and nothing else's.
#[tokio::test]
async fn a_strict_client_takes_204_only_for_a_delete() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("DELETE", "/bucket/key")
        .with_status(204)
        .create_async()
        .await;
    let s3 = client(server.url()).strict_status();
    DeleteObject::new("key").request(&s3).await?;

    let (_server, s3) = head_answered(204).await?;
    ensure!(
        HeadObject::new("key", None)
            .request(&s3.strict_status())
            .await
            .is_err(),
        "a strict client took a 204 to a HEAD"
    );
    Ok(())
}

/// `206` is the answer to a ranged GET, and not to a whole one.
#[tokio::test]
async fn a_strict_client_takes_206_only_for_a_ranged_get() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("GET", "/bucket/key")
        .match_header("range", "bytes=0-2")
        .with_status(206)
        .with_header("content-range", "bytes 0-2/10")
        .with_body("abc")
        .create_async()
        .await;
    server
        .mock("GET", "/bucket/key")
        .match_header("range", mockito::Matcher::Missing)
        .with_status(206)
        .with_body("abc")
        .create_async()
        .await;
    let s3 = client(server.url()).strict_status();
    let ranged = GetObject::new("key", None)
        .range(0..3)?
        .request(&s3, &RequestOptions::default())
        .await?;
    ensure!(ranged.status() == 206);
    ensure!(
        GetObject::new("key", None)
            .request(&s3, &RequestOptions::default())
            .await
            .is_err(),
        "a strict client took a 206 to a whole GET"
    );
    Ok(())
}

/// A part of a multipart object is a part of it: a strict client takes the
/// 206 of a GET or a HEAD that asks for one (`partNumber`), and still refuses
/// a 206 to a whole HEAD.
#[tokio::test]
async fn a_strict_client_takes_206_for_a_part() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let part = mockito::Matcher::UrlEncoded("partNumber".into(), "2".into());
    server
        .mock("GET", "/bucket/key")
        .match_query(part.clone())
        .with_status(206)
        .with_header("content-range", "bytes 5-9/10")
        .with_body("fghij")
        .create_async()
        .await;
    for query in [part, mockito::Matcher::Missing] {
        server
            .mock("HEAD", "/bucket/key")
            .match_query(query)
            .with_status(206)
            .with_header("etag", "\"e-2\"")
            .with_header("content-length", "5")
            .with_header("last-modified", "Wed, 09 Dec 2026 00:00:00 GMT")
            .create_async()
            .await;
    }
    let s3 = client(server.url()).strict_status();

    let mut get = GetObject::new("key", None);
    get.part_number = Some("2".into());
    ensure!(get.request(&s3, &RequestOptions::default()).await?.status() == 206);

    let mut head = HeadObject::new("key", None);
    head.part_number = Some("2".into());
    head.request(&s3).await?;
    ensure!(
        HeadObject::new("key", None).request(&s3).await.is_err(),
        "a strict client took a 206 to a whole HEAD"
    );
    Ok(())
}
