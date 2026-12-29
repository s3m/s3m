use super::{Credentials, Region, S3, Transport};
use crate::s3::actions::HeadObject;
use anyhow::{Result, ensure};
use hyper_util::client::proxy::matcher::Matcher;
use secrecy::SecretString;
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::timeout};

fn tls() -> Result<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth())
}

/// A client that would send everything through a proxy connects directly once
/// it is made `without_proxy`: the request reaches the endpoint, and the proxy
/// sees nothing.
#[tokio::test]
async fn a_client_without_proxy_connects_directly() -> Result<()> {
    let proxy = TcpListener::bind("127.0.0.1:0").await?;
    let mut server = mockito::Server::new_async().await;
    let head = server
        .mock("HEAD", "/bucket/key")
        .with_header("etag", "\"e\"")
        .expect(1)
        .create_async()
        .await;
    let proxied = || -> Result<S3> {
        let mut s3 = S3::new(
            &Credentials::new("test", &SecretString::new("test".into())),
            &Region::custom("test", server.url()),
            Some("bucket".into()),
            false,
        );
        let all = Matcher::builder()
            .all(format!("http://{}", proxy.local_addr()?))
            .build_lossy();
        s3.set_test_transport(Transport::build(tls()?, all));
        Ok(s3)
    };

    // As built, the request goes to the proxy (which answers nothing).
    let through = proxied()?;
    let sent = tokio::spawn(async move { HeadObject::new("key", None).request(&through).await });
    let reached = timeout(Duration::from_secs(10), proxy.accept()).await;
    ensure!(matches!(reached, Ok(Ok(_))), "the proxy was not used");
    drop(reached);
    let _ = sent.await;

    let direct = proxied()?.without_proxy();
    let headers = HeadObject::new("key", None).request(&direct).await?;
    ensure!(headers.get("etag").map(String::as_str) == Some("\"e\""));
    head.assert_async().await;
    ensure!(
        timeout(Duration::from_millis(200), proxy.accept())
            .await
            .is_err(),
        "the proxy was used"
    );
    Ok(())
}
