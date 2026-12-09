//! `S3::without_proxy` in a process whose environment names a proxy for every
//! scheme. The test runs its own binary again with that environment, so that
//! no other test sees it and nothing is set at run time.

use anyhow::{Result, ensure};
use s3m_core::s3::{Credentials, Region, S3, actions::HeadObject};
use secrecy::SecretString;
use std::{
    io::ErrorKind,
    io::Read,
    net::TcpListener,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

/// Set in the environment of the process that runs the requests.
const CHILD: &str = "S3M_TEST_WITHOUT_PROXY_CHILD";
const NAME: &str = "a_client_without_proxy_ignores_the_proxy_environment";

fn s3(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
}

/// The proxy only counts the connections it gets, and drops them: a request
/// sent through it fails.
#[test]
fn a_client_without_proxy_ignores_the_proxy_environment() -> Result<()> {
    if std::env::var_os(CHILD).is_some() {
        return requests();
    }
    let proxy = TcpListener::bind("127.0.0.1:0")?;
    proxy.set_nonblocking(true)?;
    let proxy_url = format!("http://{}", proxy.local_addr()?);
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args([NAME, "--exact", "--test-threads=1"])
        .env(CHILD, "1");
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ] {
        command.env(name, &proxy_url);
    }
    // Nothing that turns the environment's proxy off: no NO_PROXY, and no
    // REQUEST_METHOD (a CGI environment, where the system proxy is not read).
    command
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env_remove("REQUEST_METHOD")
        .stdout(Stdio::piped());
    let mut child = command.spawn()?;

    let deadline = Instant::now() + Duration::from_secs(120);
    let mut seen = 0_u32;
    let status = loop {
        match proxy.accept() {
            Ok(_) => seen += 1,
            Err(err) if err.kind() == ErrorKind::WouldBlock => {}
            Err(err) => return Err(err.into()),
        }
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() > deadline {
            child.kill()?;
            anyhow::bail!("the requests did not finish");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    while proxy.accept().is_ok() {
        seen += 1;
    }
    let mut output = String::new();
    if let Some(mut stdout) = child.stdout.take() {
        stdout.read_to_string(&mut output)?;
    }
    ensure!(status.success(), "the requests failed: {status}\n{output}");
    // The client made as usual did go through the proxy: the environment was
    // in effect.
    ensure!(seen >= 1, "the proxy saw no connection");
    Ok(())
}

/// In the process with the proxy environment.
fn requests() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let mut server = mockito::Server::new_async().await;
        let head = server
            .mock("HEAD", "/bucket/key")
            .with_header("etag", "\"e\"")
            .expect(1)
            .create_async()
            .await;
        let get = server.mock("GET", "/direct").expect(1).create_async().await;

        // The managed transport and the reqwest client both reach the origin
        // (through the proxy, they would fail).
        let direct = s3(server.url()).without_proxy();
        HeadObject::new("key", None).request(&direct).await?;
        direct
            .client()
            .get(format!("{}/direct", server.url()))
            .send()
            .await?
            .error_for_status()?;
        head.assert_async().await;
        get.assert_async().await;

        // An https request opens its connection at the origin, not a CONNECT
        // at the proxy.
        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let https = s3(format!("https://{}", origin.local_addr()?)).without_proxy();
        let attempt =
            tokio::spawn(async move { HeadObject::new("key", None).request(&https).await });
        let reached = tokio::time::timeout(Duration::from_secs(10), origin.accept()).await;
        attempt.abort();
        ensure!(
            matches!(reached, Ok(Ok(_))),
            "the https request did not reach the origin"
        );

        // A client made as usual goes through the proxy, which drops it.
        ensure!(
            HeadObject::new("key", None)
                .request(&s3(server.url()))
                .await
                .is_err(),
            "the usual client did not go through the proxy"
        );
        Ok(())
    })
}
