use super::{UploadRequest, upload};
use crate::{
    s3::{
        Credentials, Error, Region, RequestOptions, S3,
        actions::PutObject,
        request::{
            TEST_IDLE_TIMEOUT, TEST_QUEUE_UNAVAILABLE, TEST_RESOLVE, TEST_UPLOAD_TRACE, Transport,
        },
    },
    stream::db::Db,
};
use anyhow::{Context, Result, ensure};
use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use secrecy::SecretString;
use std::{
    cell::{Cell, RefCell},
    io::{self, Write as _},
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc::unbounded_channel,
    time::{Instant, timeout},
};
use tokio_rustls::TlsAcceptor;

const ETAG: &str = "\"stored\"";
const KEY: &str = "key";
const DEADLINE: Duration = Duration::from_secs(10);
const READ_IDLE: Duration = Duration::from_millis(500);
const STALLED_SERVICE_UNAVAILABLE: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 100\r\n\r\n<Error>";

struct Fixture {
    _dir: TempDir,
    file: PathBuf,
    file_blake3: String,
    size: u64,
    s3: S3,
    db: Db,
}

impl Fixture {
    fn new(endpoint: String, body: &[u8]) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("body");
        std::fs::write(&file, body)?;
        let file_blake3 = blake3::hash(body).to_hex().to_string();
        let s3 = S3::new(
            &Credentials::new("test-access", &SecretString::new("test-secret".into())),
            &Region::custom("us-east-1", endpoint),
            Some("bucket".into()),
            false,
        );
        let db = Db::new(&s3, KEY, &file_blake3, 0, dir.path())?;
        Ok(Self {
            _dir: dir,
            file,
            file_blake3,
            size: body.len() as u64,
            s3,
            db,
        })
    }

    fn request(&self) -> UploadRequest<'_> {
        UploadRequest {
            s3: &self.s3,
            key: KEY,
            file: &self.file,
            file_size: self.size,
            file_mtime: None,
            file_blake3: &self.file_blake3,
            sdb: &self.db,
            acl: None,
            meta: None,
            quiet: true,
            additional_checksum: None,
            globals: RequestOptions {
                retries: 2,
                ..RequestOptions::default()
            },
        }
    }
}

async fn read_put_headers(listener: &TcpListener) -> Result<BufReader<TcpStream>> {
    let (socket, _) = listener.accept().await?;
    read_headers(socket).await
}

/// A loopback listener whose accepted sockets advertise a small receive window, so an
/// upload to a slow reader waits in the client's send queue, where s3m sees it drain.
/// Without it, macOS loopback buffers a whole MiB on the receiving side at once, and the
/// client can't tell a slow reader from a stuck one (the documented limit).
fn small_window_listener() -> Result<TcpListener> {
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)?;
    socket.set_recv_buffer_size(4096)?;
    socket.bind(&std::net::SocketAddr::from(([127, 0, 0, 1], 0)).into())?;
    socket.listen(16)?;
    socket.set_nonblocking(true)?;
    Ok(TcpListener::from_std(socket.into())?)
}

async fn read_headers<T: AsyncRead + Unpin>(socket: T) -> Result<BufReader<T>> {
    let mut socket = BufReader::new(socket);
    let mut line = String::new();
    socket.read_line(&mut line).await?;
    assert_eq!(line, "PUT /bucket/key HTTP/1.1\r\n");
    loop {
        line.clear();
        ensure!(
            socket.read_line(&mut line).await? != 0,
            "incomplete PUT headers"
        );
        if line == "\r\n" {
            return Ok(socket);
        }
    }
}

async fn reply_stored(mut socket: impl AsyncWrite + Unpin) -> Result<()> {
    let reply = format!("HTTP/1.1 200 OK\r\nETag: {ETAG}\r\nContent-Length: 0\r\n\r\n");
    socket.write_all(reply.as_bytes()).await?;
    Ok(())
}

async fn read_test_put(listener: &TcpListener) -> Result<BufReader<TcpStream>> {
    let mut socket = read_put_headers(listener).await?;
    let mut bytes = [0; 4];
    socket.read_exact(&mut bytes).await?;
    assert_eq!(&bytes, b"body");
    Ok(socket)
}

async fn retry_after_response_stalls(reply: Option<&'static [u8]>) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), b"body")?;
    let server = tokio::spawn(async move {
        let mut first = read_test_put(&listener).await?;
        if let Some(reply) = reply {
            first.write_all(reply).await?;
        }
        let second = read_test_put(&listener).await?;
        reply_stored(second).await?;
        drop(first);
        Ok::<_, anyhow::Error>(())
    });

    let result = timeout(
        DEADLINE,
        TEST_IDLE_TIMEOUT.scope(READ_IDLE, upload(fixture.request())),
    )
    .await
    .context("PUT must retry a stalled response before the test watchdog")
    .and_then(|result| result);
    if result.is_err() {
        server.abort();
    }
    let report = result?;
    server.await??;
    assert_eq!(report, format!("ETag: {ETAG}\n"));
    assert_eq!(fixture.db.cached_etag()?.as_deref(), Some(ETAG));
    Ok(())
}

#[tokio::test]
async fn timeout_retries_put_when_the_server_sends_no_headers() -> Result<()> {
    retry_after_response_stalls(None).await
}

#[tokio::test]
async fn timeout_retries_put_when_a_503_body_stalls() -> Result<()> {
    retry_after_response_stalls(Some(STALLED_SERVICE_UNAVAILABLE)).await
}

#[tokio::test]
async fn timeout_preserves_the_status_of_a_stalled_error_body() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = listener.local_addr()?;
    let fixture = Fixture::new(format!("http://{endpoint}"), b"body")?;
    let server = async {
        let mut socket = read_test_put(&listener).await?;
        socket.write_all(STALLED_SERVICE_UNAVAILABLE).await?;
        std::future::pending::<Result<()>>().await
    };
    let mut request = fixture.request();
    request.globals.retries = 1;
    let result = tokio::select! {
        result = timeout(DEADLINE, TEST_IDLE_TIMEOUT.scope(READ_IDLE, upload(request))) => {
            result.context("a stalled 503 body must fail before the test watchdog")?
        }
        result = server => { result?; anyhow::bail!("the server stopped stalling the body") }
    };
    let error = result.err().context("the PUT must fail with HTTP 503")?;
    assert_eq!(
        error.downcast_ref::<Error>().and_then(Error::status),
        Some(503),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains(&format!("Timed out reading response body from {endpoint}")),
        "the stalled error body must identify its endpoint and port: {error}"
    );
    assert!(fixture.db.cached_etag()?.is_none());
    Ok(())
}

#[tokio::test]
async fn timeout_allows_a_slow_receiver_to_drain_the_buffered_put_tail() -> Result<()> {
    // macOS loopback ignores the small receive buffer (CI measured 326,640 bytes), so the
    // receiver works through ~320 KiB the client can't see, then the window reopens in a
    // burst: at ~200 KiB/s the client's send queue stays flat for up to ~1.6 s. The idle
    // budget must exceed that burst, and the transfer must outlast the budget, for the test
    // to show that send-queue drain keeps the upload alive.
    slow_receiver(
        2 * 1024 * 1024,
        1024,
        Duration::from_millis(5),
        Duration::from_secs(4),
    )
    .await
}

#[tokio::test]
async fn timeout_allows_a_slow_receiver_without_queue_statistics() -> Result<()> {
    TEST_QUEUE_UNAVAILABLE
        .scope(
            (),
            slow_receiver(48 * 1024, 512, Duration::from_millis(40), READ_IDLE),
        )
        .await
        .context("a failed queue sample must allow a slowly draining upload to finish")
}

#[derive(Default)]
struct SlowReceiverStats {
    recv_buffer: OnceLock<io::Result<usize>>,
    body_read: AtomicUsize,
}

async fn slow_receiver(size: usize, chunk: usize, delay: Duration, idle: Duration) -> Result<()> {
    let listener = small_window_listener()?;
    let payload = vec![42; size];
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), &payload)?;
    let receiver = Arc::new(SlowReceiverStats::default());
    let server_stats = Arc::clone(&receiver);
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let _ = server_stats
            .recv_buffer
            .set(socket2::SockRef::from(&socket).recv_buffer_size());
        let mut socket = read_headers(socket).await?;
        let mut block = vec![0; chunk];
        for expected in payload.chunks_exact(chunk) {
            tokio::time::sleep(delay).await;
            socket.read_exact(&mut block).await?;
            server_stats.body_read.fetch_add(chunk, Ordering::Relaxed);
            assert_eq!(block, expected);
        }
        reply_stored(socket).await
    });

    let start = Instant::now();
    let mut request = fixture.request();
    request.globals.retries = 1;
    let (result, samples) = TEST_UPLOAD_TRACE
        .scope((start, RefCell::default()), async {
            let result = timeout(
                Duration::from_secs(30),
                TEST_IDLE_TIMEOUT.scope(idle, upload(request)),
            )
            .await
            .context("the slow loopback receiver must finish within the watchdog")
            .and_then(|result| result);
            (
                result,
                TEST_UPLOAD_TRACE.with(|(_, samples)| samples.take()),
            )
        })
        .await;
    if result.is_err() {
        server.abort();
    }
    let diagnostics = || {
        let body_read = receiver.body_read.load(Ordering::Relaxed);
        let recv_buffer = receiver.recv_buffer.get();
        format!(
            "server_body_read={body_read}/{size} bytes, accepted SO_RCVBUF={recv_buffer:?}\n{}",
            samples.join("\n")
        )
    };
    let report = result
        .context("TCP send queue progress must keep the PUT alive")
        .with_context(diagnostics)?;
    server
        .await
        .with_context(diagnostics)?
        .with_context(diagnostics)?;
    assert!(start.elapsed() > idle, "{}", diagnostics());
    assert_eq!(report, format!("ETag: {ETAG}\n"), "{}", diagnostics());
    Ok(())
}

#[tokio::test]
async fn timeout_retries_a_put_when_the_receiver_stops_reading() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let payload = vec![42; 16 * 1024 * 1024];
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), &payload)?;
    let server = tokio::spawn(async move {
        // Keep the first TCP connection open without consuming its request body.
        let first = read_put_headers(&listener).await?;
        let mut second = read_put_headers(&listener).await?;
        let mut received = vec![0; payload.len()];
        second.read_exact(&mut received).await?;
        assert!(received == payload, "the retry must send the entire body");
        reply_stored(second).await?;
        drop(first);
        Ok::<_, anyhow::Error>(())
    });

    let result = timeout(
        DEADLINE,
        TEST_IDLE_TIMEOUT.scope(Duration::from_secs(1), upload(fixture.request())),
    )
    .await
    .context("a backpressured PUT must time out and retry before the watchdog")
    .and_then(|result| result);
    if result.is_err() {
        server.abort();
    }
    let report = result?;
    server.await??;
    assert_eq!(report, format!("ETag: {ETAG}\n"));
    assert_eq!(fixture.db.cached_etag()?.as_deref(), Some(ETAG));
    Ok(())
}

#[tokio::test]
async fn timeout_allows_a_throttled_put_longer_than_the_response_idle_interval() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let body = vec![42; 384 * 1024];
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), &body)?;
    let server = tokio::spawn(async move {
        let mut socket = read_put_headers(&listener).await?;
        let mut received = vec![0; body.len()];
        socket.read_exact(&mut received).await?;
        assert_eq!(received, body);
        reply_stored(socket).await
    });
    let mut request = fixture.request();
    request.globals.retries = 1;
    // 128 KiB frames at 128 KiB/s leave one second between frames.
    request.globals.throttle = Some(128);
    let start = Instant::now();
    let report = timeout(
        DEADLINE,
        TEST_IDLE_TIMEOUT.scope(READ_IDLE, upload(request)),
    )
    .await?
    .context("a paced request body must finish before the response timer starts")?;
    server.await??;
    assert!(start.elapsed() > READ_IDLE);
    assert_eq!(report, format!("ETag: {ETAG}\n"));
    Ok(())
}

#[tokio::test]
async fn redirects_do_not_follow_put_as_get_or_cache_an_etag() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let fixture = Fixture::new(server.url(), b"body")?;
    let redirect = server
        .mock("PUT", "/bucket/key")
        .with_status(303)
        .with_header("location", "/receipt")
        .with_header("etag", "\"redirect\"")
        .create_async()
        .await;
    let receipt = server
        .mock("GET", "/receipt")
        .with_status(200)
        .with_header("etag", "\"receipt\"")
        .expect(0)
        .create_async()
        .await;

    let result = upload(fixture.request()).await;
    let cached = fixture.db.cached_etag()?;
    assert!(
        result.is_err() && cached.is_none(),
        "a PUT redirect must fail without caching an ETag: result={result:?}, cached={cached:?}"
    );
    let error = result.err().context("the PUT redirect must fail")?;
    assert!(error.to_string().contains("303"), "{error}");
    assert!(
        error.to_string().contains("destination is /receipt"),
        "{error}"
    );
    redirect.assert_async().await;
    receipt.assert_async().await;
    Ok(())
}

async fn rejected_redirect(status: usize, code: &str) -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let fixture = Fixture::new(server.url(), b"body")?;
    let redirect = server
        .mock("PUT", "/bucket/key")
        .with_status(status)
        .with_body(format!(
            "<Error><Code>{code}</Code><Endpoint>bucket.example.test</Endpoint></Error>"
        ))
        .create_async()
        .await;

    let error = upload(fixture.request())
        .await
        .err()
        .context("a PUT redirect must fail")?;
    redirect.assert_async().await;
    let message = error.to_string();
    assert!(message.contains(&status.to_string()), "{message}");
    assert!(message.contains(code), "{message}");
    assert!(message.contains("is bucket.example.test"), "{message}");
    assert_eq!(
        message.contains("Update the host's endpoint or region"),
        status == 301,
        "{message}"
    );
    assert_eq!(
        message.contains("for this request"),
        status == 307,
        "{message}"
    );
    assert!(fixture.db.cached_etag()?.is_none());
    Ok(())
}

#[tokio::test]
async fn redirects_report_the_permanent_endpoint_in_s3_xml() -> Result<()> {
    rejected_redirect(301, "PermanentRedirect").await
}

#[tokio::test]
async fn redirects_report_the_temporary_endpoint_in_s3_xml() -> Result<()> {
    rejected_redirect(307, "TemporaryRedirect").await
}

#[tokio::test]
async fn redirects_are_permanent_even_with_a_transient_s3_code() -> Result<()> {
    rejected_redirect(307, "RequestTimeout").await
}

#[tokio::test]
async fn a_temporary_dns_failure_retries_the_put() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let address = server.socket_address();
    let fixture = Fixture::new(format!("http://retry.invalid:{}", address.port()), b"body")?;
    let lookups = Arc::new(AtomicUsize::new(0));
    let attempts = Arc::clone(&lookups);
    let resolve = Box::new(
        move |name: &hyper_util::client::legacy::connect::dns::Name| {
            assert_eq!(name.as_str(), "retry.invalid");
            if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                // The system resolver reports EAI_AGAIN as a wrapped I/O error.
                return Err(io::Error::other("Temporary failure in name resolution"));
            }
            Ok(address)
        },
    );
    let stored = server
        .mock("PUT", "/bucket/key")
        .match_body("body")
        .with_status(200)
        .with_header("etag", ETAG)
        .expect(1)
        .create_async()
        .await;

    let result = timeout(
        DEADLINE,
        TEST_RESOLVE.scope(resolve, upload(fixture.request())),
    )
    .await?;
    assert_eq!(
        lookups.load(Ordering::Relaxed),
        2,
        "temporary DNS failure must retry: {result:?}"
    );
    assert_eq!(result?, format!("ETag: {ETAG}\n"));
    stored.assert_async().await;
    Ok(())
}

fn test_tls() -> Result<(TlsAcceptor, ClientConfig)> {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = RootCertStore::empty();
    roots.add(cert.der().clone())?;
    let server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
        )?;
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok((TlsAcceptor::from(Arc::new(server)), client))
}

#[tokio::test]
async fn a_reset_during_the_tls_handshake_retries_the_put() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut fixture = Fixture::new(format!("https://{}", listener.local_addr()?), b"body")?;
    let (acceptor, config) = test_tls()?;
    fixture.s3.set_test_transport(Transport::build(
        config,
        hyper_util::client::proxy::matcher::Matcher::builder().build_lossy(),
    ));
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        assert_eq!(socket.read_u8().await?, 22, "TLS handshake record");
        socket.set_zero_linger()?;
        drop(socket);

        let (socket, _) = listener.accept().await?;
        let mut socket = read_headers(acceptor.accept(socket).await?).await?;
        let mut body = [0; 4];
        socket.read_exact(&mut body).await?;
        assert_eq!(&body, b"body");
        reply_stored(socket).await
    });

    let result = timeout(DEADLINE, upload(fixture.request())).await?;
    assert!(
        result.is_ok(),
        "a reset during the TLS handshake must retry: {result:?}"
    );
    assert_eq!(result?, format!("ETag: {ETAG}\n"));
    server.await??;
    Ok(())
}

#[tokio::test]
async fn an_invalid_tls_certificate_is_tried_once() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fixture = Fixture::new(format!("https://{}", listener.local_addr()?), b"body")?;
    let (acceptor, _) = test_tls()?;
    let attempts = Cell::new(0);
    let reject_handshake = async {
        loop {
            let (socket, _) = listener.accept().await?;
            attempts.set(attempts.get() + 1);
            assert!(
                acceptor.accept(socket).await.is_err(),
                "the self-signed certificate is untrusted"
            );
        }
        #[allow(unreachable_code)]
        Ok::<(), io::Error>(())
    };
    let result = tokio::select! {
        result = timeout(DEADLINE, upload(fixture.request())) => result?,
        result = reject_handshake => { result?; anyhow::bail!("TLS server stopped before the upload") },
    };
    let error = result
        .err()
        .context("an untrusted certificate must fail TLS negotiation")?;
    assert!(
        matches!(error.downcast_ref::<crate::s3::Error>(), Some(crate::s3::Error::Transport { source, .. }) if source.downcast_ref::<hyper_util::client::legacy::Error>().is_some_and(hyper_util::client::legacy::Error::is_connect))
    );
    assert_eq!(
        attempts.get(),
        1,
        "an untrusted certificate must fail on the first attempt"
    );
    assert!(fixture.db.cached_etag()?.is_none());
    Ok(())
}

#[tokio::test]
async fn retry_after_a_connection_drops_during_put() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let body = vec![42; 256 * 1024];
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), &body)?;
    let server = tokio::spawn(async move {
        let mut first = read_put_headers(&listener).await?;
        assert_eq!(first.read_u8().await?, 42);
        drop(first);

        let mut second = read_put_headers(&listener).await?;
        let mut stored = vec![0; body.len()];
        second.read_exact(&mut stored).await?;
        assert_eq!(stored, body);
        reply_stored(second).await
    });

    let report = timeout(DEADLINE, upload(fixture.request())).await??;
    server.await??;
    assert_eq!(report, format!("ETag: {ETAG}\n"));
    assert_eq!(fixture.db.cached_etag()?.as_deref(), Some(ETAG));
    Ok(())
}

#[tokio::test]
async fn a_plain_http_peer_on_an_https_endpoint_is_tried_once() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fixture = Fixture::new(format!("https://{}", listener.local_addr()?), b"body")?;
    let attempts = Cell::new(0);
    let result = tokio::select! {
        result = timeout(DEADLINE, upload(fixture.request())) => result?,
        result = respond_with_plain_http(&listener, &attempts) => { result?; anyhow::bail!("server stopped before the upload") },
    };

    let error = result
        .err()
        .context("an HTTP peer must fail TLS negotiation")?;
    let error = error
        .downcast_ref::<crate::s3::Error>()
        .context("S3 error")?;
    assert!(
        matches!(error, crate::s3::Error::Transport { source, .. } if source.downcast_ref::<hyper_util::client::legacy::Error>().is_some_and(hyper_util::client::legacy::Error::is_connect))
    );
    assert_eq!(
        attempts.get(),
        1,
        "a non-TLS peer must fail on the first attempt"
    );
    assert!(fixture.db.cached_etag()?.is_none());
    Ok(())
}

#[tokio::test]
async fn cloudflare_522_retries_the_put() -> Result<()> {
    assert_cloudflare_retry(522).await
}

#[tokio::test]
async fn cloudflare_524_retries_the_put() -> Result<()> {
    assert_cloudflare_retry(524).await
}

async fn assert_cloudflare_retry(status: usize) -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let fixture = Fixture::new(server.url(), b"body")?;
    let gateway = server
        .mock("PUT", "/bucket/key")
        .with_status(status)
        .with_body("<html>Cloudflare gateway error</html>")
        .expect(1)
        .create_async()
        .await;
    let stored = server
        .mock("PUT", "/bucket/key")
        .with_status(200)
        .with_header("etag", ETAG)
        .expect(1)
        .create_async()
        .await;

    let result = upload(fixture.request()).await;
    assert!(
        result.is_ok(),
        "Cloudflare HTTP {status} must retry: {result:?}"
    );
    assert_eq!(result?, format!("ETag: {ETAG}\n"));
    gateway.assert_async().await;
    stored.assert_async().await;
    Ok(())
}

#[tokio::test]
async fn http_501_is_tried_once() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let fixture = Fixture::new(server.url(), b"body")?;
    let unsupported = server
        .mock("PUT", "/bucket/key")
        .with_status(501)
        .with_body("<Error><Code>NotImplemented</Code></Error>")
        .expect(1)
        .create_async()
        .await;
    let stored = server
        .mock("PUT", "/bucket/key")
        .with_status(200)
        .with_header("etag", ETAG)
        .expect(0)
        .create_async()
        .await;

    let result = upload(fixture.request()).await;
    let error = result
        .err()
        .context("HTTP 501 must fail on the first attempt")?;
    assert!(
        matches!(error.downcast_ref::<crate::s3::Error>(), Some(crate::s3::Error::Api(error)) if error.status == 501)
    );
    assert!(fixture.db.cached_etag()?.is_none());
    unsupported.assert_async().await;
    stored.assert_async().await;
    Ok(())
}

#[tokio::test]
async fn an_append_during_the_put_fails_after_success_without_caching_the_etag() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), b"body")?;
    let file = fixture.file.clone();
    // Preserve mtime so the regression exercises the post-PUT size check.
    let mtime = UNIX_EPOCH + Duration::from_secs(10);
    // Windows needs write access to change a file's times.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&file)?
        .set_modified(mtime)?;
    let server = tokio::spawn(async move {
        let mut socket = read_put_headers(&listener).await?;
        let mut stored = [0; 4];
        socket.read_exact(&mut stored).await?;
        assert_eq!(&stored, b"body");
        let mut file = std::fs::OpenOptions::new().append(true).open(file)?;
        file.write_all(b" appended")?;
        file.set_modified(mtime)?;
        reply_stored(socket).await
    });

    let result = timeout(DEADLINE, upload(fixture.request())).await?;
    server.await??;
    let error = result
        .err()
        .context("a successful PUT must fail locally after the source grows")?;
    assert!(error.to_string().contains("the file changed during the upload: size changed from 4 to 13 bytes. Run the upload again."), "{error}");
    assert!(fixture.db.cached_etag()?.is_none());
    Ok(())
}

async fn respond_with_plain_http(listener: &TcpListener, attempts: &Cell<usize>) -> Result<()> {
    loop {
        let (mut socket, _) = listener.accept().await?;
        attempts.set(attempts.get() + 1);
        // Consume the TLS record so closing the socket does not reset it with unread data.
        assert_eq!(socket.read_u8().await?, 22);
        let _version = socket.read_u16().await?;
        let mut record = vec![0; usize::from(socket.read_u16().await?)];
        socket.read_exact(&mut record).await?;
        socket
            .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            .await?;
        socket.shutdown().await?;
    }
}

#[tokio::test]
async fn the_first_put_rejects_a_changed_size_or_digest() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let unexpected = server
        .mock("PUT", "/bucket/key")
        .expect(0)
        .create_async()
        .await;
    let fixture = Fixture::new(server.url(), b"body")?;

    for (rewrite, reason) in [
        (b"same".as_slice(), "BLAKE3 checksum changed"),
        (b"new size", "size changed"),
    ] {
        std::fs::write(&fixture.file, rewrite)?;
        let error = upload(fixture.request())
            .await
            .err()
            .context("a changed file must fail")?
            .to_string();
        assert!(
            error.contains("the file changed during the upload") && error.contains(reason),
            "{error}"
        );
        assert!(error.contains("Run the upload again."), "{error}");
        assert!(fixture.db.cached_etag()?.is_none());
    }
    unexpected.assert_async().await;
    Ok(())
}

#[tokio::test]
async fn progress_channel_closes_before_the_put_response() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), b"body")?;
    let (sender, mut progress) = unbounded_channel();
    let server = tokio::spawn(async move {
        let mut socket = read_put_headers(&listener).await?;
        let mut stored = [0; 4];
        socket.read_exact(&mut stored).await?;
        assert_eq!(&stored, b"body");
        assert_eq!(progress.recv().await, Some(stored.len()));
        assert_eq!(progress.recv().await, None);
        reply_stored(socket).await
    });

    let put = PutObject::new(KEY, &fixture.file, None, None, Some(sender), None, None);
    let response = timeout(
        DEADLINE,
        put.request(&fixture.s3, RequestOptions::default()),
    )
    .await??;
    server.await??;
    assert_eq!(response.get("ETag").map(String::as_str), Some(ETAG));
    Ok(())
}

/// A state of another key is not the PUT's: nothing is sent, and the multipart upload
/// saved there is not marked to be aborted (#115).
#[tokio::test]
async fn a_state_of_another_key_is_refused_before_anything_is_sent() -> Result<()> {
    // Nothing listens there: a request would fail otherwise.
    let fixture = Fixture::new("http://127.0.0.1:9".into(), b"body")?;
    fixture.db.save_upload_id("uid")?;
    let mut request = fixture.request();
    request.key = "another key";
    let error = upload(request)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a state of another key was taken"))?;
    assert!(error.to_string().contains("not of the key"), "{error}");
    assert!(!fixture.db.abort_pending()?);
    assert_eq!(fixture.db.upload_id()?.as_deref(), Some("uid"));
    Ok(())
}

/// A PUT that surely never left (no connection was made, or the request could not
/// be made) replaced nothing: the multipart upload it would have replaced stays to be
/// resumed (#115).
#[tokio::test]
async fn a_put_that_never_left_takes_its_mark_back() -> Result<()> {
    let closed = TcpListener::bind("127.0.0.1:0").await?;
    let refused = format!("http://{}", closed.local_addr()?);
    drop(closed);
    // A server that would take the PUT: a request that cannot be made never reaches it.
    let mut server = mockito::Server::new_async().await;
    let never = server
        .mock("PUT", "/bucket/key")
        .expect(0)
        .create_async()
        .await;
    for (endpoint, meta) in [(refused, None), (server.url(), Some("human name"))] {
        let fixture = Fixture::new(endpoint, b"body")?;
        fixture.db.save_upload_id("uid")?;
        let mut request = fixture.request();
        request.globals.retries = 1;
        request.meta = meta.map(|name| [(name.to_string(), "x".to_string())].into());
        ensure!(upload(request).await.is_err(), "{meta:?}: the PUT went");
        ensure!(!fixture.db.abort_pending()?, "{meta:?}: the mark stayed");
        assert_eq!(fixture.db.upload_id()?.as_deref(), Some("uid"));
    }
    never.assert_async().await;
    Ok(())
}

/// A state of another route is not this PUT's: the upload saved there is not marked,
/// and the `ETag` of this route's object is not recorded there (#115).
#[tokio::test]
async fn a_state_of_another_route_is_left_as_it_is() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let stored = server
        .mock("PUT", "/bucket/key")
        .with_header("etag", ETAG)
        .expect(1)
        .create_async()
        .await;
    let fixture = Fixture::new("http://127.0.0.1:9".into(), b"body")?;
    fixture.db.save_upload_id("uid")?;
    let other = S3::new(
        &Credentials::new("test-access", &SecretString::new("test-secret".into())),
        &Region::custom("us-east-1", server.url()),
        Some("bucket".into()),
        false,
    );
    ensure!(
        !fixture.db.is_own(&other),
        "the fixture's state is the route's own"
    );
    let mut request = fixture.request();
    request.s3 = &other;
    upload(request).await?;
    stored.assert_async().await;
    ensure!(
        !fixture.db.abort_pending()?,
        "another route's upload was marked"
    );
    assert_eq!(fixture.db.cached_etag()?, None);
    assert_eq!(fixture.db.upload_id()?.as_deref(), Some("uid"));
    Ok(())
}

/// Two PUTs of one state go one after the other: the refusal of the first never takes
/// back the mark the second needs, when the second may have stored its object (#115).
#[tokio::test]
async fn a_refused_put_never_takes_back_the_mark_of_another() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let fixture = Fixture::new(format!("http://{}", listener.local_addr()?), b"body")?;
    fixture.db.save_upload_id("uid")?;
    let server = tokio::spawn(async move {
        let mut first = read_test_put(&listener).await?;
        // The second is not sent while the first waits for its answer.
        ensure!(
            timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err(),
            "the second PUT was sent before the first was answered"
        );
        first
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await?;
        drop(first);
        // Stored, with an answer that cannot be read.
        let mut second = read_test_put(&listener).await?;
        second
            .write_all(
                b"HTTP/1.1 200 OK\r\nETag: \"one\"\r\nETag: \"two\"\r\nContent-Length: 0\r\n\r\n",
            )
            .await?;
        Ok::<_, anyhow::Error>(second)
    });
    let (mut one, mut two) = (fixture.request(), fixture.request());
    one.globals.retries = 1;
    two.globals.retries = 1;
    let (first, second) = timeout(DEADLINE, async {
        tokio::join!(Box::pin(upload(one)), Box::pin(upload(two)))
    })
    .await
    .context("the PUTs must end before the test watchdog")?;
    drop(server.await??);
    ensure!(first.is_err() && second.is_err(), "{first:?} {second:?}");
    ensure!(fixture.db.abort_pending()?, "the mark was taken back");
    Ok(())
}

/// What a single PUT does with the mark of the upload it replaces, by the answer it
/// gets: a redirect or a refusal stored nothing, and takes back the mark it set; a
/// server failure may have stored the object, and keeps it; and a mark set before by
/// another PUT is never taken back (#115).
#[tokio::test]
async fn the_mark_of_a_replaced_upload_by_the_answer() -> Result<()> {
    for (status, marked_before, kept) in [
        (403, false, false),
        (301, false, false),
        (500, false, true),
        (403, true, true),
    ] {
        let mut server = mockito::Server::new_async().await;
        let _put = server
            .mock("PUT", "/bucket/key")
            .with_status(status)
            .with_header("location", "http://127.0.0.1:9/elsewhere")
            .with_body("<Error><Code>Code</Code><Message>no</Message></Error>")
            .create_async()
            .await;
        let fixture = Fixture::new(server.url(), b"body")?;
        fixture.db.save_upload_id("uid")?;
        if marked_before {
            fixture.db.mark_abort_pending()?;
        }
        let mut request = fixture.request();
        request.globals.retries = 1;
        ensure!(upload(request).await.is_err(), "{status}: stored");
        assert_eq!(
            fixture.db.abort_pending()?,
            kept,
            "{status} marked before: {marked_before}"
        );
    }
    Ok(())
}

/// A PUT refused before it was sent (the file found changed since it was hashed)
/// replaced nothing: it takes back the mark it set, and the multipart upload stays to
/// be resumed (#122).
#[tokio::test]
async fn a_put_refused_before_it_was_sent_takes_its_mark_back() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let never = server
        .mock("PUT", "/bucket/key")
        .expect(0)
        .create_async()
        .await;
    let fixture = Fixture::new(server.url(), b"body")?;
    fixture.db.save_upload_id("uid")?;
    // The same size, other bytes: only the hash before the request tells.
    std::fs::write(&fixture.file, b"BODY")?;
    let mut request = fixture.request();
    request.globals.retries = 1;
    let error = upload(request)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a changed file was stored"))?;
    assert!(error.to_string().contains("changed"), "{error}");
    never.assert_async().await;
    ensure!(!fixture.db.abort_pending()?, "the mark stayed");
    assert_eq!(fixture.db.upload_id()?.as_deref(), Some("uid"));
    Ok(())
}

/// A PUT whose file cannot be opened once it was hashed never left: it takes back the
/// mark it set (#122).
#[tokio::test]
async fn a_put_whose_file_cannot_be_opened_takes_its_mark_back() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let never = server
        .mock("PUT", "/bucket/key")
        .expect(0)
        .create_async()
        .await;
    let fixture = Fixture::new(server.url(), b"body")?;
    fixture.db.save_upload_id("uid")?;
    let path = fixture.file.clone();
    crate::s3::actions::on_next_body_open(move || {
        let _ = std::fs::remove_file(path);
    });
    let mut request = fixture.request();
    request.globals.retries = 1;
    ensure!(upload(request).await.is_err(), "a removed file was stored");
    never.assert_async().await;
    ensure!(!fixture.db.abort_pending()?, "the mark stayed");
    assert_eq!(fixture.db.upload_id()?.as_deref(), Some("uid"));
    Ok(())
}

/// When the mark of a refused PUT cannot be taken back, the PUT's own error is the one
/// reported, and the mark stays: the next run aborts the upload, it never resumes it
/// (#122).
#[tokio::test]
async fn a_mark_that_cannot_be_taken_back_keeps_the_puts_error() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let _put = server
        .mock("PUT", "/bucket/key")
        .with_status(403)
        .with_body("<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
        .create_async()
        .await;
    let fixture = Fixture::new(server.url(), b"body")?;
    fixture.db.save_upload_id("uid")?;
    let mut request = fixture.request();
    request.globals.retries = 1;
    crate::stream::db::FAIL_NEXT_CLEAR.set(true);
    let error = upload(request)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a refused PUT stored"))?;
    ensure!(
        !crate::stream::db::FAIL_NEXT_CLEAR.get(),
        "no clear was tried"
    );
    assert!(error.to_string().contains("AccessDenied"), "{error}");
    ensure!(fixture.db.abort_pending()?, "the mark was taken back");
    Ok(())
}
