//! A request body read once from a reader, of a length known before it is sent.

use super::{APP_USER_AGENT, DEFAULT_FRAMED_CHUNK_SIZE_BYTES, Sender, request_headers, send_body};
use crate::s3::error::{Error, Result};
use bytes::{BufMut, BytesMut};
use futures::stream;
use reqwest::Response;
use std::{collections::BTreeMap, io};
use tokio::io::{AsyncRead, AsyncReadExt};
use url::Url;

/// Send `body` as the body of a request signed for `length` bytes: streamed in
/// chunks of the framing size, never held whole. A body that ends before
/// `length` bytes, or has more, fails the request, before its end is sent.
pub(crate) async fn request_with_reader(
    sender: Sender<'_>,
    url: Url,
    method: reqwest::Method,
    headers: &BTreeMap<String, String>,
    mut body: impl AsyncRead + Unpin + Send + 'static,
    length: u64,
    throttle: Option<usize>,
) -> Result<Response> {
    // A body of no length is never read once the request is sent: whether it
    // has more is told now.
    if length == 0 && body.read(&mut [0; 1]).await? > 0 {
        return Err(longer());
    }
    let headers = request_headers(headers)?;
    log::debug!(
        "HTTP method: {method}, Headers: {:#?}",
        super::headers_for_log(&headers)
    );
    let request = sender
        .client
        .request(method, url)
        .header(reqwest::header::USER_AGENT, APP_USER_AGENT)
        .headers(headers);

    // Boxed, as for a file: the body's state is large.
    Box::pin(send_body(
        request,
        exact(body, length),
        None,
        throttle,
        sender.transport,
    ))
    .await
}

/// The chunks of `body`, which has to be exactly `length` bytes long: whole
/// frames of the framing size, the last one excepted, however little each read
/// gives, so the throttle (which paces frames) holds for any reader. Reads go
/// straight into the frame. The frame that completes `length` is sent only once
/// one more read has shown the body ended: once it has sent `length` bytes, the
/// client reads no more, so a longer body would not be told.
fn exact(
    body: impl AsyncRead + Unpin + Send + 'static,
    length: u64,
) -> impl futures::Stream<Item = Result<BytesMut>> + Send + 'static {
    stream::try_unfold(Some((body, length)), |state| async move {
        let Some((mut body, remaining)) = state else {
            return Ok(None);
        };
        if remaining == 0 {
            return Ok(None);
        }
        let size = usize::try_from(remaining)
            .unwrap_or(usize::MAX)
            .min(DEFAULT_FRAMED_CHUNK_SIZE_BYTES);
        let mut frame = BytesMut::with_capacity(size);
        while frame.len() < size {
            let missing = size - frame.len();
            if body.read_buf(&mut (&mut frame).limit(missing)).await? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the body ended before its signed content length",
                )
                .into());
            }
        }
        let remaining = remaining - size as u64;
        if remaining > 0 {
            return Ok(Some((frame, Some((body, remaining)))));
        }
        if body.read(&mut [0; 1]).await? > 0 {
            return Err(longer());
        }
        Ok(Some((frame, None)))
    })
}

fn longer() -> Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "the body is longer than its signed content length",
    )
    .into()
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_FRAMED_CHUNK_SIZE_BYTES, exact};
    use futures::TryStreamExt;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A reader that gives a few KiB a read is sent in whole frames, the last
    /// one excepted, with its bytes in order.
    #[tokio::test]
    async fn small_reads_are_sent_in_whole_frames() -> anyhow::Result<()> {
        const FRAME: usize = DEFAULT_FRAMED_CHUNK_SIZE_BYTES;
        let body: Vec<u8> = (0..=u8::MAX).cycle().take(2 * FRAME + 100).collect();
        let (mut writer, reader) = tokio::io::duplex(4096);
        let sent = body.clone();
        let writing = tokio::spawn(async move { writer.write_all(&sent).await });

        let frames: Vec<_> = exact(reader, body.len() as u64).try_collect().await?;
        writing.await??;

        let sizes: Vec<usize> = frames.iter().map(bytes::BytesMut::len).collect();
        anyhow::ensure!(sizes == [FRAME, FRAME, 100], "{sizes:?}");
        anyhow::ensure!(frames.concat() == body);
        Ok(())
    }

    /// A reader that stays open after its bytes (its writer alive) ends where
    /// `take(length)` ends it, as `PutObjectReader::new` advises.
    #[tokio::test]
    async fn an_open_reader_taken_to_its_length_ends() -> anyhow::Result<()> {
        let length = DEFAULT_FRAMED_CHUNK_SIZE_BYTES + 10;
        let (mut writer, reader) = tokio::io::duplex(4096);
        let writing = tokio::spawn(async move {
            writer.write_all(&vec![7; length]).await?;
            // Kept open: the body has no end of its own.
            std::future::pending::<()>().await;
            Ok::<_, std::io::Error>(())
        });

        let frames = tokio::time::timeout(
            Duration::from_secs(10),
            exact(reader.take(length as u64), length as u64).try_collect::<Vec<_>>(),
        )
        .await??;
        writing.abort();
        anyhow::ensure!(frames.concat().len() == length);
        Ok(())
    }
}
