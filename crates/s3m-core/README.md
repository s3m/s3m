# s3m-core

[![crates.io](https://img.shields.io/crates/v/s3m-core.svg)](https://crates.io/crates/s3m-core)

The reusable S3 client and streaming engine behind the
[`s3m`](https://crates.io/crates/s3m) CLI ([s3m.stream](https://s3m.stream)).

`s3m-core` is free of any command-line concerns, so other applications can embed
it to talk to S3-compatible object storage directly. It provides:

- **`s3`** — the S3 client (`S3`), `Credentials`, `Region`, request signing
  (AWS SigV4), the S3 actions (put/get/list/delete/multipart/…), and a typed
  request [`Error`] you can match on programmatically.
- **`stream`** — resumable multipart uploads plus the compression (Zstandard)
  and encryption (ChaCha20-Poly1305) transfer pipelines.

## Installation

```sh
cargo add s3m-core
```

The example below also uses `tokio`, `secrecy`, and `anyhow` directly, so add
those to your own crate as well:

```sh
cargo add tokio --features macros,rt-multi-thread
cargo add secrecy
cargo add anyhow
```

(`anyhow` is only used here for the example's `main` return type — `s3m-core`
itself exposes the typed [`Error`] and does not require it.)

### Features

`stream` (default) adds the streaming engine behind the CLI (`stream`,
`progressbar`): resumable multipart uploads with their local state, compression,
encryption and progress bars. An application that needs the S3 client and the
hosts of `config.yml` alone can leave it out, and with it sled, zstd,
ChaCha20-Poly1305, rkyv and indicatif:

```sh
cargo add s3m-core --no-default-features
```

## Usage

```rust
use s3m_core::{Credentials, Region, RequestOptions, S3};
use s3m_core::s3::actions::GetObject;
use secrecy::SecretString;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let credentials = Credentials::new("ACCESS_KEY", &SecretString::new("SECRET_KEY".into()));
    let region: Region = "us-west-2".parse()?;
    let s3 = S3::new(&credentials, &region, Some("my-bucket".to_string()), false);

    // Download an object; `request` returns a typed `s3m_core::Error` on failure.
    let response = GetObject::new("path/file.dat", None)
        .request(&s3, &RequestOptions::new())
        .await?;
    // ... stream `response.bytes_stream()` to disk ...
    Ok(())
}
```

`GetObject::new(key, None).range(start..end)?` reads only those bytes
(`start..` reads to the end of the object, and a range that ends past it is
answered up to its end). The answer has to be `206 Partial Content` from the
range's first byte (`Content-Range`): a server that answers the whole object,
or from another byte, is an error. A range of a part (`part_number`) is refused
before any request.

Errors are matchable — e.g. distinguish a missing object from an auth failure:

```rust
use s3m_core::Error;

fn handle(err: Error) {
    if err.is_not_found() {
        // object/key does not exist (NoSuchKey / 404)
    }
    match err.code() {
        Some("AccessDenied") => { /* credentials / permissions */ }
        _ => {}
    }
}
```

### Hosts from `config.yml`

The hosts the s3m CLI uses can be reached from the library too:

```rust,no_run
use s3m_core::{S3, config::{Config, config_dir}};

fn client(host_name: &str, bucket: &str) -> anyhow::Result<S3> {
    let config = Config::new(config_dir().join("config.yml"))?;
    let host = config.get_host(host_name)?;
    let credentials = host.credentials(host_name, false)?;
    Ok(S3::new(&credentials, &host.get_region()?, Some(bucket.to_string()), false))
}
```

A client takes its proxy from the environment (`HTTP_PROXY`, `HTTPS_PROXY`,
`ALL_PROXY`, `NO_PROXY`). `S3::without_proxy()` gives one that connects directly,
for an endpoint whose traffic has to stay where it is, such as plain http on a
loopback address.

A client takes any 2xx answer as success. `S3::strict_status()` gives one that
takes only `200`, `204` to a DELETE, and `206` to a GET or a HEAD that asks for
a part of the object (a `Range` or a `partNumber`), for a caller that records
what it is told was done: a `202 Accepted` from a gateway that queues requests
is then an error. A `200` to a DELETE is taken, although AWS documents `204`.

### Uploading from a reader

`PutObjectReader` uploads a body from any `AsyncRead` (memory, an open file,
one without a name) whose length and SHA-256 the caller knows: the request is
signed with that digest and the body is read once, as it is sent, in 128 KiB
chunks, so memory does not grow with its size. A body that is not that length
fails the request, and the server refuses one that is not that digest (sent as
`x-amz-content-sha256`, or as `x-amz-checksum-sha256` when the request is not
signed). The body has to end at that length: a reader that stays open, such as
a pipe, is passed as `reader.take(length)`. The body is consumed: retry with a
new reader.

An object over the 5 GiB of a single PUT goes up in parts:
`CreateMultipartUpload`, then `UploadPartReader` for each part (from a reader of
a known length and SHA-256, read once, like `PutObjectReader`; it gives the
part's `ETag`), then `CompleteMultipartUpload`. Its `if_none_match()` completes
the object only if no object is at its key; after a refusal, drop its parts
with `AbortMultipartUpload::request_if_open` (Cloudflare R2 has aborted the
upload already). An unsigned `UploadPartReader` sends the part's
`x-amz-checksum-sha256`: on AWS, create the upload with
`ChecksumAlgorithm::Sha256` and give each part's checksum on completion; R2
answers a SHA-256 checksum on a part with `501 NotImplemented`.

`checksum_sha256()` on `PutObjectReader` and `UploadPartReader` sends the given
SHA-256 as `x-amz-checksum-sha256`, with `x-amz-sdk-checksum-algorithm`, on a
signed request too: AWS requires a checksum on an upload that gets an Object
Lock retention, a bucket's default retention included. For parts it belongs to
a SHA-256 composite checksum, the caller's choice: create the upload with
`ChecksumAlgorithm::Sha256`, send every part with the checksum, and give each
part's checksum on completion.

`if_none_match()` on `PutObjectReader` or `PutObject` stores the object only if
no object is at its key (`If-None-Match: *`); a refusal is
`Error::is_precondition_failed()` (also for the second of two creates of the
key), and a conflicting request on the key, such as a delete, that completed
first `Error::is_conditional_request_conflict()`: the write can be sent again.

```rust
use s3m_core::{RequestOptions, S3, s3::actions::PutObjectReader};

async fn put(s3: &S3, bytes: Vec<u8>, sha256: [u8; 32]) -> s3m_core::Result<()> {
    let length = bytes.len() as u64;
    PutObjectReader::new("path/file.dat", std::io::Cursor::new(bytes), length, sha256)
        .request(s3, &RequestOptions::new())
        .await?;
    Ok(())
}
```

### Object Lock (WORM)

[`ObjectLock`] carries per-upload retention and legal-hold settings; pass it via
[`RequestOptions::object_lock`] and it is emitted as the `x-amz-object-lock-*`
headers on `PutObject` / `CreateMultipartUpload`; `PutObjectReader::object_lock`
takes it too, and also sends the body's checksum (for a legal hold alone too),
which the AWS documentation requires with a retention; a later call there
sets only the fields its `ObjectLock` sets and keeps the others, so an empty
one changes nothing. Enable Object Lock on the bucket at creation with
`CreateBucket::new(acl, /* object_lock_enabled */ true)`.

```rust
use s3m_core::{ObjectLock, ObjectLockMode, RequestOptions};

let mut opts = RequestOptions::new();
opts.object_lock = Some(ObjectLock {
    retention: Some((ObjectLockMode::Compliance, "2027-01-01T00:00:00Z".to_string())),
    legal_hold: None,
});
```

To manage Object Lock after upload, the crate exposes `Get`/`PutObjectLockConfiguration`
(bucket default retention), `Get`/`PutObjectRetention`, and `Get`/`PutObjectLegalHold`
under `s3m_core::s3::actions`, returning `ObjectLockConfiguration` / `ObjectRetention`
/ `ObjectLegalHold` from `s3m_core::s3::responses`. `GetBucketVersioning` reads
whether the bucket keeps earlier versions (`VersioningStatus::Enabled`,
`Suspended`, or `None` when versioning was never set) and its `MfaDelete`. The response reader accepts only the following XML:

- Strict UTF-8, optionally starting with one BOM. An optional XML declaration
  comes first: `version` (`1.` followed by digits), optionally `encoding`
  (UTF-8, case-insensitive), then optionally `standalone` (`yes` or `no`).
  Values use single or double quotes; attributes are separated by XML whitespace.
- One unprefixed `VersioningConfiguration`, with no attribute or just the
  literal `xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`. Only space, tab,
  CR and LF may surround or separate tags. A self-closing or whitespace-only
  root means never set.
- Only `Status` (`Enabled` or `Suspended`) and `MfaDelete` (`Enabled` or
  `Disabled`), each optional and at most once, in either order. Neither has a
  prefix or attributes. Each value must be literal text, with nothing around
  it. `MfaDelete` alone leaves `status` unset.

Everything else is an error: comments, processing instructions, DOCTYPE, CDATA,
references, other text, trailing content, a second root or truncation. A future
AWS field will fail the read until s3m recognizes it.

## Compatibility notes

`Error::Xml` and `Error::XmlSerialize` hold the error types of quick-xml 0.43
since 0.29.2 (0.42 before). Code that names those types needs the same version;
code that only matches the variants or prints the error is unaffected.

`Error::is_redirect()` is an additive helper for detecting a 3xx S3 response.

`s3::tools::sha256_digest` and `s3::tools::sha256_hmac` return `[u8; 32]`
instead of `ring::digest::Digest` and `ring::hmac::Tag` (s3m-core no longer
depends on `ring`). Code that only calls `.as_ref()` on the result is
unaffected; code that names those types takes the array instead.

These changes are source-breaking only for code that builds the affected structs
with a struct literal (compiler error E0063, missing fields) or takes one apart
with a pattern that names every field (E0027; end the pattern with `..`):

- `ListBuckets` gained `continuation_token`.
- `ListMultipartUploads` gained `prefix`, `key_marker` and `upload_id_marker`.
- `ListAllMyBucketsResult` gained `continuation_token`.
- `ListBucketResult` gained `key_count`, `continuation_token` and `start_after`
  (each a `responses::Element`: absent, a value, blank, or malformed).

Every `new(max)` constructor keeps its signature, and the max-* fields remain
per-request page limits. Each action still sends exactly one request, so
following pages is up to the caller. Code that uses `::new()` or
`..Default::default()` is unaffected.

`DeleteObjectOutput` is `#[non_exhaustive]` and gained `marker_flag`
(`x-amz-delete-marker` as answered, `None` when absent). It can no longer be
built with a struct literal outside s3m-core, not even with
`..Default::default()`; read its fields, or match it with a pattern that ends
with `..`. `HeadAnswer` (from `HeadObject::answer`) is `#[non_exhaustive]` from
the start.

Upload state (`stream::db::Db`): `Db::new` no longer takes up a state saved
before 0.25.0 that the client cannot tell is its own: one of a client without a
bucket, or one whose metadata names the upload with another bucket. A state it
does take up is the client's own only where its metadata names the client with
its bucket (`Db::is_own`); only such a state is removed when the server says its
upload is gone, or aborted. For any other, `upload_multipart` keeps the state and
returns `upload_multipart::UploadKept`, and `Db::own` opens the state of the
client's own route alone, to upload the file again. A state whose upload was
replaced and is to be aborted (`Db::abort_pending`) is not resumed. A saved
upload of another route is looked up with `ListParts` before a part is sent;
`UploadKept` is also returned when that lookup is refused, cannot be read, or
names another upload, and a lookup that may be answered otherwise when it is
sent again (`s3::Error::may_change`) is a plain error. `upload_multipart`
refuses a `Db` saved for another key than the request's (`Db::saved_key`)
before it sends anything. `upload` refuses a `Db` saved for another key too, and, in a `Db` of
the client's own route, records that the multipart upload saved there is replaced
before the PUT is sent (`Db::mark_replaced`), taking it back when the server
refuses or redirects the PUT or the request surely never left (`Db::clear_abort_pending`,
`s3::Error::nothing_sent`); in a `Db` of another route it records nothing, its
`ETag` included. The uploads of one `Db` (and of its clones), `upload` and
`upload_multipart`, go one after the other. Every `ETag` this release saves is
also recorded as its receipt (in the tree `stream::db::DB_RECEIPTS`). In a state
of a release before 0.25.0, only such an `ETag` is taken, and `Db::new` takes the
state up again, for the client its metadata names, while its `ETag` is that
receipt or it keeps a retired upload, as long as it was first taken up for the
same route (`stream::db::DB_ROUTES`, which `Db::recorded_for` reads: only then are
its retired uploads asked about). In a v2 state, an `ETag` that is not a
receipt and is the one the pre-v2 state of the file has for the key was copied
there by 0.25.0 or 0.26.0: `Db::new` forgets it, and the file is uploaded again
once. The uploads retired in the pre-v2 state of a file, for the route of the
client, go to its v2 state when `Db::new` opens that one, so that they are asked
about again.

`Db::new` may give a state whose upload the client cannot tell is its own
(`Db::is_own` is false: a pre-v2 state without metadata, or taken up for another
route). The `s3m` CLI resumes such an upload only while nothing says the object
was stored since it was started: no abort pending, no `ETag` on record beside
it, no state of the client's own route (`Db::own_exists`), and a `HEAD` of the
key answered "not found"; otherwise it uploads in `Db::own`. `upload_multipart`
does not decide this: a library caller that passes it such a state resumes the
upload. An upload the server will not abort can be retired from a `Db`
(`Db::retire_upload`, in the tree `stream::db::DB_RETIRED`): it is never resumed,
the state is not cleaned, and `Db::retired_uploads` and `Db::forget_retired` are
for the caller that aborts it later. `s3::ApiError::is_transient` is the
classification a single PUT is sent again for, which `s3::Error::may_change`
shares. A multipart completion is recorded with its upload id
(`Db::save_completion`, in the tree `stream::db::DB_COMPLETED`), and
`Db::may_be_open` says whether the upload saved in a `Db` may still be open. A
single PUT of 0.24.0 did not abort the multipart upload it replaced, and 0.25.0
and 0.26.0 abort it only after saving the `ETag`: a state of those releases with
an upload id beside an `ETag` that is not a multipart one counts as possibly
open.

`RequestOptions::set_retries` now keeps at least one attempt and caps values
above `u32::MAX`, instead of silently falling back to 3. The retry count is a
number of attempts and applies to single-part uploads too.

`UploadRequest` struct literals now require `file_mtime` and `file_blake3`. Pass
the modification time in milliseconds since the Unix epoch, read with
`file_size` before hashing, and the lowercase hexadecimal BLAKE3 checksum used
to open `sdb`. Pass `None` for `file_mtime` to skip the pre-hash modification time
check. Every attempt still verifies the size and BLAKE3 checksum.
`MultipartUploadRequest` struct literals require `file_mtime` as well.

The `s3::Error` enum gained `ResponseTimeout { endpoint, phase }` for
connection, upload, or response-header timeouts, and `Transport { endpoint, source }`
for other managed HTTP transport failures. Its source is a boxed standard error. Code that exhaustively matches `Error` needs
to handle both variants. A timeout reading a successful response body is a
reqwest timeout whose error chain names the endpoint. If the HTTP status
identifies an S3 error response, the action keeps the status in `Error::Api`
and includes the timeout in its details.

`S3::client()` returns a reqwest client that no longer follows redirects. Its
connect timeout is 60 seconds, and direct requests use reqwest's own timeout
policy. S3 actions use a separate managed HTTP/1.1 pool. It returns redirects
to the action and applies a 60-second connect deadline and a 60-second idle
deadline to observed progress. All bytes read from the socket count, including
incomplete TLS records and TLS control traffic. Socket writes and acknowledged
upload bytes also count. After the whole upload is acknowledged, the idle
deadline bounds the wait for a response. If the send queue is unavailable during
an upload with buffered writes, the allowance is five minutes plus the time to
drain that request's estimated buffer at 1 KiB/s, capped at 15 minutes of silence.
This applies during backpressure and after body handoff. A slower receiver or
larger buffered tail can time out under this estimate.

The low-level `request`, `upload`, and `multipart_upload` helpers in
`s3::request` use the supplied reqwest client's timeout, redirect, and other
transport settings. They add no s3m deadline.

The `s3m` crate also changed `s3m::cli::Host::enc_key` from `Option<String>` to
`Option<SecretString>`.

The streamed upload functions (`stream_stdin`, `stream_compressed`,
`stream_encrypted` and their combinations) return the upload's report, like
`upload` and `upload_multipart`: `ETag: "..."` followed by a line for each
response header of the completion (`Version ID`, `Server-side encryption`,
`Expiration`, `Previous object size`). They used to return the bare `ETag`, so
code that used the returned string as the ETag has to read it from the
`ETag: ` line.

The Zstandard encoder moved with the dependency update (`zstd-safe` 8.2 to
8.3). Newly compressed streams aren't byte-identical to older output, but
frames from either build decode with the other.

## License

BSD-3-Clause. See the [main repository](https://github.com/s3m/s3m) for the full
project, the `s3m` CLI, and documentation.
