## 0.27.0 Unreleased
* **A key that cannot be sent as it is is refused, never sent as another key (issue #113)**. The request path is built one segment per `/` of the key, and the URL parser takes a `.` or `..` segment as a move in the path and drops tabs, carriage returns and line feeds: `dir/./file` and `dir/../file` were sent, and signed, as `dir/file`, so `s3m rm s3/bucket/dir/./file` deleted `dir/file` and printed the key it was given. Every request and presigned URL now checks that each segment of the key, and the bucket, is sent as it is (the bucket as one segment: a bucket name with a tab, `.`, `..` or `/` was rewritten too, `s3/myb<TAB>/file` deleted `myb/file`), and refuses it before any request otherwise; without a bucket in the path, a key that starts with `/` is refused too, as it would be sent without it. Every trailing slash of the endpoint goes before the bucket, as the state of a multipart upload takes the endpoint without them; a presigned URL of the root (`/`, or no key) on such an endpoint is the root. The check looks only at the bytes each segment adds ([object key naming](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html) warns about such segments). Other characters were already escaped, and are sent as before.
* **An answer with two different ETags is an error (issue #112)**. An entity tag names one representation ([RFC 9110 §8.8.3](https://www.rfc-editor.org/rfc/rfc9110#section-8.8.3)), and the ETag of a write is its receipt: the part list of a completion, the cached ETag compared on resume. `PutObject`, `PutObjectReader`, `PutObjectAcl`, `UploadPart`, `UploadPartReader`, `StreamPart` and `HeadObject` took the first `ETag` field of an answer (`HeadObject` the last); an answer whose `ETag` fields differ, or with two quoted tags joined in one field (`"a", "b"`), is now `Error::Other` ("… answered with more than one ETag"), and the same value given twice is still that value. `HeadObject` and `DeleteObject` take `x-amz-version-id` and `x-amz-delete-marker` by the same rule, and refuse either when it is present and is not UTF-8, is blank, or (the flag) is not `true` or `false`.
* **`rm --version-id` takes one target (issue #111)**. With more than one target the version id was dropped and a plain `DeleteObjects` of the current objects was sent: delete markers on a versioned bucket, permanent deletes on one without versioning. `rm` now refuses it before sending anything ("--version-id expects exactly one object target"), as the option's help ("Single-object deletes only") and `--abort` already have it.
* **`rm --version-id` deletes only a version the key has, and says what it did (issue #109)**. S3 answers a `DeleteObject` with a `versionId` with success also when the key has no such version, and removes nothing ([DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html)); Backblaze B2 does the same. So a mistyped key printed "deleted version" and deleted nothing. `rm` now looks the version up first with a `HeadObject` of it ([HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html)), without checksum mode: a 404 fails with "version <id> not found by a lookup; nothing deleted" and sends no delete; a 200 that names the version (`x-amz-version-id`; the `null` version may go unnamed), or a 405 with `x-amz-delete-marker: true` (a version that is a delete marker), is a version that is there; a 200 or a 405 that does not name the version asked for is refused, as a server that ignores the version id could delete the current object instead. When the lookup cannot be made (403, or 400 for an SSE-C object) the delete is still sent and reported as not confirmed. `rm` refuses an empty `--version-id`, and the delete handler refuses a version id with a mode or a target that would drop it, for library callers as for the command line. A delete answered for another version than the one asked for, for a delete marker where the lookup found data, or with `x-amz-delete-marker: false` where it found a delete marker (replaced by data in between), is an error, not reported done. **BREAKING (s3m-core):** `DeleteObjectOutput` is `#[non_exhaustive]` and gains `marker_flag: Option<bool>`, the flag as answered (`None` when absent). Library (s3m-core), additive: `HeadObject::answer` gives the status and headers of any answer as a `HeadAnswer` (`#[non_exhaustive]`; a status that `S3::strict_status` refuses is still an error), and `HeadObject::without_checksum` leaves out `x-amz-checksum-mode`. A version that was a delete marker is reported as "deleted delete marker <id>" instead of "delete marker created".
* **One crypto library (issue #110)**. s3m-core takes its digests and HMACs (SHA-256 for signing, SHA-1 and SHA-256 for additional checksums, HMAC-SHA256 for the signing key) from [`aws-lc-rs`](https://crates.io/crates/aws-lc-rs), the crypto library its TLS stack already uses ([rustls' default provider](https://docs.rs/rustls/latest/rustls/#cryptography-providers)), and no longer depends on `ring`: one library is built instead of two, for s3m and for every crate that uses s3m-core. Requests, signatures and checksums are byte for byte the same. Measured on x86-64: SHA-256 as fast, SHA-1 about four times faster, and the five HMACs of a signature about 0.4 µs slower per request. `just test-unit` and CI run `scripts/one-crypto.sh`, which fails if `ring` is in a build of s3m for any target it is developed or released for. Library (`s3m-core`), **BREAKING**: `s3::tools::sha256_digest` and `s3::tools::sha256_hmac` return `[u8; 32]` instead of `ring::digest::Digest` and `ring::hmac::Tag`: both helpers return plain bytes, whatever library computes them; code that only calls `.as_ref()` on them is unaffected.
* **A listing page gives the cursor it answers (issue #108)**. `ListBucketResult::continuation_token` and `start_after` are the `ContinuationToken` and `StartAfter` of the request as the page echoes them ([ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)). A caller that walks the pages checks them, to know that a page answers the request it sent. Like `key_count`, they are an `Element`: absent, a value (given once, text alone), blank (given once, empty or with blanks alone, which the XML reader cannot tell apart, so never a value that could match what was sent), or malformed (given twice, an element inside), so a malformed echo is never taken for an absent one, and the page is still read. Library (`s3m-core`), **breaking for struct literals and exhaustive patterns**: new public fields of `ListBucketResult`; new type `responses::Element`.
* **A client that takes only the documented success status (issue #107)**. `S3::strict_status()` gives the same client, taking an answer of its S3 actions as success only when it is `200` (what AWS documents for every operation but a DELETE, and taken for a DELETE too), `204` to a DELETE, or `206` to a GET or a HEAD that asks for a part of the object, by a `Range` or a `partNumber` ([PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html), [HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html), [DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html), [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)). Another 2xx, such as [`202 Accepted`](https://www.rfc-editor.org/rfc/rfc9110.html#name-202-accepted) from a gateway that queues requests, says the request was received, not done, and is an error that names the method and the status. It is checked where every action's answer arrives; `without_proxy()` keeps it. `S3::new` and the s3m CLI take any 2xx, as before. Library (`s3m-core`), additive.
* **A client that connects without a proxy (issue #106)**. `S3::without_proxy()` gives the same client, connecting directly: neither its S3 actions nor `S3::client()` go through a proxy, whatever `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` or `NO_PROXY` say. It is for an endpoint whose traffic has to stay where it is, such as plain http on a loopback address. `S3::new` and the s3m CLI keep the proxy from the environment. Library (`s3m-core`), additive.
* **A listing page gives its `KeyCount` (issue #105)**. `ListBucketResult::key_count` is the number of keys the page says it returns ([ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)), as an `Element<u64>`: absent, a value, or malformed (empty, not a number, an element inside, given twice). `contents` is empty both on an empty page and on a page whose entries were not read, so a caller that acts on absence checks the count against what it got. s3m-core does not check it itself, and a malformed count leaves the page readable, so a provider that miscounts or sends a malformed count does not break `s3m ls`. Library (`s3m-core`), **breaking for struct literals**: a new public field of `ListBucketResult`, a response type that only the crate decodes.
* **S3 answers read whole are bounded (issue #104)**. The control answers that s3m-core reads whole (the listings, CreateMultipartUpload, CompleteMultipartUpload, DeleteObjects, the object-lock reads, AbortMultipartUpload, DeleteBucket) are read up to 32 MiB, error documents up to 1 MiB, and a successful CompleteMultipartUpload answer up to 1 MiB too (its result is a few KiB with the blanks S3 sends while it works, and it may be an `<Error>` document), a bucket list up to 256 MiB (AWS pages it, but RustFS answers every bucket at once), and an ACL up to 1 MiB through the new `GetObjectAcl::request_text`, which `s3m acl` uses. A body declared longer is refused before it is read, and one that runs past the limit is refused when it does, so an endpoint can no longer make the process allocate without bound. A page of 1,000 entries with 1,024-byte keys escaped in XML is about 8 MiB ([ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)). An error answer (a status that is not 2xx) whose body is over its limit still gives the error its status, with a note in place of the body; a successful answer over its limit, a 200 completion included, is a size error with no status, since what it says was not read, and a read that fails still names its URL. Text is read as UTF-8, as S3 answers are (the `charset` of a `Content-Type` is not followed). The limits count the bytes read; a byte that is not UTF-8 becomes U+FFFD, so the text of such an answer can be up to three times as long. Streamed downloads are not affected. Library (`s3m-core`), additive: `GetObjectAcl::request_text`.
* **`serde_json` 1.0.157 (issue #103)**. The lockfile moves past [RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649.html), [RUSTSEC-2026-0650](https://rustsec.org/advisories/RUSTSEC-2026-0650.html) and [RUSTSEC-2026-0659](https://rustsec.org/advisories/RUSTSEC-2026-0659.html), which fail the security audit. Only the `s3m` binary uses `serde_json`; no code changes.
* **Multipart uploads from readers, created only where no object is (issue #102)**. `UploadPartReader` uploads one part from a reader whose length and SHA-256 the caller knows, signed with that digest and read once as it is sent ([UploadPart](https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html)), as `PutObjectReader` does for a single PUT; an unsigned request carries the digest as `x-amz-checksum-sha256`. `CompleteMultipartUpload::if_none_match` sends `If-None-Match: *` (signed), so an object over the 5 GiB of a single PUT can be created only if no object is at its key ([CompleteMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html); also on [Cloudflare R2](https://developers.cloudflare.com/r2/api/s3/conditional-operations/) and RustFS): a refusal is `Error::is_precondition_failed()`. A part answered with an empty `ETag`, quoted or not, is an error. An unsigned part carries its `x-amz-checksum-sha256`: on AWS, the upload is created with `ChecksumAlgorithm::Sha256` and each part's checksum is given on completion; Cloudflare R2 answers a SHA-256 checksum on a part with `501 NotImplemented` (it takes CRC32 and CRC32C ones). The path-based `UploadPart` and the s3m CLI are unchanged. Library (`s3m-core`), additive: `s3::actions::UploadPartReader`, `CompleteMultipartUpload::if_none_match`.
* **Host configuration in `s3m-core` (issue #100)**. Reading `config.yml` (its hosts with endpoint, region, keys, monitor rules, `enc_key` and `compress`), resolving a host's credentials (with the `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` overrides) and region, and the directory that holds it (`S3M_HOME`, otherwise `~/.config/s3m`) moved from the CLI into `s3m-core`, so a library user can reach the same hosts. The CLI uses it from there: its behaviour and messages are unchanged. Library (`s3m-core`), additive: the `config` module (`Config`, `Host`, `MonitorRule`, `config_dir`, `S3M_HOME_ENV`); `Config::new` takes any path (`impl AsRef<Path>`), and `Config` and `Host` are `#[non_exhaustive]`, so a new `config.yml` key is not a breaking change.
* **`stream` feature in `s3m-core` (issue #101)**. The streaming engine (`stream`, `progressbar`: resumable multipart uploads with their local state, compression, encryption, progress bars) is behind the `stream` feature, on by default. With `default-features = false`, `s3m-core` is the S3 client and the host configuration alone, without sled, zstd, ChaCha20-Poly1305, `aead-stream`, rkyv, indicatif, bytesize, rand and tempfile (193 crates down to 142). The CLI uses the default and is unchanged; clippy, the docs and the unit tests now also check `s3m-core` without default features.
* **Read a byte range of an object (issue #99)**. `GetObject::range` takes any range of bytes (`start..end`, `start..=last`, `start..` to the end) and sends it as `Range: bytes=first-last` or `bytes=first-` (signed), so only those bytes are streamed ([GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)). A range that ends past the object is answered up to its end; one that starts past it is the server's `416` / `InvalidRange`. The answer has to be `206 Partial Content` with a `Content-Range` from the range's first byte: a server that answers the whole object (`200`), or from another byte, is an error, so a caller never takes other bytes for the range it asked for. A range of a part (`part_number`), which S3 refuses, is refused before any request. An empty range is refused before any request. Without a range nothing changes. The s3m CLI is unchanged. Library (`s3m-core`), additive: `GetObject::range`.
* **Create an object only where none is (issue #98)**. `PutObject` and `PutObjectReader` can send `If-None-Match: *` (signed), so the server stores the object only if no object is at its key, atomically ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html); also on [Cloudflare R2](https://developers.cloudflare.com/r2/api/s3/api/) and RustFS). A refusal is told by `Error::is_precondition_failed()` (`412` / `PreconditionFailed`), also for the second of two creates of the key, and a conflicting request on the key that completed first, such as a delete, by `Error::is_conditional_request_conflict()` (`409` / `ConditionalRequestConflict`: the write can be sent again). Without the option nothing changes. The s3m CLI is unchanged. Library (`s3m-core`), additive: `PutObject::if_none_match`, `PutObjectReader::if_none_match`, `Error::is_precondition_failed`, `Error::is_conditional_request_conflict`.
* **Upload an object from a reader (issue #97)**. A library user can upload a body from any reader (memory, an open file, a file without a name) whose length and SHA-256 it already knows, without writing it to a named file first, and without the second read that `PutObject` makes to sign a file. The request is signed with the given digest ([Signature Version 4, signed payload](https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html)) and the body is streamed once through the managed transport, with its timeouts, in 128 KiB chunks: uploading 256 MiB this way peaks at about 8 MB of memory. A body that ends before its length or has more bytes fails the request before its end is sent, wherever the extra bytes come in the reads; a body that is not its digest is refused by the server (an unsigned request carries the digest as `x-amz-checksum-sha256`). The body has to end at its length; a reader that stays open, such as a pipe, is passed as `reader.take(length)` ([PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)). The s3m CLI is unchanged. Library (`s3m-core`), additive: `s3::actions::PutObjectReader`.

## 0.26.0 🔁 (2026-12-04)
* **Integration tests**. The Podman script and CI use RustFS. For an external test service, set `RUSTFS_ENDPOINT`, `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` in place of the previous `MINIO_*` variables.
* **Dependencies**. Both crates now use `jiff` 1.1. The dependency update includes `rustls` 0.23.48 and `blake3` 1.8.9. Requests preserve UTF-8 metadata values when using `http` 1.6.
* **Retry single-part uploads on transient failures (issue #93)**. `--retries` now sets the attempt budget for single-part uploads too (`0` makes one attempt). Temporary connection, DNS, handshake and request failures, timeouts, and transient responses use capped exponential backoff and jitter. Invalid certificates, non-TLS peers on HTTPS endpoints, local I/O errors and HTTP 501 fail immediately. Retryable responses follow the [AWS SDK retry guide](https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html), [AWS CLI retry guide](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-retries.html), [AWS HTTP 408 troubleshooting](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-troubleshooting.html#http-408-issues), and [S3 error codes](https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html). R2 also reports [client disconnects](https://developers.cloudflare.com/support/troubleshooting/http-status-codes/4xx-client-error/error-499/) as `ClientDisconnect` through its [S3 API](https://developers.cloudflare.com/r2/api/s3/api/). HTTP 520–524 are a [Cloudflare gateway exception](https://developers.cloudflare.com/support/troubleshooting/http-status-codes/cloudflare-5xx-errors/). Each attempt checks the source metadata, derives all payload checksums from the same BLAKE3-verified read ([S3 PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)), and verifies the streamed body. If the source changes during a successful PUT, the upload fails locally and saves no ETag. On a versioned bucket, a successful attempt whose response is lost can leave an earlier identical version that keeps its retention and legal hold. **BREAKING (library, `s3m-core`)**. `UploadRequest` now requires `file_blake3` (the lowercase hexadecimal checksum used to open the upload state) and `file_mtime` (the modification time read with the size before hashing, or `None` to skip comparison with a pre-hash modification time).
* **Report S3 redirects (issue #96)**. When a PUT got a 303, s3m could follow it as a GET and save the receipt's ETag as the uploaded object's ETag. S3 requests now report redirects with their HTTP status, S3 error code and the destination from the response, when supplied. Destination hints omit URL credentials, queries and fragments, show the bucket region when supplied, and distinguish temporary from permanent routing. A redirect never retries an upload or saves an ETag. Bucket listing and Object Lock report redirects before applying provider fallbacks. A redirect from the cached-upload verification HEAD stops the command and preserves the saved ETag. Library (`s3m-core`), additive: `Error::is_redirect()`.
* **Time out stalled S3 connections and transfers (issue #95)**. A stalled connection, upload, or response could hang a request. The managed HTTP/1.1 transport now allows 60 seconds to connect and 60 seconds without observable progress, including all bytes read from the socket and upload bytes written or acknowledged. A resumed send-queue sample gives the upload time to show progress. A fully acknowledged upload has the same idle limit while waiting for the server's reply. When the TCP send queue cannot be sampled, a buffered upload gets five minutes of silence plus time for that request’s estimated buffered bytes to drain at 1 KiB/s, with a 15-minute cap. There is no total transfer deadline. Errors identify the stalled phase and endpoint, including a non-default port. Stalled error bodies keep their HTTP status for retries. **BREAKING (library, `s3m-core`)**. Exhaustive matches on `s3::Error` must handle `ResponseTimeout { endpoint, phase }` and `Transport { endpoint, source }`.

## 0.25.0 🛡️ (2026-11-27)
* **Keep unfinished uploads of the same file separate (issue #85)**: uploading one file to two keys or servers could mix their parts and checksums, hide an upload from `streams ls`, or discard it when cleaning up the other one. Each new destination now has its own state directory and listing ID. New uploads recognize the same endpoint and bucket after signing keys rotate. Older states keep their IDs and their original host check. Completed uploads in an old directory remain removable, even when several destinations have saved ETags. The same file can upload to another destination while a legacy upload runs if its `state.yml` identifies the owner. A single-part retry writes or repairs that file before contacting the server. If a running upload has no readable owner, as can happen with a single-part upload started by 0.24.0, wait for it to finish and retry. If unfinished destinations already shared an old directory, s3m lists each saved ID, keeps the directory and explains how to clear the open uploads. It cannot tell who sent the shared parts. **BREAKING (library, `s3m-core`)**: `Db::new` can choose a different directory from `Db::state_dir(base, file_hash)`. Use the new `Db::path()` for the selected directory and its name for the metadata ID. The new `stream::state::load_metadata` reads its `state.yml`. `Db::open_existing` checks the saved destination before opening the state for use.
* **Clean up multipart uploads that are left open (issue #86)**: a successful single-part retry could leave an earlier multipart upload open, and a failed streamed upload left its parts on the server. s3m now tries to abort those uploads. If the abort fails, s3m prints the command to run it manually. A successful single-part upload still exits successfully; when its abort fails, the saved state records the open upload (it no longer counts as complete, so `streams clean` keeps it), and the next run retries the abort without uploading the file again. A crash while updating `state.yml` could also leave it empty or partial. s3m now replaces that file atomically. If metadata is damaged, both clean commands keep a database with an unfinished upload ID, and `streams ls` explains why. A completed multipart upload can still be cleaned if its metadata is missing or damaged. Listing and resuming wait briefly for cleanup and skip directories it removed. Resume checks the saved parts after it opens the database. Library (`s3m-core`), additive: `AbortMultipartUpload::request_if_open`, `AbortMultipartUpload::command`, `Db::forget_multipart_upload`, `Db::mark_abort_pending`, `Db::abort_pending`, `Db::forget_etag`, and the `StreamAbortFailed` error context.
* **Verify the checksum returned by multipart completion (issue #88)**: s3m reported its own checksum without checking the server's answer. It now compares them when the answer has a value for the same algorithm that is also a composite checksum (`<value>-<number of parts>`, which is what s3m computes); white space around the value is ignored, and a full-object value is not compared. If they differ, s3m reports both values and says the object was stored. It clears the finished upload from saved state so a rerun uploads it again.
* **Stop a multipart upload when its source file changes (issue #89)**: s3m could complete an upload, with exit 0, after the file was cut short, grew, or was rewritten at the same size while it was read, so the object mixed two versions of the file. Before sending parts, s3m now checks that the file's size and modification time are still the ones it read when it computed the file's hash, and it checks them again before completing. **A file that grows during the upload now fails** (in 0.24.0 it was uploaded with the bytes it had at the start): to upload a file that is still being written, use `--pipe`. **BREAKING (library, `s3m-core`)**: `MultipartUploadRequest` has a new public field `file_mtime` (the modification time read with the size, or `None` to check only the size). When those checks detect a change, s3m aborts any open upload, clears its saved state after a successful abort, and asks you to run the upload again. If the abort fails, s3m keeps the state and prints the manual abort command. A part that reads fewer bytes than planned still fails before it is sent.
* **Hide signing credentials in verbose logs (issue #87)**: `-vv` could print the access key ID and request signature. Request logs now hide the values of `Authorization` and `X-Amz-Security-Token` while showing the other headers, and the configuration, host and client dumps show `<redacted>` for the access key ID (or `<empty>` when none is set). Library (`s3m-core`): the `Debug` output of `Credentials` no longer contains the access key ID.
* **Version listings with delete markers between versions (issue #91)**: `get --versions` and `rm -b --recursive` failed with `XML parse error: duplicate field Version` when a page listed a version, then a delete marker, then another version, which is the order AWS S3 uses (by key). Repeated elements of an answer may now come in any order; the same goes for the deleted keys and errors in the answer to a batch delete.
* **`get --versions` lists every version (issue #90)**: the command printed the first page of the version listing and exited 0, so a key with more versions than one page holds (1,000 on AWS S3) showed only the first ones. It now follows the listing to its last page, and fails if a truncated page doesn't say where the next one starts. Library (`s3m-core`): `ListObjectVersions` has the public fields `key_marker` and `version_id_marker`; **BREAKING**: `ListVersionsResult` has the new public fields `next_key_marker` and `next_version_id_marker`, so code that builds the struct or matches all its fields needs them.
* **An upload the server no longer has is forgotten (issue #84)**: when the multipart upload saved in the local state was gone on the server (aborted by hand or by a lifecycle rule for incomplete uploads, or completed by an earlier run whose answer was lost), every run and every `streams resume` sent the parts to the dead upload id and failed with `NoSuchUpload`, and neither `streams clean` nor `--clean` removed the state. The first `NoSuchUpload`, on a part or on the completion, now ends the run without retries, removes the saved upload, and says that running the upload again starts a new one. Only an S3 `<Error>` document with `404` counts (or one in a `200` answer to the completion), and only when the host's endpoint, bucket and keys are the ones the upload was started with. After a change of any of them the state is kept and s3m doesn't abort the upload either (#80, #83), because another server's answer says nothing about it; the error says to give the host its earlier settings to resume or abort the upload. This also completes the recovery after a failed abort (#80, #83): once the upload is aborted with the `s3m rm ... --abort` command from the error, the next run reports that it is gone and removes its state, and the run after that starts over.
* **A resumed upload can no longer be completed with parts missing (issue #83)**: s3m saved the upload id and then wrote the list of parts one by one. Killed in between, it left a list with only the first parts; the next run or `streams resume` uploaded those, completed the upload and exited 0 with an object shorter than the file. The list is now written in one atomic step. A saved list that lacks parts gets them added before anything is sent, and the upload is only completed when the uploaded parts hold exactly the file's bytes. Saved parts that are not parts of the file can't be finished: the multipart upload is aborted and forgotten, the error says so, and the next run starts a new one (if the abort fails, the error gives the `s3m rm ... --abort <upload id>` command). A state that can't be read or written is not such a case: the upload is left as it is. Library (`s3m-core`), additive: `Db::create_parts`, `Db::pending_part_ranges` and `Db::uploaded_part_ranges`.
* **Responses from servers that omit optional elements (issue #81)**: `ls`, `ls --multipart`, `get --versions`, `du`, `rm --older-than`, `rm --recursive`, `rm -b --recursive` and `monitor` failed with `XML parse error: missing field ...` when a listing left out an element s3m doesn't need, as `<Prefix>` was on Cloudflare R2 (#78). These are now optional: `StorageClass` of an object, version or upload, `ETag` of an object or version, the `ID` of an owner or initiator, `KeyMarker` of a version listing, `IsLatest` and `LastModified` of a delete marker, and the `Name`, `Bucket`, `MaxKeys` and `MaxUploads` a listing echoes back. The same goes for the `Bucket`, `Key` and `Location` that the answers to starting and completing a multipart upload echo back. Those two answers are now checked by their document type instead (`InitiateMultipartUploadResult`, `CompleteMultipartUploadResult`), so no other XML document with an `<ETag>` can pass for a completed upload. The answer must be exactly one such document, with nothing around it but white space, the XML declaration, comments and processing instructions, a completion must carry a non-empty `ETag`, and only an `<Error>` document counts as an S3 error. The object, version and multipart listings are checked by their document type too. In `--json` output a missing `etag` or `storage_class` is an empty string. An error of a batch delete without a `<Message>` prints its code. `IsTruncated` and each entry's key, size and date stay required, so a listing can't be cut short without notice. AWS S3, Cloudflare R2 and RustFS send all of these; nothing changes there.
* **`s3m-core` documentation on docs.rs (issue #82)**: docs.rs has had no documentation for `s3m-core` since 0.21.0, because a redundant link in the crate's top-level docs is an error under the workspace's `warnings = "deny"`. The link is fixed, and CI now builds the docs (`cargo doc --workspace --no-deps`, also `just doc`), so a rustdoc warning fails a pull request and not the docs.rs build after a release. The crate's documentation link on crates.io now points to docs.rs.
* **`--checksum` on Cloudflare R2 (issue #73)**: with `--checksum`, s3m sent `Content-MD5` together with `x-amz-checksum-<algorithm>`, and R2 rejects the pair (`You can only specify one non-default checksum at a time`). Like the AWS SDKs, the additional checksum now replaces `Content-MD5` on single-part uploads and on the parts of a multipart upload; uploads without `--checksum` still send `Content-MD5`. A single-part upload with Object Lock parameters and `--checksum` also sends `x-amz-sdk-checksum-algorithm`, which the S3 API asks for when there is no `Content-MD5`. Completing a multipart upload no longer sends the composite `x-amz-checksum-<algorithm>` header, which R2 answers with `InvalidDigest`: the parts' checksums stay in the request body, and the server derives the same value from them.
* **The upload output names its hashes (issue #74)**: the upload printed the BLAKE3 hash that identifies the local file as `checksum: <hex>`. Next to `--checksum sha256` it read like a SHA-256 that didn't match the object. The line is now `blake3: <hex>` (stdout, `-v` log and spinner); scripts that match `checksum:` need updating. With `--checksum`, the upload also prints the value sent to S3 with its algorithm, for example `sha256 (base64): ...`, which can be compared with the object's `x-amz-checksum-*`. For a multipart upload it is the composite value, `<checksum of the part checksums>-<number of parts>`.
* **Multipart uploads print the response headers (issue #75)**: a multipart upload printed only the `ETag`. It now prints `Version ID`, `Server-side encryption`, `Expiration` and `Previous object size` when the server sends them, like a single-part upload. When the server answers the completion of a multipart upload with `200 OK` and an `<Error>` document, s3m reports that S3 error (code, message, request id), not an XML parse error; the uploaded parts are kept and the next run retries only the completion (unless the error is `NoSuchUpload`, see #84). A reported header with bytes outside ASCII is shown as far as it can be read and never fails an upload the server has stored; control characters and Unicode line separators in it are shown escaped, so the report keeps one line per value. `get -m` shows such a header too, where it used to fail with `failed to convert header to a str`; an `ETag` that isn't ASCII is left out, because it is compared and must never be rewritten. **BREAKING (library, `s3m-core`)**: `CompleteMultipartUploadResult` has a new public `headers` field, so code that builds the struct or matches all its fields needs it.
* **Streamed uploads print the full report (issue #76)**: uploads from STDIN (`--pipe`) and compressed or encrypted uploads printed only the `ETag`. They now print the same lines as file uploads: `ETag`, then `Expiration`, `Previous object size`, `Server-side encryption` and `Version ID` when the server sends them.
* **`--checksum` is rejected when the host compresses or encrypts (issue #76)**: the `--compress` flag already conflicted with `--checksum`, but with `compress: true` or `enc_key` in the host's config the flag was accepted and silently ignored: no checksum was sent or stored. It now fails before any request with `--checksum can't be used with compression or encryption`.
* **BREAKING (library, `s3m-core`)**: the streamed upload functions (`stream_stdin`, `stream_compressed`, `stream_encrypted` and their combinations) return the labelled report (`ETag: "..."`, plus the response header lines) like `upload` and `upload_multipart`, no longer the bare `ETag`.
* **A part checksum the server doesn't implement fails at once (issue #80)**: Cloudflare R2 answers `501 NotImplemented` to a multipart part that carries a SHA-1 or SHA-256 checksum (it accepts crc32 and crc32c). s3m used to send every part three times before failing, and left the multipart upload open. When the first parts are rejected that way with an answer that names the checksum, for any `--checksum` algorithm and any server, s3m now stops, aborts the upload so the next run starts a new one, and says what to do: `the server doesn't support sha256 checksums on the parts of a multipart upload, and the upload was aborted. Use another --checksum algorithm (Cloudflare R2 accepts crc32 and crc32c on multipart uploads), or a --buffer larger than the file to upload it as a single part.` If the abort fails, the error says so and gives the `s3m rm ... --abort <upload id>` command. A 501 after a part was already accepted is retried like any other error. The `--checksum` help mentions the limitation.
* **A resumed multipart upload keeps its `--checksum` (issue #77)**: the local upload state now records the additional checksum algorithm the multipart upload was created with, and a resume continues with it. `s3m streams resume <id>` prints the `<algorithm> (base64): ...` line like the original upload. When s3m had stopped before recording the parts, running the upload command again creates them with the checksum the server expects. A state written by an older s3m has no record; its recorded parts decide then. Running the command again with another `--checksum` continues with the original one, because the server's upload is bound to it, and prints `warning: resuming the upload in progress with the checksum it was created with (...), not ...`. The checksum line is printed only when every part has a checksum of that algorithm. Library (`s3m-core`), additive: `Db::save_upload_checksum`, `Db::upload_checksum`, `Db::resume_checksum`, `Db::parts_checksum_algorithm` and `ChecksumAlgorithm::name`.
* **`ls <host>` on Cloudflare R2 (issue #79)**: listing buckets has sent `max-buckets` since 0.23.0, and R2 answers `501 NotImplemented` for that parameter. s3m now asks again without it when a server answers `501` or `NotImplemented`, and leaves it out for the rest of that listing. `--number` still limits the list, because s3m enforces it. AWS S3 is unaffected.
* **`ls` on Cloudflare R2 (issue #78)**: listing a bucket without a prefix (`s3m ls r2/bucket`, and `du`, `rm --older-than` and `monitor` rules on a whole bucket) failed with `XML parse error: missing field Prefix`. R2 leaves `<Prefix>` out of the response when the request has no prefix, and s3m required it. A missing `<Prefix>` now means an empty prefix.
* **Anonymous uploads (`--no-sign-request`)**: an unsigned request dropped every header, not only the authorization. Uploads went out without `Content-Length` (chunked), without `Content-MD5` or the `--checksum` header, and without `--acl`, `--meta` and Object Lock headers, and servers rejected them (`UnexpectedContent` on RustFS). Unsigned requests now carry all of these, so uploading to a bucket that allows anonymous writes works, multipart and `--checksum` included. Anonymous listing and downloads work as before. One request changed on the wire: an unsigned `get -m` now sends `x-amz-checksum-mode: ENABLED`, as the signed one always did (AWS S3 accepts it on a public bucket).
* **Upload state lock**: starting or resuming an upload waits up to a quarter of a second when the lock of its local state is still held. Reopening the state right after releasing it in the same process (as `streams resume` does) could fail with `could not acquire lock`, because the state database (sled) can keep the lock for a moment after its handle is dropped. A lock held by another s3m that is still uploading is reported as before, and `streams ls`, `show` and `clean` don't wait.
* **Missing keys are reported before any request**: a host without `access_key` or `secret_key` (or with a misspelled one, such as `acess_key:`) used to send requests with an empty credential, which the server rejected with a signature error that didn't name the cause. s3m now stops first with `hosts.<host> has no access_key in the config; set it, or use --no-sign-request for a public bucket` (exit 1). `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` still replace the config's keys (the message says so when one is set but empty), and `--no-sign-request` still needs no keys. `streams resume` now honours `--no-sign-request` too; it used to sign anyway. `share` always needs the keys, since a presigned URL is signed: without them it used to print a URL signed with empty keys, also with `--no-sign-request`, and now exits 1. With the keys set, `share` prints the signed URL with or without `--no-sign-request`, as before. Unknown keys in the config are still ignored.
* **`bucket` in a host's config is not a default bucket**: the README showed `bucket: my-bucket  # optional default bucket`, but s3m never used the setting. The bucket always comes from the path (`host/bucket/key`), so for example `s3m ls r2` lists the buckets, not the objects of a default bucket. The README no longer shows it. Configs that set it keep working, and the setting is still ignored.

## 0.24.0 🐳 (2026-11-24)
* **Container image (issue #72)**: every release is published as `ghcr.io/s3m/s3m:X.Y.Z` (plus `X.Y`, `X` and `latest`) for `linux/amd64` and `linux/arm64`. The image holds the static musl binary at `/s3m` (the entrypoint) on distroless `static` (CA certificates, non-root user, no shell). The binary is the same file as in the release tarball for that architecture, so it matches `SHA256SUMS`, and the release fails if it doesn't. The image has a build provenance attestation (`gh attestation verify oci://ghcr.io/s3m/s3m:X.Y.Z --repo s3m/s3m`). The README shows how to use it as a Kubernetes image volume.
* **`S3M_HOME`**: when set, this directory replaces `~/.config/s3m` for the default `config.yml` and for the local upload state (`streams/`). The image sets it to `/tmp/s3m`.
* **Read-only home**: s3m no longer creates `~/.config/s3m` at startup. Every command used to fail with `unable to create: ~/.config/s3m` when the home directory was read-only or missing (a pod with `readOnlyRootFilesystem`, a `FROM scratch` image). Commands that keep no local state now work without a writable home; the upload state directory is created when an upload first writes to it. Without a home directory the fallback is the system temp directory (`$TMPDIR`), no longer a hard-coded `/tmp`.
* **Uploading an unchanged file checks the server**: s3m remembers the `ETag` of each completed upload of a file (same content and modification time) to a key, and skipped the next upload of that file without sending any request. When the object had been deleted, replaced or expired on the server, s3m still printed the old `ETag` and exited 0, so the object stayed missing. It now sends a `HEAD` request first and skips the upload only when the object still has that `ETag`. Otherwise it uploads again from scratch, multipart uploads included. Credentials that can write but not read (`HEAD` refused) now always upload. On a bucket that refuses overwrites (Object Lock, R2 bucket lock), re-uploading a file that is still there is skipped as before, without an error.
* **Fixes**:
  * File uploads printed the label twice (`ETag: ETag: "..."`). They now print `ETag: "..."`, like streamed uploads and skipped uploads.
  * A new multipart upload could complete with parts left by an earlier interrupted upload of the same content (another key, or the same file after its modification time changed), and S3 rejected it with `InvalidPart`. Starting a new upload now clears them.
  * A missing temp directory (`$TMPDIR` pointing nowhere, or no `/tmp` as in a `FROM scratch` image) made every command exit 2 with `invalid value ... for '--tmp-dir'`, even `ls` and `show`. The `--tmp-dir` default is now resolved only when an upload needs it.
  * The unchanged-file skip compares only the `ETag`, so `--meta`, `--acl` and Object Lock flags are not applied to an object that is already there. This is now documented.
* **Library compatibility (`s3m-core`)**: additive only. `stream::db::Db` gained `cached_etag()` and `forget_upload()`.
* **Dependencies**: `cargo update`. Every direct dependency was already at its latest version. The update moves the bundled Zstandard to 1.6.0 (`zstd-sys` 2.2, `zstd-safe` 8.4, `zstd` 0.14.5), so newly compressed objects may not be byte-identical to output from older releases. Frames from either build still decode with the other.
* CI: Test & Build builds the amd64 image and runs it as non-root on a read-only root file system, so a broken image fails before a release.

## 0.23.0 ⏰ (2026-11-21)
* **`ls` limits and pagination (issue #70)**: listing now follows every page for objects, buckets and multipart uploads instead of returning one page. `--number/-n N` is a client-enforced **total** limit on printed results, counted after `--older-than` filtering, and no longer a per-request page size. `--number 0` lists nothing and sends no list request. Age-based deletion (`rm --older-than`) stays unlimited. The `--json` output schema is unchanged: no keys were added or removed.
* `ls --multipart` honours `--prefix`, and `--start-after` maps to the key marker only.
* **`chrono` replaced by `jiff`**: both crates now use [`jiff`](https://crates.io/crates/jiff) 1.0 to parse and format timestamps. `chrono`, flagged as unmaintained (RUSTSEC-2026-0543), is no longer a dependency of `s3m` or `s3m-core`. Output is unchanged: listings still show `2026-03-14 12:00:00 UTC`, `--json` timestamps keep the `+00:00` offset, and Object Lock dates are still sent as `2027-01-01T00:00:00Z`.
* **`--version` shows the build commit**: `s3m -V` still prints only the version (`s3m 0.23.0`). `s3m --version` now follows rustc's format, `s3m 0.23.0 (<commit> <date>)`, with a 9-character commit hash and the commit date. A crates.io build (`cargo install s3m`) shows the hash without a date.
* **Fixes**:
  * `get --force` no longer empties an existing file when the response has no `Content-Length`. The response is checked before the destination is touched.
  * `-vv` no longer prints the host `enc_key` in the debug log.
  * `--decrypt` works without a config file. It used to fail when `~/.config/s3m/config.yml` didn't exist.
  * `monitor` reports a rule whose `age` is out of range as a failed check instead of crashing.
  * The last part of a streamed upload (`--pipe`, `--compress` or encryption) is now retried like every other part. It used to get a single attempt.
  * `--older-than` rejects a duration too large to represent instead of crashing.
  * Very large `-k/--kilobytes` values no longer overflow the throttle calculation.
  * A failed multipart part now waits at most 30 seconds before its next attempt, the same as streamed parts. The wait used to double without limit (`-r 20` could wait about 3 days before the last attempt), and very large `--retries` values could overflow it.
* **BREAKING (invocations that used to be accepted)**:
  * A host-only target (no bucket, for example `s3m ls s3`) now rejects `--multipart`, `--prefix` and `--start-after` before any request, as it already did for `--older-than`.
  * `object-lock --bypass-governance` is rejected on a bucket target and on a legal-hold-only change. These used to be accepted and now exit 1.
  * `object-lock get --version-id` is rejected on a bucket target. The help text always said object only.
  * `object-lock` on a bucket that doesn't exist now exits 1 with the S3 error instead of reporting "not enabled" with exit 0.
  * `share --expire` enforces the documented range of 1 to 604800. Other values exit 2 instead of printing a URL.
  * `--retries 0` no longer reports success after making no attempts. On a multipart upload where the initiate request succeeds but the part uploads fail, it used to send no part requests, complete the upload anyway and exit 0. It now makes a single attempt, so that failure exits 1. An unreachable endpoint always failed, because the initiate request itself can't connect. `--retries N` means N attempts, not N retries, and applies to multipart parts and streaming requests only. A plain upload smaller than the buffer is one `PutObject` request and is never retried.
  * `--clean` surfaces cleanup errors with a nonzero exit instead of exiting 0.
  * A missing default config file exits 1 with an error naming the file, instead of a clap usage error with exit 2.
* **Library compatibility (`s3m-core` and `s3m`)**:
  * `s3m-core` is source-breaking only for struct-literal construction (E0063): `ListBuckets` gained `continuation_token`. `ListMultipartUploads` gained `prefix`, `key_marker` and `upload_id_marker`. `ListAllMyBucketsResult` gained `continuation_token`. Every `new(max)` constructor keeps its signature, and the max-* fields are still per-request page limits. Code that uses `::new()` or `..Default::default()` is unaffected.
  * `s3m::cli::Host::enc_key` changed from `Option<String>` to `Option<SecretString>`, because `-vv` was printing it in verbose logs.
  * `RequestOptions::set_retries` now keeps at least one attempt and caps values above `u32::MAX` instead of silently falling back to 3.
  * `s3m` time types moved from `chrono` to `jiff`: `cli::age_filter::AgeFilter::new` and `duration` use `jiff::SignedDuration` (was `chrono::Duration`), `AgeFilter::matches` and `parse_last_modified` use `jiff::Timestamp` (was `DateTime<Utc>`), and `cli::actions::object_du::DailyUsage::day` is a `jiff::civil::Date` (was `chrono::NaiveDate`). The public `s3m-core` API has no time types and is unaffected.
* **Compression**: the dependency update moved the Zstandard encoder (`zstd-safe` 8.2 to 8.3). Newly compressed objects are no longer byte-identical to output from older releases. Frames from either build still decode with the other, so this isn't data loss.
* CI: pull requests fail when GitHub cannot verify a commit's signature. Sign every commit you submit.
* Docs: the README no longer shows a `--throttle` flag (the flag is `--kilobytes/-k`) and now describes `--buffer` in bytes, with values below 5 MiB raised to 10 MiB.

## 0.22.0 🧹 (2026-11-09)
* **`rm --recursive` on an object prefix (issue #68)**: `s3m rm s3/bucket/integration/18/ --recursive` deletes every object whose key starts with the literal prefix (including a key equal to the prefix), page by page in `DeleteObjects` batches of at most 1,000, and never deletes the bucket. Empty/nonexistent prefixes are successful no-ops; listing, request and per-object errors give a non-zero exit with the number of objects already removed. In versioned buckets only delete markers are added and earlier versions are retained. A prefix without a trailing `/` prints a warning on stderr, since it also matches sibling keys such as `integration/180/...`.
* **BREAKING (safety)**: `--bucket` combined with an object key or prefix (for example `rm -b s3/bucket/key`) is now rejected; previously the key was silently ignored. `--recursive` without `--bucket` requires a non-empty prefix and conflicts with `--older-than`, `--version-id` and `--abort`.
* `s3m-core`: `DeletedObject` gained a `delete_marker: bool` field.
* Updated `serde-saphyr` to 2.1.
* Test harness: removed legacy duplicate MinIO test helpers and consolidated on `RustFSContainer` in `tests/common/rustfs.rs`.

## 0.21.1 (2026-10-24)
* Updated dependencies to fix security advisories in `ctutils`, `rustls-webpki`, and `webpki-root-certs`.

## 0.21.0 💎 (2026-10-17)
* **Security audit**: updated `rustls` to 0.23.46 (RUSTSEC-2026-0346, RUSTSEC-2026-0347, RUSTSEC-2026-0348, RUSTSEC-2026-0349) and replaced `serde_yaml_ng` with `serde-saphyr`, dropping the unmaintained `unsafe-libyaml` (RUSTSEC-2024-0449).
* **Config parsing with `serde-saphyr`**:
  * **BREAKING**: unquoted `~` and `null` (any case) in `access_key`, `secret_key`, `prefix` or `suffix` are now YAML nulls and parse as empty strings; before they were the literal text. Quote the value (`suffix: "null"`) to keep the literal.
  * Duplicate keys in any mapping, such as a repeated host or bucket name, are now rejected instead of silently using the last entry.
  * YAML 1.1 booleans (`yes`/`no`, `on`/`off`, `y`/`n`, any case) and quoted `"true"`/`"false"` are now accepted for `compress`, as are YAML merge keys (`<<`).
  * Parse errors name the field and report the line and column (`hosts.s3.compress: invalid boolean at line 6, column 15`) without echoing the config line, so `secret_key` values never appear in error output.
  * Empty values such as `prefix:` or `access_key:` still parse as empty strings.
* Stream `state.yml` files written by older versions still load, so interrupted uploads can be resumed after upgrading.

## 0.20.1 (2026-09-19)
* Updated dependencies and switched integration tests from MinIO to RustFS.

## 0.20.0 🔒 (2026-08-16)
* **Nonce hardening (code-scanning alert #9)**: the streaming-encryption nonce is now generated directly as a CSPRNG-random `[u8; 7]` (`rng().random()`) instead of zero-initializing a buffer and overwriting it with `fill_bytes`. Behavior is unchanged — the nonce was already random — but the refactor clears a `rust/hard-coded-cryptographic-value` false positive that CodeQL raised because it did not model the in-place `&mut` fill.
* **Dependencies — upgraded to the latest set, including semver-incompatible majors** (`cargo upgrade --incompatible` + `cargo update`):
  * `chacha20poly1305` 0.10 → **0.11** (pulls in `aead` 0.6). `aead` 0.6 removed its bundled `stream` module — it now lives in the standalone **`aead-stream`** crate, which is a new direct dependency of `s3m-core` (`EncryptorBE32` / `DecryptorBE32` STREAM primitives). `aead` 0.6 also switched from `generic-array` to `hybrid-array`, dropping the old panicking `From<&[u8]>` key conversion (see the breaking note below).
  * `quick-xml` 0.39 → **0.41**; `testcontainers` (dev) 0.27 → **0.28**. All other dependencies were already at their latest versions.
* **BREAKING (`s3m-core` public API)** — encryption/decryption setup is now fallible, since `aead` 0.6 made 32-byte key construction fallible:
  * New `stream::cipher_from_key(&SecretString) -> Result<ChaCha20Poly1305>` builds the cipher, returning an error if the key is not exactly 32 bytes.
  * `stream::init_encryption(..)` now returns `Result<(ChaCha20Poly1305, [u8; 7])>` (was `(ChaCha20Poly1305, [u8; 7])`).
  * `stream::init_decryption(..)` now returns `Result<DecryptorBE32<ChaCha20Poly1305>>` (was `DecryptorBE32<ChaCha20Poly1305>`).
  * Call sites must add `?`/handle the `Result`. In practice the error path is unreachable in the CLI, where the key length is validated to 32 bytes upstream. The `EncryptorBE32`/`DecryptorBE32` STREAM types are now imported from `aead-stream` rather than `chacha20poly1305::aead::stream`.
* **Versioning — aligned & centralized**: `s3m` (bin) and `s3m-core` (lib) now share a single version defined once in `[workspace.package]` and inherited by both crates via `version.workspace = true` — both are **0.20.0** — replacing the previous independent-versioning policy.

## 0.19.0 ⚽ (2026-06-27)
* **S3 Object Lock (WORM)**: new support for write-once-read-many retention and legal holds (issue #67).
  * `s3m cb --object-lock <host>/<bucket>` creates a bucket with Object Lock enabled (which also enables versioning).
  * Uploads accept `--object-lock-mode GOVERNANCE|COMPLIANCE` with `--retain-until <RFC3339>` (the two are required together) and/or `--legal-hold`. Settings apply across every upload path — regular, multipart, `--pipe`, compressed, and encrypted streams. When a lock-carrying upload hits a bucket that is not Object-Lock-enabled, S3 returns `InvalidRequest` and `s3m` appends a hint to create the bucket with `--object-lock`.
  * New `s3m object-lock get/set` command. On a **bucket** target it manages the default retention rule (`--mode` + `--days`/`--years`) so every new object inherits retention without per-upload flags; on an **object** target it gets/sets per-object retention (`--mode` + `--retain-until`, with `--bypass-governance` to shorten GOVERNANCE) and legal hold (`--legal-hold on|off`). `--version-id` targets a specific version; `--json` for machine-readable output.
  * `s3m rm` gains `--version-id` (delete a specific object version instead of inserting a delete marker) and `--bypass-governance` (delete GOVERNANCE-locked versions, requires `s3:BypassGovernanceRetention`). On a versioned bucket a keyed delete now reports that a **delete marker** was created (existing versions retained), so a successful `rm` is no longer mistaken for data removal.
  * `s3m rm -b --recursive` is now **version-aware**: it enumerates object versions and delete markers (via `ListObjectVersions`) and removes them before deleting the bucket, so it can empty versioned / Object-Lock buckets (previously it only deleted current keys, leaving versions behind and failing `DeleteBucket`). Retained versions are still refused unless `--bypass-governance` is given, and COMPLIANCE retention can never be bypassed.
* **`s3m-core` — reusable Object Lock API**: new `ObjectLock` / `ObjectLockMode` types (re-exported at the crate root) carried via `RequestOptions::object_lock`; `CreateBucket::new` takes an `object_lock_enabled` flag and `PutObject::new` / `CreateMultipartUpload::new` take an `Option<ObjectLock>`, emitting the `x-amz-bucket-object-lock-enabled` and `x-amz-object-lock-*` headers. Object Lock can only be enabled at bucket creation. Added six new actions — `Get`/`PutObjectLockConfiguration`, `Get`/`PutObjectRetention`, `Get`/`PutObjectLegalHold` — with response types `ObjectLockConfiguration`/`ObjectRetention`/`ObjectLegalHold`. Added unit tests for header/body emission plus MinIO-backed e2e tests (lock-enabled upload succeeds; plain-bucket upload rejected; bucket default retention round-trips; per-object retention and legal hold round-trip).
* **BREAKING (`s3m-core` public API)** — call sites must be updated when moving from 0.18.x to 0.19.0:
  * `CreateBucket::new(acl)` → `CreateBucket::new(acl, object_lock_enabled: bool)`.
  * `PutObject::new(..)` gains a trailing `object_lock: Option<ObjectLock>` argument.
  * `CreateMultipartUpload::new(..)` gains a trailing `object_lock: Option<ObjectLock>` argument.
  * `RequestOptions` gains a public `object_lock: Option<ObjectLock>` field (only affects exhaustive struct-literal construction; `RequestOptions::new()` / `..Default::default()` are unaffected).
  * `DeleteObject::request` now returns `DeleteObjectOutput { delete_marker, version_id }` instead of `String` (the old value was the — usually empty — response body). `DeleteObject` also gains `version_id(..)` / `bypass_governance(..)` builders and `DeleteObjects` gains `bypass_governance(..)` (additive).
  * All other changes are additive. The `0.x` minor bump (0.18 → 0.19) signals this incompatibility, so Cargo will not auto-upgrade dependents.

## 0.18.2
* **Release packaging — aarch64 (ARM64) Linux**: the deploy workflow now builds `.deb` and `.rpm` packages (plus the musl binary tarball) for `aarch64-unknown-linux-musl` on a native ARM runner, alongside the existing x86_64 artifacts. The RPM architecture is set explicitly via `--arch`, and `cargo deb` is invoked with `--target` so the Debian architecture (`amd64`/`arm64`) and binary path are correct per build.
* **Dependencies**: cargo update to the latest compatible set. `time` is pinned to `0.3.47` — `time 0.3.48` fails to compile (`E0119` conflicting `From` impls in its `format_description` parser) when `bollard` (via the `testcontainers` dev-dependency) is built; the pin can be dropped once a fixed `time` is released.

## 0.18.1
* **`s3m-core` — fully typed public `s3` API**: `S3::endpoint`, `s3::request::{request, multipart_upload, upload}`, `Signature::{new, sign, presigned_url}`, `tools::calculate_part_size`, the `checksum::` digest helpers, and the internal `DeleteObjects`/`CompleteMultipartUpload` body helpers now return typed errors (`s3::error::Result` / `Result<_, s3::Error>` / `std::io::Result`) instead of `anyhow::Result`, so the reusable `s3` surface no longer leaks `anyhow` (only the deliberate `From<anyhow::Error>` bridge remains, to convert internal helpers inward). Added `Error` variants `Url`, `HeaderName`, and `HeaderValue`, plus a `From<tokio::task::JoinError>` conversion. Behavior is unchanged (the CLI already consumed these via `?`).
* **`s3m-core` — re-exports**: `ApiError` and the `Result` alias are now re-exported from the crate root (alongside `S3`/`Credentials`/`Region`/`RequestOptions`/`Error`).
* **`s3m-core` — README**: fixed the crates.io README (removed rustdoc doctest-hidden `#` lines that rendered literally; corrected an `s3_core::Error` → `s3m_core::Error` typo; added an Installation section covering `s3m-core` plus the `tokio`/`secrecy`/`anyhow` deps the example uses directly).
* **CI publish hardening**: removed `continue-on-error: true` from the crates.io publish job and switched the script to `set -euo pipefail`, so a *genuine* publish failure now marks the workflow red instead of being silently swallowed. Routine `s3m`-only releases still stay green on their own — the unchanged `s3m-core` is detected as already-published and skipped in-script (returning `0`), and a genuine `s3m-core` failure now aborts before attempting the dependent `s3m` publish.

## 0.18.0 🛸
* **`s3m-core` — symmetric decode API (restore side)**: Added the counterparts of the encode primitives so the library can *restore* data, not just upload it: `decompress_chunk` (zstd decode, handles concatenated frames, **bounded by a `max_output` cap** to guard against decompression bombs on untrusted data), `init_decryption` + `decrypt_chunk` (ChaCha20-Poly1305 streaming decrypt), and `parse_nonce_header`. This makes `s3m-core` fully reusable for download/restore workflows (e.g. backup tooling) without depending on the CLI. Added round-trip unit tests (compress↔decompress incl. multi-frame and the size-limit guard, encrypt↔decrypt with framing, nonce-header parse).
* **CLI delegates to `s3m-core`**: `s3m --decrypt` and the streaming download-decrypt path (`get` on encrypted objects) now call the shared `s3m-core` decode primitives instead of duplicating the logic. Behavior is unchanged (verified by the existing decrypt unit test and the `get`+decrypt e2e round-trip).
* **`monitor`: optional `prefix`**: Monitor bucket rules no longer require `prefix` — when omitted (or empty) the rule scans the whole bucket, with `suffix`/`age`/`size` still applied. An empty `prefix` is omitted from the metric labels/tags (an empty InfluxDB tag value is invalid line protocol; the Prometheus label is dropped too), matching how an empty `suffix` is handled.
* **Hardening**: the streaming download-decrypt path now rejects an absurd per-chunk length frame (corrupt/hostile data) before buffering, instead of accumulating up to ~4 GiB. Note (unchanged, documented limitation): encryption authenticates every chunk (tampering, reordering, and forgery are detected) but does not detect truncation of a stored object.

## 0.17.2
* **CI publish fix**: The crates.io publish step pre-checked version existence via the crates.io API with `curl`, but crates.io rejects the default `curl` User-Agent with `403` — so the check failed, the step tried to republish the already-published `s3m-core 0.17.0`, collided, and never published the binary crate. The step now publishes each crate (`s3m-core` then `s3m`) and treats an "already uploaded" error as a skip, independent of the crates.io API. (Note: `0.17.1` reached GitHub Releases and PackageCloud but not crates.io due to this bug; `0.17.2` restores crates.io publishing.)

## 0.17.1
* **Docs**: Documented the reusable `s3m-core` library in the README — a new "Use as a library" section with a typed-`Error`/`RequestOptions` example, an `s3m-core` crates.io badge, and a `### Concurrency` note explaining the cgroup-aware `available_parallelism()` default for `-n/--number`.
* **CI**: Bumped `codecov/codecov-action` from `v5` to `v7` (Node 24 runtime + template-injection security fix from v6.0.1).
* **Packaging**: Trimmed the PackageCloud distribution lists to currently-supported releases (e.g. Debian `bookworm`/`trixie`, Ubuntu `jammy`/`noble`, Fedora `43`/`44`, EL `9`/`10`, openSUSE `15.6`/`16.0`).
* **Dev tooling**: Fixed the `.justfile` recipes that regressed after the workspace split — `test-unit`, `clippy`, and `coverage` now run with `--workspace` so the `s3m-core` crate is included.

## 0.17.0 🪐
* **Security (transitive)**: Refreshed `Cargo.lock` to clear `cargo audit` advisories in transitive dependencies: `rustls-webpki` (RUSTSEC-2026-0104, reachable panic in CRL parsing, reached via `reqwest`), `rkyv` (RUSTSEC-2026-0122, unsound `clear` use-after-free), and `astral-tokio-tar` (RUSTSEC-2026-0112/0113/0145, dev-only via `testcontainers`). No production source changes were required.
* **cgroup-aware concurrency**: Replaced `num_cpus::get_physical()` with `std::thread::available_parallelism()` for the default concurrent-request count via a new `tools::default_concurrency()` helper. Unlike physical-core counting, this respects cgroup CPU quotas and CPU affinity, so the default no longer over-subscribes when running under a container CPU limit (the primary deployment target). Behavior note: on hyper-threaded bare metal the default may rise (logical vs. physical cores); set `-n/--number` to pin an explicit value.
* **Dependency hygiene**: Dropped the `num_cpus` dependency, trimmed `tokio` from the `full` feature set to only the features actually used (`rt-multi-thread`, `macros`, `fs`, `io-std`, `io-util`, `sync`, `time`), and moved the test-only `temp-env` crate to `[dev-dependencies]`.
* **Library reusability — decoupled options**: Moved the per-transfer options struct out of the CLI module into `s3::options::RequestOptions`, so the `s3` module no longer depends on any CLI types. `cli::globals::GlobalArgs` is now a thin alias of it, keeping the binary unchanged. Added curated top-level re-exports (`s3m::{S3, Credentials, Region, RequestOptions, Error}`) so external consumers avoid deep module paths.
* **Library reusability — workspace split**: Extracted the S3 client and streaming engine into a new `s3m-core` library crate (containing the `s3`, `stream`, and `progressbar` modules); the `s3m` binary crate now depends on it and re-exports it, so `s3m::s3::…` / `s3m::stream::…` paths and the CLI are unchanged. `s3m-core` pulls in none of the CLI dependencies (clap, colored, dirs, env_logger, regex, serde_json), giving downstream consumers a lean dependency tree. The strict lint set is now shared via `[workspace.lints]`, and CI (`test`/`coverage` workflows) runs with `--workspace`.
* **Library reusability — typed errors**: Introduced `s3::Error` (a `thiserror` enum) and `s3::error::Result<T>`; every public S3 action now returns it instead of `anyhow::Error`. The `Error::Api` variant carries the structured S3 `code`/`message`/HTTP `status` (with `Error::code()`/`status()`/`is_not_found()` helpers) so callers can match on failures programmatically. `anyhow` is still used internally and in the binary — `s3::Error` converts into `anyhow::Error` via `?`, and internal `anyhow` errors convert into `Error::Other` — so the CLI is unchanged.
* **Known issue**: `sled 0.34` (resumable-upload state DB) still pulls in the unmaintained `instant` and `fxhash` crates (RUSTSEC-2024-0384, RUSTSEC-2025-0057). These are local-only, low-risk `unmaintained` warnings; replacing the embedded DB is tracked separately.

## 0.16.2
* **Time-dependent test fix**: Updated S3 action integration tests to use dynamic timestamps for "new" objects in mocks, preventing unintended 30-day filter matches as time passes.
* **Rust 1.95 compatibility**: Updated the codebase to be fully compliant with Rust 1.95 standards, including updated `cargo clippy` and `cargo fmt` rules.

## 0.16.1
* **Streaming progress semantics**: Streaming and transformed uploads now use a two-line progress display with per-part buffering progress (`0 .. 512 MiB`) plus a lower status line that switches between `confirmed ...` and `sending part N ... | confirmed ...` during the active part transfer.
* **Retry progress inflation fix**: Multipart `StreamPart` retries no longer inflate spinner totals when a part is retried after a transient network or S3 error.
* **Encrypted stream accounting**: Initial encryption header bytes are now counted consistently in per-part buffering progress for encrypted streaming paths.
* **Documentation and tests**: Updated the README notes for streaming/transformed uploads and added direct unit coverage for buffering, sending, and confirmed progress accounting, alongside end-to-end verification for raw stdin, compressed stdin, transformed file uploads, and normal file uploads.

## 0.16.0 🛰️
* **`monitor` subcommand**: Added `s3m monitor <host>` to run host-scoped bucket monitoring checks from the existing `config.yml` without changing current upload, download, list, or stream commands.
* **Host-scoped monitor rules**: Extended `hosts.<host>.buckets` in `config.yml` to support per-bucket rule lists with `prefix`, optional `suffix`, `age`, and `size`, including multiple prefixes per bucket.
* **Human-friendly age syntax**: Monitor `age` now accepts either plain seconds or suffixed durations such as `30s`, `15m`, `12h`, and `7d`.
* **Metrics-first output**: `monitor` now emits Prometheus text exposition format by default, with `--format influxdb` available for line-protocol output suitable for `vmagent` ingestion.
* **Failure exit flag**: Added `--exit-on-check-failure` so metrics are still printed first, then the process exits non-zero when a check is missing, errors, or has a size mismatch.
* **Monitor metrics**: Added `s3m_object_exists`, `s3m_check_error`, and `s3m_size_mismatch` metrics with `host`, `bucket`, `prefix`, and optional `suffix` labels.
* **Endpoint and region compatibility**: Fixed config resolution so a host can use a custom `endpoint` together with a `region`, preserving the custom endpoint while using the region for signing. This benefits `monitor` and the existing S3 subcommands.
* **Monitor safety and efficiency**: Empty monitor rule lists now fail fast instead of silently succeeding, and checks stop scanning once a fresh object satisfies the rule.
* **Documentation**: Updated the docs site to add a dedicated `monitor` page, replace the homepage JSON entry with `Monitor`, and document Prometheus/InfluxDB output, `vmagent` push examples, and user cron wrappers with alerting.
* **Regression tests and cleanup**: Added broad unit, integration, and end-to-end coverage for monitor parsing/evaluation/output, endpoint+region handling, and resumable stream uploads. Also removed the remaining production `#[allow(clippy::...)]` suppressions through refactors instead of silencing lints.

## 0.15.0 🚀
* **Multi-object delete**: Added low-level S3 `DeleteObjects` support, including XML request generation, response parsing for deleted objects and per-object errors, and request batching up to `1000` objects.
* **`rm` improvements**: `s3m rm` now accepts multiple object paths. A single object still uses `DeleteObject`; `2+` object targets use `DeleteObjects`, grouped by host/bucket and split into `1000`-key batches as needed.
* **Bucket delete orchestration**: Added CLI-side recursive bucket deletion support that removes bucket contents in batches before issuing `DeleteBucket`, while keeping the low-level bucket delete action thin.
* **Multipart stream state commands**: Added `s3m streams`, `streams ls`, `streams show <id>`, `streams resume <id>`, and `streams clean` for inspecting and managing local resumable multipart upload state. Legacy `--clean` now uses the same conservative cleanup path.
* **Stream state output improvements**: `streams ls` now prints copyable stream IDs, a header row, truncated upload IDs for list view, and colorized statuses to make broken/resumable/active state easier to scan quickly.
* **`du` command**: Added `s3m du` to summarize object count and total bytes for a bucket or prefix using paginated `ListObjectsV2` aggregation without storing every object in memory.
* **`du --group-by day`**: Added per-day usage summaries grouped by each object's `LastModified` UTC calendar day, with deterministic date ordering and a final total row.
* **Retention filters**: Added `--older-than` filtering for `ls` and object-mode `rm` using each object's `LastModified`, with positive-only duration parsing for `Nd`, `Nh`, and `Nm`.
* **JSON output**: Added `--json` output for `ls`, `get --meta`, `get --versions`, `du`, `streams`, `streams ls`, `streams show`, and `streams clean`, keeping text output unchanged by default and emitting valid machine-readable JSON only when requested.
* **Documentation**: Updated the README and the `s3m.stream` docs site to cover `du`, `streams`, retention-oriented delete/list filtering, and the new JSON output mode.
* **Regression tests**: Added unit, action-layer, binary integration, and mocked S3 coverage for `DeleteObjects`, multi-object `rm` grouping/batching/error handling, recursive bucket deletion orchestration, stream state commands, and `du` including grouped day summaries.

## 0.14.8
* **Regression tests**: Added direct action-layer `request()` coverage against mocked S3 responses to reduce the coverage drop caused by the shared `reqwest::Client` refactor.
* **E2E test helper fixes**: Updated the MinIO test helpers to create buckets through signed S3 actions instead of unsigned raw HTTP, restoring the ignored MinIO/Podman-backed end-to-end suite.
* **CI maintenance**: Updated `actions/cache` to `v5` in the container integration workflow to stay compatible with GitHub Actions Node.js 24.

## 0.14.7
* **HTTP client reuse**: Reuse a shared `reqwest::Client` across requests instead of creating a new client per operation. This improves connection pooling and TLS session reuse during multipart uploads and downloads.
* **Progress handling cleanup**: Replaced the blocking progress channel path with Tokio-native async channels so progress reporting no longer blocks Tokio worker threads.
* **CLI help improvements**: Kept `-h` short while expanding `--help` with clearer S3 path syntax, beginner-friendly wording, and practical examples for the main command and common subcommands.
* **STDIN documentation**: Documented that regular file multipart uploads are resumable, but `STDIN` / `--pipe` uploads are not resumable after interruption and use fixed `512 MiB` multipart parts when the input size is unknown.
* **Regression tests**: Added coverage for progress task shutdown/byte accumulation and for reusing the same HTTP client across multiple requests.
* **Benchmarks**: Added benchmarks for the progress channel path and a more realistic read/hash/progress hot path. Results confirm progress signaling overhead is negligible compared with hashing and I/O.
* **Dependencies**: Removed unused `crossbeam`, upgraded `quick-xml` to `0.39`, `rand` to `0.10.0`, and `testcontainers` to `0.27`.

## 0.14.5
* **Replaced bincode with rkyv**: Migrated serialization from bincode to rkyv for zero-copy deserialization
  - Faster reads from sled database (no allocations on deserialize)
  - Lower memory pressure for constrained environments
  - rkyv is actively maintained (bincode becoming unmaintained)
* **Breaking change**: Existing sled databases with pending uploads won't be readable. Run `s3m --clean` to clear old data before upgrading
* **Test coverage**: Added 13 new tests for rkyv serialization (268 total unit tests)

## 0.14.4
* **Test Infrastructure Overhaul**: Refactored e2e tests from single 1200+ line file into organized, maintainable structure:
  - `tests/common/mod.rs` - Shared helpers (MinioContext, config, binary, hash utilities)
  - `tests/e2e_put.rs` - Upload tests (23 tests)
  - `tests/e2e_get.rs` - Download tests (3 tests)
  - `tests/e2e_cb.rs` - Create bucket tests (1 test)
  - `tests/e2e_ls.rs` - List objects tests (1 test)
  - `tests/e2e_rm.rs` - Delete object tests (1 test)
  - `tests/e2e_misc.rs` - Binary tests (3 tests)
* **New File Size Tests**: Added 6 comprehensive tests to verify single-shot vs multipart upload behavior:
  - Tiny file (1MB) - single PUT
  - Small file (9MB < 10MB buffer) - single PUT
  - Edge case (exactly 10MB) - boundary testing
  - Large file (11MB > 10MB buffer) - multipart upload
  - Very large file (25MB, ~3 parts) - multipart upload
  - Custom buffer test (3MB file with 2MB buffer) - demonstrates testing multipart with smaller files
* **Progress Bar Tests**: Added 4 tests to verify progress bar functionality:
  - Default progress bar behavior (enabled)
  - Progress suppression with --quiet flag
  - Progress bar with multipart uploads
  - --quiet flag with get command
* **Documentation**: Added comprehensive buffer size documentation explaining default 10MB buffer (10485760 bytes) and upload behavior (single-shot vs multipart)
* **Test Fixes**: Fixed encryption tests to use config files (`enc_key` and `compress` fields) instead of non-existent `--encrypt` and `--enc-key` CLI flags
* **CI/CD Updates**: Updated GitHub Actions workflow to run all refactored test files with correct test counts
* **Dependencies**: Upgraded testcontainers from 0.23 to 0.25
* **Test Coverage**: 32 e2e tests + 17 API tests = 49 total integration tests, 255 unit tests
* All tests include blake3 hash verification for file integrity validation
* Tests use production code (`s3m::s3::tools::blake3`) for hash calculation - eating our own dog food
* Benefits: Easy to find/add tests, no code duplication, each file focused on specific command

## 0.14.3
* Fixed issue #65: Missing source file validation. Now returns a clear error message when source file is not provided instead of silently doing nothing
* Improved error handling in multipart upload completion: replaced panic with proper error when part count exceeds S3's 10,000 limit. Error now includes actionable cleanup instructions and bug reporting guidance
* Improved error visibility: Additional checksum failures (--checksum flag) are now logged with appropriate severity (WARN for calculation errors, ERROR for task panics) instead of silently returning None
* Added defensive error handling in `object_put` handler as a safeguard against future validation logic changes
* Code quality improvements: Fixed all clippy warnings using best practices (inlined format args, proper Result handling instead of expect/unwrap)
* Architecture improvement: Centralized AWS S3 limits in `src/s3/limits.rs` module for easy updates when AWS changes quotas (currently supports 5TB max object size, 5GB max part size, 10,000 max parts)
* Added `panic = "abort"` and explicit `opt-level = 3` to release profile for better binary optimization
* Test coverage improvements: Added 12 comprehensive tests (9 for multipart upload + 3 for S3 limits validation) including boundary cases and edge case validation
* Added test case `test_dispatch_missing_source_file` to prevent regression

## 0.14.2
* Cargo lint fixes
* Removed openssl vendored feature

## 0.14.1
* **Critical Fix**: Improved error handling when uploading to non-existent buckets or when server closes connection prematurely. Previously, larger files (>~300KB) would show cryptic "error decoding response body" messages. Now always displays HTTP status code (e.g., "404 Not Found") even if response body can't be read, giving users clear feedback about what went wrong.
* **Clarification**: Progress bar shows file read/send progress, not confirmed upload status. The bar reaches 100% when data is sent to the server, but errors may still occur during server processing. Use `-q` flag to disable progress bar if desired.

## 0.14.0 ✈️
* Migrated to Rust Edition 2024
* Updated all GitHub Actions to latest versions (actions/checkout@v5, etc.)
* Added DEB package generation alongside RPM
* Fixed metadata parsing crash bug with proper error handling
* Replaced deprecated serde_yaml with serde_yaml_ng
* Enhanced deploy workflow with test tag filtering (tags starting with 't')
* Removed unused dependencies and cargo-machete metadata
* Zero deprecation warnings
* All 242 tests passing

## 0.13.2
* Only verify the bucket name when creating a bucket, option `cb`

## 0.13.1
* Fixed get_key to not lower_case the key when using compression or encryption
* Refactored `s3::Region`
* Fixed issues #61, #62

## 0.13.0 🚢
* Enabled encryption using `enc_key` (32 len) in the config file
* replaced serde_xml_rs with quick-xml for XML parsing
* refactored code to use `async` in the try_fold (compression, encryption, stdin pipe)

## 0.12.0 🛥️
* Cargo update, upgrade to bincode 2

## 0.11.1
* Added option `--version` to command `get` to download a specific object version
* Fix missing bandwithd throttle when using `--pipe` or `--compress` option

## 0.11.0 🚆
* Added option `--versions` to command `get` to list object versions
* Added option `--number` to command `ls` to limit list to a number of objects, upload or buckets

## 0.10.0 🛶
* Compression support `-x/--compress` (using zstd)

## 0.9.5
* Fixed a regression that prevented listing buckets when only a host is defined. Added a test case to cover this scenario.

## 0.9.4
* Accept new regions if any `s3.new-region.amazonaws.com`
* fixes #58 ensure min(1)/max(255) when using num_cpus

## 0.9.3
* Allow path(key) names ending with `/` fixes #57

## 0.9.0 🚅
* Added option `-r/--retries` defaults to 3 (exponential backoff 1 second)

## 0.8.3
* Added user-agent on the request
* Implemented MAX_RETRIES when reading from STDIN
* Fixed bug when chunk > 512MB (next 8192 bytes were not stored)

## 0.8.2
* Using `openssl = { version = "0.10", optional = true, features = ["vendored"] }` to make FreeBSD Port and Linux package (musl)

## 0.8.1
* Added option `-k/--kilobytes` to throttle the bandwidth in kilobytes per second

## 0.8.0 🚋
* Added option `--no-sign-request` to support public buckets

## 0.7.6
* Added option `-n/--number` [1..3500] to specify the max number of concurrent requests

## 0.7.4
* Added --verbose flag
* Fixed bug potential to loop indefinitely while creating multi-parts

## 0.7.1
* Removed after_help.
* Added `-f/--force` when getting a file.
* Replaced `-H/--head` with `-m/--meta` to retrieve metadata.

## 0.7.0 🚜
* Added support for Additional Checksum Algorithms `x-amz-checksum-mode` option `--checksum`

## 0.6.1
* Added subcommand `show` instead of option `-s/--show` to list current available hosts

## 0.6.0 🛺
* Added sub-comand `cb` (Create bucket)
* Added option `-b/--bucket` to remove bucket when using `rm`
* Added option `-t/--tmp-dir` directory for temporarily storing the stdin buffer.
* Added option `-s/--show` to list current available hosts

## 0.5.0 🛵
* removed ending `/` when listing buckets
* fixed sub-command `get` to download file in the current path
* Added option `--clean` instead of `-r/--remove`
* Added option `-a/--acl` to set `x-amz-acl` for the object
* Added option `-m/--meta` to add custom metadata for the object
* Added option `-q/--quiet` to silent output
* Added option `-p/--pipe` to read from STDIN
* STDIN pipe/stream will be uploaded in chunks to prevent keeping the chunk in RAM it uses a temp file (512MB) and from there streams
* `ls` now supports options  `-p/--prefix` and `-a/--start-after` to list only files starting with a prefix or start listing from a specified key
* new sub-command `acl` to get and set ACL's


## 0.4.0 ⛸
* New sub-command `get` with option `-h` to return HeadObject.
* New sub-command `share` to create presigned URL's.
* Defaults to 512MB buffer size when no `-b` defined in case input is 5TB when uploading from STDIN.


## 0.3.1 🛴
* STDIN pipe/stream will upload the chunks in oneshot not using `Transfer-Encoding: chunked`
* `{bytes}/{total_bytes}` in progress bar.
* `UTC` timezone when listing objects/buckets.
* Print uploaded bytes when streaming (#19).


## 0.3.0  🚲
* Using [blake3](https://crates.io/crates/blake3), for creating the file checksum, thanks @oconnor663
* Using [sled](http://sled.rs/) with [serde_cbor](https://crates.io/crates/serde_cbor) to keep track of the uploaded files. thanks @spacejam, @D1plo1d
* Multipart uploads can be resumed and is the default behavior.
* The file checksum, mtime and the s3 credentials are used to keep track of the uploads this also prevent uploading the same file multiple times to the same location.
* Added option `-r` to cleanup `~/.s3m/streams` directory.
* Added option `ls -m` to list in-progress multipart uploads.
* New sub-command `rm` to remove objects and abort a multipart upload.
* `ls` list format (green, yellow, key) "date, size, file name"
* STDIN pipe/stream uploads (WIP #17)


## 0.2.0
* Implemented lifetimes  🌱
* `sha256` and `md5` returning digest in the same loop using `async` so that we could use `Content-MD5` to better check integrity of an object.
* [blake2](https://crates.io/crates/blake2s_simd) for keeping track of upload progress using `sled` (WIP)
