//! What `DeleteObject` makes of the `x-amz-delete-marker` and
//! `x-amz-version-id` fields of a delete answer (#134). A delete names one
//! version, or one delete marker, or neither: a marker flag that is not `true`
//! or `false`, a value that cannot be read, and one field given twice are
//! answers that name no one deleted version, and are errors rather than a
//! marker flag of `false`. Each answer comes from a loopback mock that sends
//! the fields as this file writes them.

use super::{DeleteObject, DeleteObjectOutput};
use crate::s3::{Credentials, Region, S3, error::Error};
use anyhow::{Result, bail, ensure};
use secrecy::SecretString;

fn loopback_s3(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

/// What `DeleteObject` makes of a `204` answered with these fields.
async fn answer(fields: &[(&str, &str)]) -> Result<crate::s3::error::Result<DeleteObjectOutput>> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let mut mock = server.mock("DELETE", "/bucket/key").with_status(204);
    for (name, value) in fields {
        mock = mock.with_header(*name, value);
    }
    let delete = mock
        .match_header("authorization", mockito::Matcher::Any)
        .create_async()
        .await;
    let output = DeleteObject::new("key").request(&s3).await;
    delete.assert_async().await;
    Ok(output)
}

fn read(answer: crate::s3::error::Result<DeleteObjectOutput>) -> Result<DeleteObjectOutput> {
    match answer {
        Ok(output) => Ok(output),
        Err(error) => bail!("refused: {error}"),
    }
}

/// An answer that names no one deleted version is refused, as the
/// [`Error::Other`] every unreadable answer of an action gives.
fn refused(answer: crate::s3::error::Result<DeleteObjectOutput>) -> Result<()> {
    match answer {
        Err(Error::Other(_)) => Ok(()),
        other => bail!("not refused: {other:?}"),
    }
}

/// The marker flag of an answer is `Some(true)` or `Some(false)` as it is
/// given, in any case, and `None` when the answer has none (#134).
#[tokio::test]
async fn a_marker_flag_is_read_as_it_is_sent_or_absent() -> Result<()> {
    for (given, flag) in [
        ("true", Some(true)),
        ("false", Some(false)),
        ("TRUE", Some(true)),
    ] {
        let output =
            read(answer(&[("x-amz-delete-marker", given), ("x-amz-version-id", "v1")]).await?)?;
        ensure!(
            output
                == DeleteObjectOutput {
                    delete_marker: flag == Some(true),
                    version_id: Some("v1".to_string()),
                    marker_flag: flag,
                },
            "{given}: {output:?}"
        );
    }
    let output = read(answer(&[("x-amz-version-id", "v1")]).await?)?;
    ensure!(
        output
            == DeleteObjectOutput {
                delete_marker: false,
                version_id: Some("v1".to_string()),
                marker_flag: None,
            },
        "absent: {output:?}"
    );
    Ok(())
}

/// A marker flag that is not `true` or `false` is refused, empty included:
/// never a marker flag of `false` (#134).
#[tokio::test]
async fn a_marker_flag_that_is_not_a_flag_is_refused() -> Result<()> {
    for given in ["junk", ""] {
        refused(answer(&[("x-amz-delete-marker", given)]).await?)?;
    }
    Ok(())
}

/// One marker flag given twice names no one deleted version, the same value
/// twice included (#134).
#[tokio::test]
async fn a_marker_flag_given_twice_is_refused() -> Result<()> {
    for fields in [
        [
            ("x-amz-delete-marker", "true"),
            ("x-amz-delete-marker", "true"),
        ],
        [
            ("x-amz-delete-marker", "true"),
            ("x-amz-delete-marker", "false"),
        ],
    ] {
        refused(answer(&fields).await?)?;
    }
    Ok(())
}

/// A version id is any text and is read as it is sent, and is `None` when the
/// answer has none: unlike a marker flag, `junk` is one (#134).
#[tokio::test]
async fn a_version_id_is_read_as_it_is_sent_or_absent() -> Result<()> {
    for given in ["true", "false", "TRUE", "junk"] {
        let output =
            read(answer(&[("x-amz-version-id", given), ("x-amz-delete-marker", "true")]).await?)?;
        ensure!(
            output
                == DeleteObjectOutput {
                    delete_marker: true,
                    version_id: Some(given.to_string()),
                    marker_flag: Some(true),
                },
            "{given}: {output:?}"
        );
    }
    let output = read(answer(&[("x-amz-delete-marker", "false")]).await?)?;
    ensure!(
        output
            == DeleteObjectOutput {
                delete_marker: false,
                version_id: None,
                marker_flag: Some(false),
            },
        "absent: {output:?}"
    );
    Ok(())
}

/// A version id that is there and is blank names no version, as one that
/// cannot be read (#134).
#[tokio::test]
async fn an_empty_version_id_is_refused() -> Result<()> {
    refused(answer(&[("x-amz-version-id", "")]).await?)
}

/// One version id given twice names no one deleted version, the same value
/// twice included (#134).
#[tokio::test]
async fn a_version_id_given_twice_is_refused() -> Result<()> {
    for fields in [
        [("x-amz-version-id", "v1"), ("x-amz-version-id", "v1")],
        [("x-amz-version-id", "v1"), ("x-amz-version-id", "v2")],
    ] {
        refused(answer(&fields).await?)?;
    }
    Ok(())
}
