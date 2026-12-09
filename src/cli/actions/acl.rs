use crate::{
    cli::actions::Action,
    s3::{S3, actions},
};
use anyhow::{Result, bail};

/// The most of an ACL answer that is read. An ACL has at most 100 grants: a
/// few KiB.
const ACL_LIMIT: usize = 1 << 20;

/// # Errors
/// Will return an error if the action fails
pub async fn handle(s3: &S3, action: Action) -> Result<()> {
    if let Action::ACL { key, acl } = action {
        if let Some(acl) = acl {
            let action = actions::PutObjectAcl::new(&key, &acl);
            action.request(s3).await?;
        } else {
            let action = actions::GetObjectAcl::new(&key);
            let res = acl_text(action.request(s3).await?, ACL_LIMIT).await?;
            println!("{res}");
        }
    }

    Ok(())
}

/// The text of an ACL answer, refused when it is longer than `limit` bytes:
/// read up to there, never past it.
async fn acl_text(mut response: reqwest::Response, limit: usize) -> Result<String> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            bail!("the ACL answer is longer than {limit} bytes, and was not read");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

#[cfg(test)]
mod tests {
    use super::acl_text;
    use anyhow::{Result, ensure};

    async fn answer(body: Vec<u8>) -> Result<(mockito::ServerGuard, reqwest::Response)> {
        let mut server = mockito::Server::new_async().await;
        server
            .mock("GET", "/acl")
            .with_body(body)
            .create_async()
            .await;
        let response = reqwest::get(format!("{}/acl", server.url())).await?;
        Ok((server, response))
    }

    #[tokio::test]
    async fn an_acl_within_the_limit_is_read() -> Result<()> {
        let (_server, response) = answer(b"<AccessControlPolicy/>".to_vec()).await?;
        ensure!(acl_text(response, 22).await? == "<AccessControlPolicy/>");
        Ok(())
    }

    #[tokio::test]
    async fn an_acl_longer_than_the_limit_is_refused() -> Result<()> {
        let (_server, response) = answer(vec![b'x'; 4097]).await?;
        let Err(error) = acl_text(response, 4096).await else {
            anyhow::bail!("an ACL over the limit was read");
        };
        ensure!(
            error.to_string().contains("longer than 4096 bytes"),
            "{error}"
        );
        Ok(())
    }
}
