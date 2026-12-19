use super::GetBucketVersioning;
use crate::s3::{
    Credentials, Region, S3,
    actions::Action,
    responses::{MfaDelete, VersioningConfiguration, VersioningStatus},
    tools,
};
use anyhow::{Result, ensure};
use secrecy::SecretString;

const NS: &str = "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"";
const S3_PREFIX: &str = "xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\"";

fn loopback_s3(endpoint: String) -> S3 {
    S3::new(
        &Credentials::new("test", &SecretString::new("test".into())),
        &Region::custom("test", endpoint),
        Some("bucket".into()),
        false,
    )
    .without_proxy()
}

/// What `GetBucketVersioning` makes of a `200` with `body`, sent as is.
async fn answer(
    body: impl AsRef<[u8]>,
) -> Result<crate::s3::error::Result<VersioningConfiguration>> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    let get = server
        .mock("GET", "/bucket?versioning=")
        .match_header("authorization", mockito::Matcher::Any)
        .with_body(body)
        .create_async()
        .await;
    let answer = GetBucketVersioning::new().request(&s3).await;
    get.assert_async().await;
    Ok(answer)
}

#[test]
fn the_request_is_a_signed_get_of_the_bucket_versioning() -> Result<()> {
    let s3 = loopback_s3("http://127.0.0.1:9".to_string());
    let action = GetBucketVersioning::new();
    ensure!(action.http_method()? == reqwest::Method::GET);
    let (url, headers) = action.sign(&s3, tools::sha256_digest("").as_ref(), None, None)?;
    ensure!(
        url.as_str() == "http://127.0.0.1:9/bucket?versioning=",
        "{url}"
    );
    ensure!(
        headers
            .get("authorization")
            .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 Credential=test/")),
        "{headers:?}"
    );
    Ok(())
}

/// The three states AWS documents: enabled, suspended, and never set (an
/// empty document), with the MFA delete status when the answer has it (#131).
#[tokio::test]
async fn the_documented_answers_are_read() -> Result<()> {
    for (body, status, mfa_delete) in [
        (
            format!(
                "<VersioningConfiguration {NS}><Status>Enabled</Status></VersioningConfiguration>"
            ),
            Some(VersioningStatus::Enabled),
            None,
        ),
        (
            format!(
                "<VersioningConfiguration {NS}><Status>Suspended</Status></VersioningConfiguration>"
            ),
            Some(VersioningStatus::Suspended),
            None,
        ),
        (format!("<VersioningConfiguration {NS}/>"), None, None),
        (
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<VersioningConfiguration {NS}>\
                 <Status>Enabled</Status><MfaDelete>Disabled</MfaDelete></VersioningConfiguration>"
            ),
            Some(VersioningStatus::Enabled),
            Some(MfaDelete::Disabled),
        ),
        (
            "<VersioningConfiguration><MfaDelete>Enabled</MfaDelete></VersioningConfiguration>"
                .to_string(),
            None,
            Some(MfaDelete::Enabled),
        ),
        // Unqualified, as some S3-compatible servers answer.
        (
            "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"
                .to_string(),
            Some(VersioningStatus::Suspended),
            None,
        ),
        ("<VersioningConfiguration/>".to_string(), None, None),
        (
            format!("<VersioningConfiguration {NS}>\r\n\t </VersioningConfiguration>"),
            None,
            None,
        ),
        (
            "<?xml version = '1.12' standalone=\"no\"?>\r\n\
             <VersioningConfiguration xmlns = 'http://s3.amazonaws.com/doc/2006-03-01/'>\r\n\
             \t<MfaDelete>Enabled</MfaDelete>\r\n\t<Status>Suspended</Status>\r\n\
             </VersioningConfiguration>\r\n"
                .to_string(),
            Some(VersioningStatus::Suspended),
            Some(MfaDelete::Enabled),
        ),
    ] {
        let configuration = answer(&body).await??;
        ensure!(configuration.status == status, "{body}: {configuration:?}");
        ensure!(
            configuration.mfa_delete == mfa_delete,
            "{body}: {configuration:?}"
        );
    }
    Ok(())
}

/// An answer that is not the documented document is an error, never a
/// bucket whose versioning is unset (#131).
#[tokio::test]
async fn an_answer_that_is_not_the_document_is_an_error() -> Result<()> {
    for body in [
        "",
        "versioning is on",
        "<ListBucketResult/>",
        "<Error><Code>InternalError</Code></Error>",
        "<VersioningConfiguration/><VersioningConfiguration/>",
        "<VersioningConfiguration><Status>Enabled</Status>",
        "<VersioningConfiguration><Status>On</Status></VersioningConfiguration>",
        "<VersioningConfiguration><Status>enabled</Status></VersioningConfiguration>",
        "<VersioningConfiguration><Status></Status></VersioningConfiguration>",
        "<VersioningConfiguration><Status>Enabled</Status><Status>Suspended</Status>\
         </VersioningConfiguration>",
        "<VersioningConfiguration><MfaDelete>Maybe</MfaDelete></VersioningConfiguration>",
        // Not an empty configuration: text, an error, an attribute, an
        // unknown element without a status, more after the document.
        "<VersioningConfiguration>upstream failed</VersioningConfiguration>",
        "<VersioningConfiguration><Error><Code>InternalError</Code></Error>\
         </VersioningConfiguration>",
        "<VersioningConfiguration><Status>Enabled</Status><Error><Code>InternalError</Code>\
         </Error></VersioningConfiguration>",
        "<VersioningConfiguration Status='Enabled'/>",
        "<VersioningConfiguration><Status kind='x'>Enabled</Status></VersioningConfiguration>",
        "<VersioningConfiguration><Later/></VersioningConfiguration>",
        "<VersioningConfiguration><Status><b>Enabled</b></Status></VersioningConfiguration>",
        "<VersioningConfiguration/><?xml version='1.0'?>",
        "<VersioningConfiguration/>trailing",
        "<VersioningConfiguration/><?pi x?>",
        "<!DOCTYPE VersioningConfiguration><VersioningConfiguration/>",
        // Another namespace, or a prefix bound to none.
        "<VersioningConfiguration xmlns:x=\"urn:unrelated\"><x:Status>Enabled</x:Status>\
         </VersioningConfiguration>",
        "<VersioningConfiguration xmlns=\"urn:unrelated\"><Status>Enabled</Status>\
         </VersioningConfiguration>",
        "<x:VersioningConfiguration xmlns:x=\"urn:unrelated\"><x:Status>Enabled</x:Status>\
         </x:VersioningConfiguration>",
        "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Status xmlns=\"urn:unrelated\">Enabled</Status></VersioningConfiguration>",
        "<VersioningConfiguration xmlns:x=\"urn:unrelated\"><x:Later/></VersioningConfiguration>",
        "<z:VersioningConfiguration/>",
        "<VersioningConfiguration><z:Status>Enabled</z:Status></VersioningConfiguration>",
    ] {
        let answer = answer(body).await?;
        ensure!(answer.is_err(), "{body:?} was read as {answer:?}");
    }
    Ok(())
}

/// An enabled configuration with `extension` after its status.
fn next_to_status(extension: &str) -> String {
    format!(
        "<VersioningConfiguration {NS}><Status>Enabled</Status>{extension}</VersioningConfiguration>"
    )
}

/// A BOM and a declaration are independently optional.
#[tokio::test]
async fn the_preamble_is_optional() -> Result<()> {
    for preamble in [
        "\u{feff}<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n",
        "\u{feff}",
        "<?xml version='1.0'?>",
        "<?xml version = '1.1' encoding = 'utf-8' standalone = \"yes\" ?>\r\n",
        " \t\r\n",
    ] {
        let configuration = answer(format!("{preamble}<VersioningConfiguration {NS}/>")).await??;
        ensure!(
            configuration.status.is_none() && configuration.mfa_delete.is_none(),
            "{preamble:?}: {configuration:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn an_answer_outside_the_grammar_is_an_error() -> Result<()> {
    let empty = format!("<VersioningConfiguration {NS}/>");
    let declared = |declaration: &str| format!("{declaration}{empty}");
    let in_root = |content: &str| {
        format!("<VersioningConfiguration {NS}>{content}</VersioningConfiguration>")
    };
    for body in [
        // These well-formed spellings are refused by design, even alongside a valid Status.
        format!("<VersioningConfiguration {NS}>\n  <!-- empty -->\n</VersioningConfiguration>\n"),
        format!(
            "<s3:VersioningConfiguration {S3_PREFIX}><s3:Status>Enabled</s3:Status></s3:VersioningConfiguration>"
        ),
        format!("<s3:VersioningConfiguration {S3_PREFIX}/>"),
        format!("<VersioningConfiguration {S3_PREFIX}/>"),
        in_root("<Later><Nested>x</Nested></Later><Status>Enabled</Status><Later/>"),
        next_to_status(
            "<Later kind=\"x\" xmlns:e=\"urn:ext\" e:at=\"1\"><e:Deep>&amp;&lt;&#x41;&#66;\
                        <![CDATA[<x>]]></e:Deep><!-- a - b --><Nested/></Later>",
        ),
        next_to_status("<Later a='1' b=\"&quot;\"/>"),
        next_to_status("<Later><Inner xmlns=\"\">text</Inner></Later>"),
        in_root("\r\n\t<Status>\t Enabled\r\n</Status>\n"),
        in_root("<Status>En<!-- split -->abled</Status>"),
        in_root("<Status>Enabled<!-- tail --></Status>"),
        in_root("<Status><![CDATA[Enabled]]></Status>"),
        in_root("<Status>En&#97;bled</Status>"),
        in_root("<MfaDelete>Dis&amp;abled</MfaDelete>"),
        format!("<!-- before -->{empty}"),
        format!("{empty}<!-- after -->"),
        "<VersioningConfiguration xmlns='http:&#47;/s3.amazonaws.com/doc/2006-03-01/'/>".into(),
        format!("<VersioningConfiguration {NS} {NS}/>"),
        format!("<VersioningConfiguration {NS} extra='1'/>"),
        in_root("<Status/>"),
        in_root("<MfaDelete/>"),
        in_root("<MfaDelete>Disabled</MfaDelete><MfaDelete>Enabled</MfaDelete>"),
        in_root("<Status>Enabled</MfaDelete>"),
        format!("{empty}<"),
        // The XML declaration: `version` first, then `encoding` and
        // `standalone` in that order, with their values.
        declared("<?xml encoding='UTF-8'?>"),
        declared("<?xml?>"),
        declared("<?xml version='1.0' standalone='yes' encoding='UTF-8'?>"),
        declared("<?xml version='1.0' version='1.0'?>"),
        declared("<?xml version='1.0' lang='en'?>"),
        declared("<?xml version='2.0'?>"),
        declared("<?xml version='1.'?>"),
        declared("<?xml version='1.0x'?>"),
        declared("<?xml version='1.0'encoding='UTF-8'?>"),
        declared("<?xml version='1.0' encoding='ISO-8859-1'?>"),
        declared("<?xml version='1.0' standalone='maybe'?>"),
        declared("<?xml version=1.0?>"),
        declared("<?xml version='1.0\"?>"),
        format!(" <?xml version='1.0'?>{empty}"),
        // Comments.
        format!("<!-- a -- b -->{empty}"),
        in_root("<!-- x--->"),
        // Whitespace that is not XML whitespace, a second byte order mark.
        format!("{empty}\u{a0}"),
        format!("\u{a0}{empty}"),
        in_root("\u{a0}"),
        in_root("<Status>\u{a0}Enabled</Status>"),
        in_root("<Status>Enabled\u{2003}</Status>"),
        format!("\u{feff}\u{feff}{empty}"),
        in_root("\u{feff}"),
        // Characters and attributes of the document element.
        in_root("<!-- \u{1} -->"),
        "<VersioningConfiguration xmlns:x=\"&undeclared;\"/>".to_string(),
        "<VersioningConfiguration xmlns:x=\"\"/>".to_string(),
        "<VersioningConfiguration xmlns:x='urn:a'xmlns:y='urn:b'/>".to_string(),
        "<VersioningConfiguration xmlns:x='a<b'/>".to_string(),
        // The content of an unknown element next to a status, empty ones
        // included.
        next_to_status("<Later flag/>"),
        next_to_status("<Later flag>x</Later>"),
        next_to_status("<Later><x:Nested/></Later>"),
        next_to_status("<Later x:a='1'/>"),
        next_to_status("<Later><Nested x:a='1'/></Later>"),
        next_to_status("<Later xmlns:p='urn:a' xmlns:q='urn:a' p:a='1' q:a='2'/>"),
        next_to_status("<Later a='1' a='2'/>"),
        next_to_status("<Later a='x<y'/>"),
        next_to_status("<Later a='&undeclared;'/>"),
        next_to_status("<Later a='1'b='2'/>"),
        next_to_status("<Later xmlns:p=''/>"),
        next_to_status("<Later><Error/></Later>"),
        next_to_status("<Later><Deeper><Error><Code>InternalError</Code></Error></Deeper></Later>"),
        next_to_status("<Later xmlns:e='urn:ext'><e:Error/></Later>"),
        next_to_status("<Later>&undeclared;</Later>"),
        next_to_status("<Later>&#1;</Later>"),
        next_to_status("<Later>&;</Later>"),
        next_to_status("<Later>]]></Later>"),
        next_to_status("<Later><1bad/></Later>"),
        next_to_status("<Later><a:b:c xmlns:a='urn:a'/></Later>"),
        next_to_status("<Later><xmlns:x/></Later>"),
        next_to_status("<Later><?pi x?></Later>"),
        next_to_status("<Later><Nested></Later>"),
    ] {
        let answer = answer(&body).await?;
        ensure!(answer.is_err(), "{body:?} was read as {answer:?}");
    }
    Ok(())
}

/// The body is read as UTF-8, strictly: a byte that is not UTF-8, wherever it
/// is, is an error, never a U+FFFD the reader would go past. A leading byte
/// order mark is UTF-8, and is read (#131).
#[tokio::test]
async fn a_body_that_is_not_utf8_is_an_error() -> Result<()> {
    let with_bom = answer(b"\xEF\xBB\xBF<VersioningConfiguration/>").await??;
    ensure!(with_bom.status.is_none(), "{with_bom:?}");
    for body in [
        &b"<!-- \xFF --><VersioningConfiguration/>"[..],
        b"<?xml version=\"1.0\" encoding=\"UTF-8\"?><!-- \xC3 --><VersioningConfiguration/>",
        b"<VersioningConfiguration><Status>Enabled</Status><Later>\xE2\x82</Later>\
          </VersioningConfiguration>",
        b"<VersioningConfiguration/>\xFF",
        b"\xEF\xBB<VersioningConfiguration/>",
        b"\xFF\xFE<\0V\0/\0>\0",
    ] {
        let answer = answer(body).await?;
        ensure!(
            answer.is_err(),
            "{} was read as {answer:?}",
            body.escape_ascii()
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_refusal_is_the_server_error() -> Result<()> {
    let mut server = mockito::Server::new_async().await;
    let s3 = loopback_s3(server.url());
    server
        .mock("GET", "/bucket?versioning=")
        .with_status(403)
        .with_body("<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
        .create_async()
        .await;
    let Err(error) = GetBucketVersioning::new().request(&s3).await else {
        anyhow::bail!("a refused request was read");
    };
    ensure!(error.code() == Some("AccessDenied"), "{error}");
    Ok(())
}
