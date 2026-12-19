//! The versioning state of a bucket, as `GetBucketVersioning` answers it.
//!
//! <https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketVersioning.html>

use quick_xml::{DeError, Reader, events::Event};
use std::fmt::Display;

/// A bucket's versioning configuration (`<VersioningConfiguration>`).
///
/// `status` is `None` on a bucket whose versioning was never set, which AWS
/// answers with an empty `<VersioningConfiguration/>`: an object written over
/// or deleted there leaves no earlier version. `mfa_delete` is `None` unless the
/// bucket was ever configured with MFA delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct VersioningConfiguration {
    pub status: Option<VersioningStatus>,
    pub mfa_delete: Option<MfaDelete>,
}

/// The versioning state of a bucket that has had versioning set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersioningStatus {
    /// A write keeps the earlier version of the object, and a delete
    /// without a version ID adds a delete marker in front of it. A delete
    /// that names a version removes that version for good, unless Object
    /// Lock protects it.
    Enabled,
    /// The versions kept until then stay. A write replaces the `null`
    /// version of the object, and a delete without a version ID puts a
    /// delete marker in its place.
    Suspended,
}

/// Whether changing the versioning state or deleting a version needs an MFA
/// device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MfaDelete {
    Enabled,
    Disabled,
}

impl VersioningConfiguration {
    /// Read one UTF-8 `VersioningConfiguration` (optional leading BOM). An optional
    /// XML declaration must come first: quoted `version` (`1.` followed by digits),
    /// then optional `encoding` (UTF-8, case-insensitive), then optional `standalone`
    /// (`yes` or `no`). Separate attributes with XML whitespace (space, tab, CR, LF);
    /// use single or double quotes. Only XML whitespace may separate or surround tags.
    ///
    /// The unprefixed root takes no attributes except an optional literal
    /// `xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`. Its only children are
    /// `Status` (`Enabled` or `Suspended`) and `MfaDelete` (`Enabled` or `Disabled`),
    /// each optional, once, in either order, without prefixes or attributes. Each
    /// value must be literal text with nothing around it. An empty or whitespace-only
    /// root means never set; `MfaDelete` alone leaves the status unset.
    ///
    /// Everything else is an error, including comments, processing instructions,
    /// DOCTYPE, CDATA, references, extra content, a second root or truncation.
    /// A future AWS field will fail this read until s3m recognizes it.
    pub(crate) fn from_xml(body: &[u8]) -> Result<Self, DeError> {
        let mut reader = Reader::from_str(std::str::from_utf8(body).map_err(invalid)?);
        reader.config_mut().check_comments = true;
        // An empty root has no children; an empty field still needs a value.
        reader.config_mut().expand_empty_elements = true;
        let mut event = reader.read_event()?;
        if let Event::Decl(decl) = &event {
            if !decl.strip_prefix("xml").is_some_and(valid_declaration) {
                return Err(invalid("unexpected XML declaration"));
            }
            event = reader.read_event()?;
        }
        if matches!(&event, Event::Text(t) if blank(t)) {
            event = reader.read_event()?;
        }
        let Event::Start(root) = event else {
            return Err(invalid("expected root element"));
        };
        let attrs = root.attributes_raw();
        if root.name().0.as_bytes() != b"VersioningConfiguration"
            || !(blank(attrs)
                || attribute(attrs, "xmlns").is_some_and(|(ns, tail)| {
                    ns == "http://s3.amazonaws.com/doc/2006-03-01/" && blank(tail)
                }))
        {
            return Err(invalid("unexpected root name or attributes"));
        }
        let mut status = None;
        let mut mfa_delete = None;
        loop {
            match reader.read_event()? {
                Event::End(_) => break,
                Event::Text(t) if blank(&t) => (),
                Event::Start(field) if blank(field.attributes_raw()) => {
                    let Event::Text(value) = reader.read_event()? else {
                        return Err(invalid("expected literal field value"));
                    };
                    match (field.name().0.as_bytes(), value.as_bytes()) {
                        (b"Status", b"Enabled") if status.is_none() => {
                            status = Some(VersioningStatus::Enabled);
                        }
                        (b"Status", b"Suspended") if status.is_none() => {
                            status = Some(VersioningStatus::Suspended);
                        }
                        (b"MfaDelete", b"Enabled") if mfa_delete.is_none() => {
                            mfa_delete = Some(MfaDelete::Enabled);
                        }
                        (b"MfaDelete", b"Disabled") if mfa_delete.is_none() => {
                            mfa_delete = Some(MfaDelete::Disabled);
                        }
                        _ => return Err(invalid("unexpected field, duplicate or value")),
                    }
                    if !matches!(reader.read_event()?, Event::End(_)) {
                        return Err(invalid("expected end of field"));
                    }
                }
                _ => return Err(invalid("expected Status, MfaDelete or end of root")),
            }
        }
        loop {
            match reader.read_event()? {
                Event::Eof => return Ok(Self { status, mfa_delete }),
                Event::Text(t) if blank(&t) => (),
                _ => return Err(invalid("unexpected content after root")),
            }
        }
    }
}

/// Consume one whitespace-separated, quoted attribute without expanding its value.
fn attribute<'a>(input: &'a str, name: &str) -> Option<(&'a str, &'a str)> {
    let quoted = input
        .strip_prefix(xml_space)?
        .trim_start_matches(xml_space)
        .strip_prefix(name)?
        .trim_start_matches(xml_space)
        .strip_prefix('=')?
        .trim_start_matches(xml_space);
    let quote = quoted.chars().next().filter(|c| matches!(c, '\'' | '"'))?;
    quoted.strip_prefix(quote)?.split_once(quote)
}

fn valid_declaration(attrs: &str) -> bool {
    let Some((version, mut rest)) = attribute(attrs, "version") else {
        return false;
    };
    if !version
        .strip_prefix("1.")
        .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
    {
        return false;
    }
    if let Some((encoding, tail)) = attribute(rest, "encoding") {
        if !encoding.eq_ignore_ascii_case("UTF-8") {
            return false;
        }
        rest = tail;
    }
    if let Some((standalone, tail)) = attribute(rest, "standalone") {
        if !matches!(standalone, "yes" | "no") {
            return false;
        }
        rest = tail;
    }
    blank(rest)
}

/// XML whitespace: space, tab, CR and LF, and nothing else.
const fn xml_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

/// XML whitespace only.
fn blank(text: &str) -> bool {
    text.chars().all(xml_space)
}

fn invalid(what: impl Display) -> DeError {
    DeError::Custom(format!("not a <VersioningConfiguration> document: {what}"))
}
