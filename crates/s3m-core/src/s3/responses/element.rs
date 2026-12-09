//! An element of an answer that a caller checks, read without making the whole
//! answer unreadable when it is malformed, and without taking a malformed one
//! for one that is absent.

use serde::{Deserialize, Deserializer};

/// An element of an answer, as it came: absent, given once as text that reads
/// as a `T`, given once with no text that can be told, or malformed. A caller
/// that acts on what the answer says (a page that proves absence, a cursor
/// that binds a page to its request) treats a malformed element as it treats a
/// wrong one; a caller that only shows the answer reads [`Element::value`].
///
/// It is read from S3's XML, where an element can be given more than once: in
/// another format, the field is a list of elements, not a scalar.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum Element<T> {
    /// Not in the answer.
    #[default]
    Absent,
    /// Given once, with text alone in it (no element inside), that reads as a
    /// `T`.
    Value(T),
    /// Given once, empty or with XML blanks alone in it (spaces, tabs, line
    /// ends). The XML reader drops text of blanks alone, so which it was cannot
    /// be told: it is no value, and a caller that sent an empty or blank value
    /// cannot tell from it that it was echoed as sent.
    Blank,
    /// Given more than once, with an element inside, or with text that does not
    /// read as a `T`.
    Malformed,
}

impl<T> Element<T> {
    /// The value, when the element was given once and well formed.
    #[must_use]
    pub const fn value(&self) -> Option<&T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Absent | Self::Blank | Self::Malformed => None,
        }
    }

    /// Whether the element was not in the answer.
    #[must_use]
    pub const fn is_absent(&self) -> bool {
        matches!(self, Self::Absent)
    }

    /// Whether the element was given once, empty or with blanks alone.
    #[must_use]
    pub const fn is_blank(&self) -> bool {
        matches!(self, Self::Blank)
    }

    /// Whether the element was given more than once, had an element inside, or
    /// did not read as a `T`.
    #[must_use]
    pub const fn is_malformed(&self) -> bool {
        matches!(self, Self::Malformed)
    }
}

/// What is inside an element: text, or an element (whatever it holds).
#[derive(Deserialize)]
enum Node {
    #[serde(rename = "$text")]
    Text(String),
    #[serde(other)]
    Element,
}

/// One element, with everything inside it.
#[derive(Deserialize)]
struct Nodes {
    #[serde(rename = "$value", default)]
    nodes: Vec<Node>,
}

/// The elements of one name: `Value` of the text when there is exactly one
/// and it has text alone in it, `Blank` when that one has nothing the reader
/// kept, `Malformed` for anything else.
fn text_of<'de, D>(d: D) -> Result<Element<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let elements = Vec::<Nodes>::deserialize(d)?;
    let [one] = elements.as_slice() else {
        return Ok(Element::Malformed);
    };
    Ok(match one.nodes.as_slice() {
        [] => Element::Blank,
        [Node::Text(text)] => Element::Value(text.clone()),
        _ => Element::Malformed,
    })
}

/// A text element: its text exactly as it came, entities resolved.
pub(crate) fn text<'de, D>(d: D) -> Result<Element<String>, D::Error>
where
    D: Deserializer<'de>,
{
    text_of(d)
}

/// A count: a decimal number, blanks around it allowed. An empty count is
/// malformed.
pub(crate) fn count<'de, D>(d: D) -> Result<Element<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(match text_of(d)? {
        Element::Value(text) => text
            .trim()
            .parse()
            .map_or(Element::Malformed, Element::Value),
        Element::Absent => Element::Absent,
        Element::Blank | Element::Malformed => Element::Malformed,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::Element;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Doc {
        #[serde(rename = "T", default, deserialize_with = "super::text")]
        text: Element<String>,
        #[serde(rename = "N", default, deserialize_with = "super::count")]
        count: Element<u64>,
        #[serde(rename = "Z", default)]
        other: Option<String>,
    }

    fn doc(inner: &str) -> Doc {
        quick_xml::de::from_str(&format!("<D>{inner}<Z>z</Z></D>")).unwrap()
    }

    #[test]
    fn an_element_given_once_with_text_alone_is_its_value() {
        let read = doc("<T> tok/1+=&amp; </T><N> 12 </N>");
        assert_eq!(read.text, Element::Value(" tok/1+=& ".to_string()));
        assert_eq!(read.count, Element::Value(12));
        assert_eq!(read.other.as_deref(), Some("z"));
        assert_eq!(
            doc("<T><![CDATA[c]]></T>").text.value().map(String::as_str),
            Some("c")
        );
        assert_eq!(
            doc("<T>\u{a0}</T>").text,
            Element::Value("\u{a0}".to_string())
        );
    }

    /// The reader drops text of XML blanks alone: an empty element and one of
    /// blanks are both `Blank`, never a value that could compare equal to
    /// either.
    #[test]
    fn an_element_with_nothing_that_can_be_told_is_blank() {
        for inner in [
            "<T/>",
            "<T></T>",
            "<T>  </T>",
            "<T>\n\t</T>",
            "<T>&#x20;&#x20;</T>",
            "<T><![CDATA[  ]]></T>",
        ] {
            let read = doc(inner);
            assert!(read.text.is_blank(), "{inner}");
            assert_eq!(read.text.value(), None, "{inner}");
            assert_eq!(read.other.as_deref(), Some("z"), "{inner}");
        }
    }

    #[test]
    fn an_element_that_is_not_there_is_absent() {
        let read = doc("");
        assert!(read.text.is_absent());
        assert!(read.count.is_absent());
        assert_eq!(read.text.value(), None);
    }

    /// Given twice (also apart), with an element inside (also beside text), or
    /// a count that is not a number: malformed, never absent, and the rest of
    /// the answer is read.
    #[test]
    fn an_element_that_is_not_well_formed_is_malformed() {
        for inner in [
            "<T>a</T><T>b</T>",
            "<T>a</T><Y/><T>a</T>",
            "<T><x>1</x></T>",
            "<T>a<x/></T>",
            "<T>a<x/>b</T>",
            "<T><x/></T>",
        ] {
            let read = doc(inner);
            assert!(read.text.is_malformed(), "{inner}");
            assert_eq!(read.text.value(), None, "{inner}");
            assert_eq!(read.other.as_deref(), Some("z"), "{inner}");
        }
        for inner in [
            "<N/>",
            "<N></N>",
            "<N>-1</N>",
            "<N>abc</N>",
            "<N>0<x/></N>",
            "<N><v>1</v></N>",
            "<N>1</N><N>1</N>",
        ] {
            let read = doc(inner);
            assert!(read.count.is_malformed(), "{inner}");
            assert_eq!(read.other.as_deref(), Some("z"), "{inner}");
        }
    }
}
