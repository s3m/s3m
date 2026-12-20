use super::{DeleteMarker, Version};
use serde::{
    Deserialize, Deserializer,
    de::{SeqAccess, Visitor},
};
use std::fmt;

version_listing! {
    /// A `ListObjectVersions` page that retains the order of versions and delete markers.
    OrderedListVersionsResult {
        /// Versions and delete markers in the order their elements occur in the response.
        #[serde(rename = "$value", default, deserialize_with = "deserialize_entries")]
        pub entries: Vec<VersionEntry>,
    }
}

/// An entry in a version listing.
#[derive(Debug)]
pub enum VersionEntry {
    Version(Version),
    DeleteMarker(DeleteMarker),
}

fn deserialize_entries<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<VersionEntry>, D::Error> {
    #[derive(Deserialize)]
    enum Element {
        Version(Version),
        DeleteMarker(DeleteMarker),
        // CommonPrefixes and other fields not modeled by either reader.
        #[serde(other)]
        Other,
    }

    struct Entries;
    impl<'de> Visitor<'de> for Entries {
        type Value = Vec<VersionEntry>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a sequence of version listing elements")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut entries = Vec::new();
            while let Some(element) = seq.next_element()? {
                match element {
                    Element::Version(version) => entries.push(VersionEntry::Version(version)),
                    Element::DeleteMarker(marker) => {
                        entries.push(VersionEntry::DeleteMarker(marker));
                    }
                    Element::Other => {}
                }
            }
            Ok(entries)
        }
    }
    d.deserialize_seq(Entries)
}
