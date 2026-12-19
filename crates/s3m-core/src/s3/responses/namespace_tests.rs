#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use super::*;

const S3: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
const OTHER: &str = "urn:unrelated";

/// One reader: the document element, the elements inside it (`~` stands for
/// the prefix of the S3 vocabulary, `@FIELD@` for the one element the other
/// namespaces try to fill), and how the reader reads a body.
struct Reader {
    name: &'static str,
    root: &'static str,
    inner: &'static str,
    field: &'static str,
    real: &'static str,
    fake: &'static str,
    read: fn(&str) -> Result<String, String>,
}

fn rooted<T: serde::de::DeserializeOwned + std::fmt::Debug>(
    body: &str,
    root: &str,
) -> Result<String, String> {
    from_xml_root::<T>(body, root)
        .map(|read| format!("{read:?}"))
        .map_err(|error| error.to_string())
}

fn unrooted<T: serde::de::DeserializeOwned + std::fmt::Debug>(
    body: &str,
) -> Result<String, String> {
    from_s3_xml::<T>(body)
        .map(|read| format!("{read:?}"))
        .map_err(|error| error.to_string())
}

fn readers() -> Vec<Reader> {
    let mut all = multipart_and_listing_readers();
    all.extend(lock_and_bucket_readers());
    all
}

fn multipart_and_listing_readers() -> Vec<Reader> {
    vec![
        Reader {
            name: "ListObjectsV2",
            root: "ListBucketResult",
            inner: "<~Name>b</~Name><~Prefix></~Prefix>@FIELD@<~MaxKeys>1</~MaxKeys>",
            field: "IsTruncated",
            real: "false",
            fake: "true",
            read: |body| rooted::<ListBucketResult>(body, "ListBucketResult"),
        },
        Reader {
            name: "ListObjectVersions",
            root: "ListVersionsResult",
            inner: "<~Name>b</~Name>@FIELD@<~MaxKeys>1</~MaxKeys>",
            field: "IsTruncated",
            real: "false",
            fake: "true",
            read: |body| rooted::<ListVersionsResult>(body, "ListVersionsResult"),
        },
        Reader {
            name: "ListParts",
            root: "ListPartsResult",
            inner: "<~Bucket>b</~Bucket><~Key>k</~Key>@FIELD@<~Part><~PartNumber>1</~PartNumber><~ETag>\"e\"</~ETag><~Size>5</~Size></~Part>",
            field: "UploadId",
            real: "u-real",
            fake: "u-fake",
            read: |body| rooted::<ListPartsResult>(body, "ListPartsResult"),
        },
        Reader {
            name: "ListMultipartUploads",
            root: "ListMultipartUploadsResult",
            inner: "<~Bucket>b</~Bucket>@FIELD@<~MaxUploads>1</~MaxUploads>",
            field: "IsTruncated",
            real: "false",
            fake: "true",
            read: |body| rooted::<ListMultipartUploadsResult>(body, "ListMultipartUploadsResult"),
        },
        Reader {
            name: "CreateMultipartUpload",
            root: "InitiateMultipartUploadResult",
            inner: "<~Bucket>b</~Bucket><~Key>k</~Key>@FIELD@",
            field: "UploadId",
            real: "u-real",
            fake: "u-fake",
            read: |body| {
                rooted::<InitiateMultipartUploadResult>(body, "InitiateMultipartUploadResult")
            },
        },
        Reader {
            name: "CompleteMultipartUpload",
            root: "CompleteMultipartUploadResult",
            inner: "<~Location>l</~Location><~Bucket>b</~Bucket><~Key>k</~Key>@FIELD@",
            field: "ETag",
            real: "\"real\"",
            fake: "\"fake\"",
            read: |body| {
                rooted::<CompleteMultipartUploadResult>(body, "CompleteMultipartUploadResult")
            },
        },
        Reader {
            name: "Error",
            root: "Error",
            inner: "<~Code>InternalError</~Code>@FIELD@<~RequestId>r</~RequestId>",
            field: "Message",
            real: "real message",
            fake: "fake message",
            read: |body| rooted::<ErrorResponse>(body, "Error"),
        },
    ]
}

fn lock_and_bucket_readers() -> Vec<Reader> {
    vec![
        Reader {
            name: "GetObjectRetention",
            root: "Retention",
            inner: "@FIELD@<~RetainUntilDate>2030-01-01T00:00:00Z</~RetainUntilDate>",
            field: "Mode",
            real: "GOVERNANCE",
            fake: "COMPLIANCE",
            read: unrooted::<ObjectRetention>,
        },
        Reader {
            name: "GetObjectLegalHold",
            root: "LegalHold",
            inner: "@FIELD@",
            field: "Status",
            real: "OFF",
            fake: "ON",
            read: unrooted::<ObjectLegalHold>,
        },
        Reader {
            name: "GetObjectLockConfiguration",
            root: "ObjectLockConfiguration",
            inner: "@FIELD@",
            field: "ObjectLockEnabled",
            real: "Disabled",
            fake: "Enabled",
            read: unrooted::<ObjectLockConfiguration>,
        },
        Reader {
            name: "ListBuckets",
            root: "ListAllMyBucketsResult",
            inner: "<~Buckets><~Bucket><~Name>a</~Name><~CreationDate>d</~CreationDate></~Bucket></~Buckets>@FIELD@",
            field: "ContinuationToken",
            real: "t-real",
            fake: "t-fake",
            read: unrooted::<ListAllMyBucketsResult>,
        },
        Reader {
            name: "DeleteObjects",
            root: "DeleteResult",
            inner: "<~Deleted>@FIELD@</~Deleted>",
            field: "Key",
            real: "k-real",
            fake: "k-fake",
            read: unrooted::<DeleteObjectsResult>,
        },
    ]
}

impl Reader {
    fn element(&self, prefix: &str, value: &str) -> String {
        format!("<{prefix}{0}>{value}</{prefix}{0}>", self.field)
    }

    /// The document, with the inner elements in the vocabulary of `prefix`,
    /// and `field` where `@FIELD@` stands.
    fn document(&self, open: &str, close: &str, prefix: &str, field: &str) -> String {
        let inner = self.inner.replace("@FIELD@", field).replace('~', prefix);
        format!("<{open}>{inner}</{close}>")
    }

    fn real(&self, prefix: &str) -> String {
        self.element(prefix, self.real)
    }

    fn default_namespace(&self, field: &str) -> String {
        let root = self.root;
        self.document(&format!("{root} xmlns=\"{S3}\""), root, "", field)
    }

    fn expected(&self) -> String {
        (self.read)(&self.default_namespace(&self.real(""))).unwrap_or_else(|error| {
            panic!(
                "{}: the default namespace answer must read: {error}",
                self.name
            )
        })
    }

    /// The foreign ways to write the field, each with its name.
    fn foreign_fields(&self) -> Vec<(&'static str, String)> {
        let (name, fake) = (self.field, self.fake);
        vec![
            (
                "prefix bound to another namespace",
                format!("<x:{name} xmlns:x=\"{OTHER}\">{fake}</x:{name}>"),
            ),
            (
                "default namespace of another one",
                format!("<{name} xmlns=\"{OTHER}\">{fake}</{name}>"),
            ),
            ("unbound prefix", format!("<y:{name}>{fake}</y:{name}>")),
            (
                "empty element of another namespace",
                format!("<x:{name} xmlns:x=\"{OTHER}\"/>"),
            ),
            (
                "wrapper of another namespace",
                format!("<x:Extra xmlns:x=\"{OTHER}\"><{name}>{fake}</{name}></x:Extra>"),
            ),
        ]
    }
}

#[test]
fn the_s3_vocabulary_reads_in_every_spelling() {
    for reader in readers() {
        let expected = reader.expected();
        let root = reader.root;
        let unqualified = reader.document(root, root, "", &reader.real(""));
        assert_eq!(
            (reader.read)(&unqualified).as_ref(),
            Ok(&expected),
            "{}: unqualified",
            reader.name
        );
        let prefixed = reader.document(
            &format!("s3:{root} xmlns:s3=\"{S3}\""),
            &format!("s3:{root}"),
            "s3:",
            &reader.real("s3:"),
        );
        assert_eq!(
            (reader.read)(&prefixed).as_ref(),
            Ok(&expected),
            "{}: prefix bound to the S3 namespace",
            reader.name
        );
        let declared_inside = reader.default_namespace(&format!(
            "<s3:{0} xmlns:s3=\"{S3}\">{1}</s3:{0}>",
            reader.field, reader.real
        ));
        assert_eq!(
            (reader.read)(&declared_inside).as_ref(),
            Ok(&expected),
            "{}: prefix bound to the S3 namespace on the field",
            reader.name
        );
        for namespace in [
            OTHER,
            "http://s3.amazonaws.com/doc/2006-03-01",
            "urn:a&#47;b",
        ] {
            let other_root = reader.document(
                &format!("{root} xmlns=\"{namespace}\""),
                root,
                "",
                &reader.real(""),
            );
            assert_eq!(
                (reader.read)(&other_root).as_ref(),
                Ok(&expected),
                "{}: a document element in {namespace} sets the vocabulary",
                reader.name
            );
        }
        let unbound = reader.document(
            &format!("y:{root}"),
            &format!("y:{root}"),
            "",
            &reader.real(""),
        );
        assert_eq!(
            (reader.read)(&unbound).as_ref(),
            Ok(&expected),
            "{}: a document element with an unbound prefix is not refused",
            reader.name
        );
    }
}

#[test]
fn a_field_outside_the_vocabulary_is_absent_and_never_fills_the_known_one() {
    let (mut optional, mut required) = (0, 0);
    for reader in readers() {
        let expected = reader.expected();
        let absent = (reader.read)(&reader.default_namespace(""));
        if absent.is_ok() {
            optional += 1;
        } else {
            required += 1;
        }
        for (what, foreign) in reader.foreign_fields() {
            let alone = reader.default_namespace(&foreign);
            assert_eq!(
                (reader.read)(&alone),
                absent,
                "{}: {what} alone is not read as the field",
                reader.name
            );
            let unqualified = reader.document(reader.root, reader.root, "", &foreign);
            assert_eq!(
                (reader.read)(&unqualified),
                absent,
                "{}: {what} in an unqualified document is not read as the field",
                reader.name
            );

            for beside in [
                format!("{foreign}{}", reader.real("")),
                format!("{}{foreign}", reader.real("")),
            ] {
                let body = reader.default_namespace(&beside);
                assert_eq!(
                    (reader.read)(&body).as_ref(),
                    Ok(&expected),
                    "{}: {what} beside the real field: {body}",
                    reader.name
                );
            }
        }
    }
    assert!(
        optional > 0 && required > 0,
        "{optional} optional, {required} required"
    );
}

#[test]
fn references_in_a_namespace_are_expanded_before_it_is_compared() {
    for reader in readers() {
        let expected = reader.expected();
        let root = reader.root;
        let absent = (reader.read)(&reader.default_namespace(""));
        let field = reader.field;
        for encoded in [
            "http://s3.amazonaws.com/doc/2006-03-01&#47;",
            "http://s3.amazonaws.com/doc/2006-03-01&#x2F;",
            "http://s3.amazonaws.com/doc/2006-03-01&#x2f;",
        ] {
            let in_root = reader.document(
                &format!("{root} xmlns=\"{encoded}\""),
                root,
                "",
                &reader.real(""),
            );
            assert_eq!(
                (reader.read)(&in_root).as_ref(),
                Ok(&expected),
                "{}: {encoded} on the document element",
                reader.name
            );
            let nested = reader.default_namespace(&format!(
                "<{field} xmlns=\"{encoded}\">{}</{field}>",
                reader.real
            ));
            assert_eq!(
                (reader.read)(&nested).as_ref(),
                Ok(&expected),
                "{}: {encoded} on a nested binding",
                reader.name
            );
        }
        let same = reader.document(
            &format!("{root} xmlns=\"urn:a&#47;b\""),
            root,
            "",
            &format!("<{field} xmlns=\"urn:a/b\">{}</{field}>", reader.real),
        );
        assert_eq!(
            (reader.read)(&same).as_ref(),
            Ok(&expected),
            "{}: a reference and its character are the same namespace",
            reader.name
        );
        let other = reader.document(
            &format!("{root} xmlns=\"urn:a&#47;b\""),
            root,
            "",
            &format!("<{field} xmlns=\"urn:a&#47;c\">{}</{field}>", reader.fake),
        );
        assert_eq!(
            (reader.read)(&other),
            absent,
            "{}: another namespace behind a reference",
            reader.name
        );
    }
}

#[test]
fn unresolved_bindings_do_not_supply_fields() {
    for uri in ["urn:x:&unknown;", "urn:x:&#xGG;"] {
        let body = format!(
            r#"<ListBucketResult xmlns="{uri}" xmlns:x="{uri}"><Name>inherited</Name>
            <x:Name>aliased</x:Name><IsTruncated xmlns="">false</IsTruncated></ListBucketResult>"#
        );
        let expected = from_xml_root::<ListBucketResult>(
            "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
            "ListBucketResult",
        );
        let parsed = from_xml_root::<ListBucketResult>(&body, "ListBucketResult");
        assert_eq!(format!("{parsed:?}"), format!("{expected:?}"), "{uri}");
    }
}

#[test]
fn the_reserved_xml_binding_accepts_references_on_visible_elements() {
    let page = |root, field| {
        format!(
            r#"<ListBucketResult xmlns:xml="{root}" xml:lang="en">
            <Name xmlns:xml="{field}" xml:lang="en">sample</Name>
            <IsTruncated>false</IsTruncated></ListBucketResult>"#
        )
    };
    let literal = "http://www.w3.org/XML/1998/namespace";
    let encoded = "http://www.w3.org/XML/1998&#47;namespace";
    let expected =
        from_xml_root::<ListBucketResult>(&page(literal, literal), "ListBucketResult").unwrap();
    for (root, field) in [(encoded, literal), (literal, encoded)] {
        let parsed = from_xml_root::<ListBucketResult>(&page(root, field), "ListBucketResult")
            .unwrap_or_else(|error| {
                panic!("xml binding on root {root} and field {field}: {error}")
            });
        assert_eq!(format!("{parsed:?}"), format!("{expected:?}"));
    }
}

#[test]
fn a_byte_order_mark_does_not_move_the_rename() {
    let page = format!(
        "<ListBucketResult xmlns=\"{S3}\"><Name>b\u{fc}cket \u{2713}</Name>\
         <x:Info xmlns:x=\"{OTHER}\">\u{e9}\u{2713}</x:Info><!--\u{e9}-->\
         <x:Info xmlns:x=\"{OTHER}\"/><IsTruncated>false</IsTruncated>\
         <MaxKeys>1</MaxKeys><KeyCount>0</KeyCount></ListBucketResult>"
    );
    let plain = from_xml_root::<ListBucketResult>(&page, "ListBucketResult").unwrap();
    assert_eq!(plain.name, "b\u{fc}cket \u{2713}");
    let marked = format!("\u{feff}<?xml version=\"1.0\"?>{page}");
    assert!(matches!(
        s3_vocabulary(&marked, Some("ListBucketResult")).unwrap(),
        Cow::Owned(_)
    ));
    let read = from_xml_root::<ListBucketResult>(&marked, "ListBucketResult").unwrap();
    assert_eq!(format!("{read:?}"), format!("{plain:?}"));
}

#[test]
fn a_rewritten_document_is_never_longer_than_the_original() {
    let mut body = format!("<ListBucketResult xmlns=\"{S3}\">");
    for _ in 0..500 {
        body.push_str("<x:a xmlns:x=\"u\"/><b xmlns=\"u\"></b>");
    }
    body.push_str("</ListBucketResult>");
    let Cow::Owned(rewritten) = s3_vocabulary(&body, Some("ListBucketResult")).unwrap() else {
        panic!("the foreign elements were not renamed");
    };
    assert!(rewritten.len() < body.len());
    assert!(
        rewritten.capacity() <= body.len(),
        "{} reserved for {} bytes",
        rewritten.capacity(),
        body.len()
    );
}

#[test]
fn the_published_list_object_versions_example_reads_as_it_did() {
    let body = include_str!(
        "../../../tests/fixtures/responses/ListVersionsResult/ListObjectVersions-3.xml"
    );
    assert!(
        body.contains("doc/2006-03-01\""),
        "the example has no final slash"
    );
    let read = from_xml_root::<ListVersionsResult>(body, "ListVersionsResult").unwrap();
    assert_eq!((read.versions.len(), read.delete_markers.len()), (3, 2));
}

#[test]
fn a_document_that_needs_no_rename_is_read_where_it_is() {
    let body = format!(
        "<ListBucketResult xmlns=\"{S3}\"><IsTruncated>false</IsTruncated></ListBucketResult>"
    );
    assert!(matches!(
        s3_vocabulary(&body, Some("ListBucketResult")).unwrap(),
        Cow::Borrowed(_)
    ));
    let foreign = format!(
        "<ListBucketResult xmlns=\"{S3}\"><x:Extra xmlns:x=\"{OTHER}\"><a/></x:Extra><IsTruncated>false</IsTruncated></ListBucketResult>"
    );
    assert!(matches!(
        s3_vocabulary(&foreign, Some("ListBucketResult")).unwrap(),
        Cow::Owned(_)
    ));
}
