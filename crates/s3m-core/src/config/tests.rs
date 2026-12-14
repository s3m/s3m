#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::unnecessary_wraps,
    clippy::too_many_lines,
    clippy::format_push_string
)]

use super::monitor::parse_monitor_age_text;
use super::*;
use crate::s3::Region;
use secrecy::ExposeSecret;
use std::io::Write;
use std::str::FromStr;
use tempfile::NamedTempFile;

const CONF: &str = r"---
hosts:
  s3:
    region: xx-region-y.foo
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket";

const CONF_AWS: &str = r"---
hosts:
  s3:
    region: eu-central-2
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket";

const CONF_OTHER: &str = r"---
hosts:
  s3:
    endpoint: s3.us-west-000.backblazeb2.com
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket";

const CONF_NO_REGION: &str = r"---
hosts:
  s3:
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket";

const CONF_X_REGION: &str = r"---
hosts:
  s3:
    region: x
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket";

const CONF_ENDPOINT_AND_REGION: &str = r"---
hosts:
  s3:
    endpoint: https://rustfs.example.com
    region: us-east-1
    access_key: XXX
    secret_key: YYY
    bucket: my-bucket";

const CONF_COMPRESS: &str = r"---
hosts:
  s3:
    region: us-east-2
    access_key: XXX
    secret_ke: YYY
    compress: true";

const CONF_ENCRYPT: &str = r"---
hosts:
  s3:
    region: us-east-2
    access_key: XXX
    secret_ke: YYY
    compress: true
    enc_key: secret";

const CONF_MONITOR: &str = r"---
hosts:
  s3:
    endpoint: https://s3.example.test
    access_key: XXX
    secret_key: YYY
    buckets:
      bucket_A:
        - prefix: backups/daily
          suffix: .log
          age: 1d
          size: 30720
      bucket_B:
        - prefix: foo
          age: 12h
          size: 1024
        - prefix: path/to/logs/
          age: 43200";

const CONF_MONITOR_DEFAULTS: &str = r"---
hosts:
  s3:
    endpoint: https://s3.example.test
    access_key: XXX
    secret_key: YYY
    buckets:
      bucket_A:
        - prefix: backups/daily";

const CONF_MONITOR_NO_PREFIX: &str = r"---
hosts:
  s3:
    endpoint: https://s3.example.test
    access_key: XXX
    secret_key: YYY
    buckets:
      bucket_A:
        - suffix: .sql
          age: 12h";

const CONF_MONITOR_EMPTY_VALUES: &str = r#"---
hosts:
  s3:
    endpoint: https://s3.example.test
    access_key:
    secret_key: ~
    buckets:
      bucket_A:
        - prefix:
          suffix: null
          age: 1h
        - prefix: "~"
          suffix: "null""#;

#[test]
fn test_config_get_host() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    assert_eq!(c.hosts.len(), 1);
    assert_eq!(c.hosts.get("s3").unwrap().access_key, "XXX");
    assert_eq!(c.hosts.get("s3").unwrap().secret_key.expose_secret(), "YYY");
    assert_eq!(
        c.hosts.get("s3").unwrap().bucket,
        Some("my-bucket".to_string())
    );
    assert_eq!(
        c.hosts.get("s3").unwrap().region,
        Some("xx-region-y.foo".to_string())
    );
}

#[test]
fn test_missing_keys_message() {
    let unsigned = "set it, or use --no-sign-request for a public bucket";
    assert_eq!(
        missing_keys_message("h", ("A", false), ("B", false), true),
        None
    );
    assert_eq!(
        missing_keys_message("h", ("", false), ("B", false), true).as_deref(),
        Some(format!("hosts.h has no access_key in the config; {unsigned}").as_str())
    );
    assert_eq!(
        missing_keys_message("h", ("A", false), ("", false), true).as_deref(),
        Some(format!("hosts.h has no secret_key in the config; {unsigned}").as_str())
    );
    assert_eq!(
        missing_keys_message("h", ("", false), ("", false), true).as_deref(),
        Some(
            format!("hosts.h has no access_key and secret_key in the config; {unsigned}").as_str()
        )
    );
    // A set but empty AWS_* variable replaces the config's key: name it.
    assert_eq!(
            missing_keys_message("h", ("", true), ("B", true), true).as_deref(),
            Some(
                format!(
                    "hosts.h has no access_key (AWS_ACCESS_KEY_ID is set but empty) in the config; {unsigned}"
                )
                .as_str()
            )
        );
    // Presigned URLs (share) are always signed: no --no-sign-request hint.
    assert_eq!(
        missing_keys_message("h", ("", false), ("B", false), false).as_deref(),
        Some("hosts.h has no access_key in the config; set it")
    );
}

#[test]
fn test_credentials_skip_the_check_for_unsigned_requests() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file
        .write_all(b"hosts:\n  h:\n    region: us-east-1\n")
        .unwrap();
    let c = Config::new(tmp_file.into_temp_path()).unwrap();
    assert!(c.get_host("h").unwrap().credentials("h", true).is_ok());
}

#[test]
fn test_config_get_host_missing() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    assert!(c.get_host("foo").is_err());
}

#[test]
fn test_config_get_region_missing() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF_NO_REGION.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    let h = c.get_host("s3");
    assert!(h.is_ok());
    let h = h.unwrap();
    let r = h.get_region();
    println!("{r:?}");
}

#[test]
fn test_config_get_aws_region() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF_AWS.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    let h = c.get_host("s3");
    assert!(h.is_ok());
    let h = h.unwrap();
    let r = h.get_region();
    assert!(r.is_ok());
    let r = r.unwrap();
    assert_eq!(r, Region::aws("eu-central-2"));
}

#[test]
fn test_config_get_custom_aws_region() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    let h = c.get_host("s3");
    assert!(h.is_ok());
    let h = h.unwrap();
    let r = h.get_region().unwrap();
    assert_eq!(
        r,
        Region::Custom {
            name: "xx-region-y".to_string(),
            endpoint: "xx-region-y.foo".to_string(),
        },
    );
}

#[test]
fn test_config_get_custom_region() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF_OTHER.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    let h = c.get_host("s3");
    assert!(h.is_ok());
    let h = h.unwrap();
    let r = h.get_region();
    assert!(r.is_ok());
    let r = r.unwrap();
    assert_eq!(
        r,
        Region::Custom {
            name: String::new(),
            endpoint: "s3.us-west-000.backblazeb2.com".to_string()
        }
    );
}

#[test]
fn test_config_get_bad_region() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF_X_REGION.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    let h = c.get_host("s3");
    assert!(h.is_ok());
    let h = h.unwrap();
    let r = h.get_region();
    assert!(r.is_err());
}

#[test]
fn test_config_get_endpoint_and_region_prefers_custom_endpoint() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file
        .write_all(CONF_ENDPOINT_AND_REGION.as_bytes())
        .unwrap();
    let c = Config::new(tmp_file.into_temp_path()).unwrap();
    let h = c.get_host("s3").unwrap();
    let r = h.get_region().unwrap();
    assert_eq!(
        r,
        Region::Custom {
            name: "us-east-1".to_string(),
            endpoint: "https://rustfs.example.com".to_string(),
        }
    );
}

#[test]
fn test_config_monitor_rules() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF_MONITOR.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path()).unwrap();
    let host = c.get_host("s3").unwrap();

    assert_eq!(host.buckets.len(), 2);
    assert_eq!(host.buckets["bucket_A"].len(), 1);
    assert_eq!(
        host.buckets["bucket_A"][0],
        MonitorRule {
            prefix: "backups/daily".to_string(),
            suffix: ".log".to_string(),
            age: 86_400,
            size: 30_720,
        }
    );
    assert_eq!(host.buckets["bucket_B"].len(), 2);
    assert_eq!(
        host.buckets["bucket_B"][0],
        MonitorRule {
            prefix: "foo".to_string(),
            suffix: String::new(),
            age: 43_200,
            size: 1_024,
        }
    );
}

#[test]
fn test_config_monitor_rule_defaults() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file
        .write_all(CONF_MONITOR_DEFAULTS.as_bytes())
        .unwrap();
    let c = Config::new(tmp_file.into_temp_path()).unwrap();
    let host = c.get_host("s3").unwrap();
    let rule = &host.buckets["bucket_A"][0];

    assert_eq!(rule.prefix, "backups/daily");
    assert_eq!(rule.suffix, "");
    assert_eq!(rule.age, 86_400);
    assert_eq!(rule.size, 0);
}

#[test]
fn test_config_monitor_rule_optional_prefix() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file
        .write_all(CONF_MONITOR_NO_PREFIX.as_bytes())
        .unwrap();
    let c = Config::new(tmp_file.into_temp_path()).unwrap();
    let host = c.get_host("s3").unwrap();
    let rule = &host.buckets["bucket_A"][0];

    // prefix omitted -> empty string -> whole-bucket scan
    assert_eq!(rule.prefix, "");
    assert_eq!(rule.suffix, ".sql");
    assert_eq!(rule.age, 43_200);
}

#[test]
fn test_config_empty_values_as_default() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file
        .write_all(CONF_MONITOR_EMPTY_VALUES.as_bytes())
        .unwrap();
    let c = Config::new(tmp_file.into_temp_path()).unwrap();
    let host = c.get_host("s3").unwrap();
    let rule = &host.buckets["bucket_A"][0];
    let quoted = &host.buckets["bucket_A"][1];

    // empty, `~` and `null` parse as null and fall back to the field defaults
    assert_eq!(host.access_key, "");
    assert_eq!(host.secret_key.expose_secret(), "");
    assert_eq!(rule.prefix, "");
    assert_eq!(rule.suffix, "");
    assert_eq!(rule.age, 3_600);

    // quoted values stay literal strings
    assert_eq!(quoted.prefix, "~");
    assert_eq!(quoted.suffix, "null");
}

#[test]
fn test_config_parse_error_hides_secret_key() {
    let base = "---\nhosts:\n  s3:\n    endpoint: https://s3.example.test\n    access_key: XXX\n";
    let broken = [
        // unclosed quote
        "    secret_key: \"TOPSECRET\n",
        // unclosed flow sequence
        "    secret_key: [TOPSECRET\n",
        // mapping where a string is expected
        "    secret_key: {nested: TOPSECRET}\n",
        // bad indentation right after the secret
        "    secret_key: TOPSECRET\n      bucket: b\n",
        // invalid value on the line after the secret
        "    secret_key: TOPSECRET\n    compress: maybe\n",
    ];

    for tail in broken {
        let mut tmp_file = NamedTempFile::new().unwrap();
        tmp_file
            .write_all(format!("{base}{tail}").as_bytes())
            .unwrap();
        let err = Config::new(tmp_file.into_temp_path()).unwrap_err();

        for rendered in [format!("{err:#}"), format!("{err:?}")] {
            assert!(rendered.contains("unable to parse config file"));
            assert!(
                !rendered.contains("TOPSECRET"),
                "secret leaked for {tail:?}: {rendered}"
            );
        }
    }
}

#[test]
fn test_config_duplicate_keys_are_rejected() {
    let duplicated = [
        (
            "---\nhosts:\n  s3:\n    endpoint: https://one.example.test\n  s3:\n    endpoint: https://two.example.test\n",
            "duplicate key `s3` at line 5, column 3",
        ),
        (
            "---\nhosts:\n  s3:\n    endpoint: https://s3.example.test\n    buckets:\n      bucket_A:\n        - prefix: a\n      bucket_A:\n        - prefix: b\n",
            "duplicate key `bucket_A` at line 8, column 7",
        ),
        (
            "---\nhosts:\n  s3:\n    access_key: a\n    secret_key: s\n    access_key: b\n",
            "duplicate key `access_key` at line 6, column 5",
        ),
    ];

    for (yaml, expected) in duplicated {
        let mut tmp_file = NamedTempFile::new().unwrap();
        tmp_file.write_all(yaml.as_bytes()).unwrap();
        let err = Config::new(tmp_file.into_temp_path()).unwrap_err();
        let rendered = format!("{err:#}");

        assert!(rendered.contains(expected), "{rendered}");
        // serde-saphyr's hint names an option the CLI does not expose
        assert!(!rendered.contains("DuplicateKeyPolicy"), "{rendered}");
    }
}

#[test]
fn test_config_parse_error_names_field() {
    let base = "---\nhosts:\n  s3:\n    endpoint: https://s3.example.test\n";
    let invalid = [
        (
            "    compress: maybe\n",
            "hosts.s3.compress: invalid boolean at line 5, column 15",
        ),
        (
            "    buckets:\n      bucket_A:\n        - prefix: logs/\n          age: 30x\n",
            "hosts.s3.buckets.bucket_A[0].age:",
        ),
    ];

    for (tail, expected) in invalid {
        let mut tmp_file = NamedTempFile::new().unwrap();
        tmp_file
            .write_all(format!("{base}{tail}").as_bytes())
            .unwrap();
        let err = Config::new(tmp_file.into_temp_path()).unwrap_err();

        assert!(format!("{err:#}").contains(expected), "{err:#}");
    }
}

#[test]
fn test_parse_monitor_age_text_units() {
    assert_eq!(parse_monitor_age_text("30s").unwrap(), 30);
    assert_eq!(parse_monitor_age_text("15m").unwrap(), 900);
    assert_eq!(parse_monitor_age_text("12h").unwrap(), 43_200);
    assert_eq!(parse_monitor_age_text("7d").unwrap(), 604_800);
    assert_eq!(parse_monitor_age_text("86400").unwrap(), 86_400);
}

#[test]
fn test_parse_monitor_age_text_invalid_unit() {
    let err = parse_monitor_age_text("1w").unwrap_err();
    assert!(err.contains("Expected seconds or a suffix"));
}

#[test]
fn debug_of_a_host_omits_endpoint_credentials() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file
        .write_all(
            b"---\nhosts:\n  s3:\n    endpoint: https://operator:s3cret@minio.example:9000/base?token=s3cret#frag\n    secret_key: other\n",
        )
        .unwrap();
    let config = Config::new(tmp_file.into_temp_path()).unwrap();
    let shown = format!("{:?}", config.get_host("s3").unwrap());
    assert!(
        !shown.contains("s3cret"),
        "debug printed an endpoint credential"
    );
    assert!(
        !shown.contains("operator"),
        "debug printed endpoint userinfo"
    );
    assert!(shown.contains("minio.example:9000"));
}

#[test]
fn debug_of_a_host_omits_percent_encoded_secrets_and_a_credential_region() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file
        .write_all(
            b"---\nhosts:\n  path:\n    endpoint: https://files.example/vv%2Bpath\n    secret_key: vv+path\n  region:\n    region: https://region-user:region-pass@region.example/hide?token=region-token\n    secret_key: other\n",
        )
        .unwrap();
    let config = Config::new(tmp_file.into_temp_path()).unwrap();
    let path = format!("{:?}", config.get_host("path").unwrap());
    assert!(
        !path.contains("vv%2Bpath") && !path.contains("vv+path"),
        "debug printed a percent-encoded path secret"
    );
    assert!(path.contains("files.example"));
    let region = format!("{:?}", config.get_host("region").unwrap());
    assert!(
        !region.contains("region-user")
            && !region.contains("region-pass")
            && !region.contains("region-token"),
        "debug printed a credential pasted into region"
    );
}

#[test]
fn test_config_get_compress() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF_COMPRESS.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    let h = c.get_host("s3");
    assert!(h.is_ok());
    let h = h.unwrap();
    let r = h.get_region();
    assert!(r.is_ok());
    let r = r.unwrap();
    assert_eq!(r, Region::aws("us-east-2"));
    assert_eq!(h.compress, Some(true));
}

#[test]
fn test_config_get_compress_and_encrypt() {
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(CONF_ENCRYPT.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();
    let h = c.get_host("s3");
    assert!(h.is_ok());
    let h = h.unwrap();
    let r = h.get_region();
    assert!(r.is_ok());
    let r = r.unwrap();
    assert_eq!(r, Region::aws("us-east-2"));
    assert_eq!(h.compress, Some(true));
    assert_eq!(
        h.enc_key.as_ref().map(ExposeSecret::expose_secret),
        Some("secret")
    );
}

#[test]
fn test_config_get_aws_regions_endpoints() {
    // https://docs.aws.amazon.com/general/latest/gr/rande.html
    let aws_s3_regions = vec![
        ("US East (Ohio)", "us-east-2", "s3.us-east-2.amazonaws.com"),
        (
            "US East (N. Virginia)",
            "us-east-1",
            "s3.us-east-1.amazonaws.com",
        ),
        (
            "US West (N. California)",
            "us-west-1",
            "s3.us-west-1.amazonaws.com",
        ),
        (
            "US West (Oregon)",
            "us-west-2",
            "s3.us-west-2.amazonaws.com",
        ),
        (
            "Africa (Cape Town)",
            "af-south-1",
            "s3.af-south-1.amazonaws.com",
        ),
        (
            "Asia Pacific (Hong Kong)",
            "ap-east-1",
            "s3.ap-east-1.amazonaws.com",
        ),
        (
            "Asia Pacific (Hyderabad)",
            "ap-south-2",
            "s3.ap-south-2.amazonaws.com",
        ),
        (
            "Asia Pacific (Jakarta)",
            "ap-southeast-3",
            "s3.ap-southeast-3.amazonaws.com",
        ),
        (
            "Asia Pacific (Melbourne)",
            "ap-southeast-4",
            "s3.ap-southeast-4.amazonaws.com",
        ),
        (
            "Asia Pacific (Mumbai)",
            "ap-south-1",
            "s3.ap-south-1.amazonaws.com",
        ),
        (
            "Asia Pacific (Osaka)",
            "ap-northeast-3",
            "s3.ap-northeast-3.amazonaws.com",
        ),
        (
            "Asia Pacific (Seoul)",
            "ap-northeast-2",
            "s3.ap-northeast-2.amazonaws.com",
        ),
        (
            "Asia Pacific (Singapore)",
            "ap-southeast-1",
            "s3.ap-southeast-1.amazonaws.com",
        ),
        (
            "Asia Pacific (Sydney)",
            "ap-southeast-2",
            "s3.ap-southeast-2.amazonaws.com",
        ),
        (
            "Asia Pacific (Tokyo)",
            "ap-northeast-1",
            "s3.ap-northeast-1.amazonaws.com",
        ),
        (
            "Canada (Central)",
            "ca-central-1",
            "s3.ca-central-1.amazonaws.com",
        ),
        (
            "Europe (Frankfurt)",
            "eu-central-1",
            "s3.eu-central-1.amazonaws.com",
        ),
        (
            "Europe (Ireland)",
            "eu-west-1",
            "s3.eu-west-1.amazonaws.com",
        ),
        ("Europe (London)", "eu-west-2", "s3.eu-west-2.amazonaws.com"),
        (
            "Europe (Milan)",
            "eu-south-1",
            "s3.eu-south-1.amazonaws.com",
        ),
        ("Europe (Paris)", "eu-west-3", "s3.eu-west-3.amazonaws.com"),
        (
            "Europe (Spain)",
            "eu-south-2",
            "s3.eu-south-2.amazonaws.com",
        ),
        (
            "Europe (Stockholm)",
            "eu-north-1",
            "s3.eu-north-1.amazonaws.com",
        ),
        (
            "Europe (Zurich)",
            "eu-central-2",
            "s3.eu-central-2.amazonaws.com",
        ),
        (
            "Israel (Tel Aviv)",
            "il-central-1",
            "s3.il-central-1.amazonaws.com",
        ),
        (
            "Middle East (Bahrain)",
            "me-south-1",
            "s3.me-south-1.amazonaws.com",
        ),
        (
            "Middle East (UAE)",
            "me-central-1",
            "s3.me-central-1.amazonaws.com",
        ),
        (
            "South America (São Paulo)",
            "sa-east-1",
            "s3.sa-east-1.amazonaws.com",
        ),
        (
            "AWS GovCloud (US-East)",
            "us-gov-east-1",
            "s3.us-gov-east-1.amazonaws.com",
        ),
        (
            "AWS GovCloud (US-West)",
            "us-gov-west-1",
            "s3.us-gov-west-1.amazonaws.com",
        ),
        (
            "new region",
            "new-region-1",
            "s3.new-region-1.amazonaws.com",
        ),
    ];

    let mut yaml_content = "---\nhosts:\n".to_string();
    for (name, region, _) in &aws_s3_regions {
        let formatted_name = name.replace(' ', "_");
        yaml_content.push_str(&format!("  {formatted_name}:\n    region: {region}\n\n"));
    }
    let mut tmp_file = NamedTempFile::new().unwrap();
    tmp_file.write_all(yaml_content.as_bytes()).unwrap();
    let c = Config::new(tmp_file.into_temp_path());
    assert!(c.is_ok());
    let c = c.unwrap();

    for (name, region, endpoint) in &aws_s3_regions {
        let formatted_name = name.replace(' ', "_");
        let h = c.get_host(&formatted_name);
        assert!(h.is_ok());
        let h = h.unwrap();
        let r = h.get_region();
        assert!(r.is_ok(), "Expected region to parse for '{formatted_name}'");
        let r = r.unwrap();
        assert_eq!(r, Region::from_str(region).unwrap());
        assert_eq!(r.endpoint(), (*endpoint).to_string());
    }
}

#[test]
fn test_config_dir_defaults_to_home_config() {
    assert_eq!(
        config_dir_from(None, Some(PathBuf::from("/home/u"))),
        PathBuf::from("/home/u/.config/s3m")
    );
}

#[test]
fn test_config_dir_honours_s3m_home() {
    assert_eq!(
        config_dir_from(
            Some(OsString::from("/var/lib/s3m")),
            Some(PathBuf::from("/home/u"))
        ),
        PathBuf::from("/var/lib/s3m")
    );
}

#[test]
fn test_config_dir_ignores_empty_s3m_home() {
    assert_eq!(
        config_dir_from(Some(OsString::new()), Some(PathBuf::from("/home/u"))),
        PathBuf::from("/home/u/.config/s3m")
    );
}

#[test]
fn test_config_dir_without_home_uses_temp_dir() {
    assert_eq!(
        config_dir_from(None, None),
        std::env::temp_dir().join(".config").join("s3m")
    );
}
