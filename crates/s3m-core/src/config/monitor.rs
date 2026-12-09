//! The monitor rules of a host in `config.yml`: what `s3m monitor` checks in
//! each of its buckets.

use super::deserialize_null_as_default;
use serde::{Deserialize, Deserializer, de::Error};

const fn default_monitor_age() -> u64 {
    86_400
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum MonitorAgeValue {
    Integer(u64),
    Text(String),
}

pub(super) fn parse_monitor_age_text(value: &str) -> std::result::Result<u64, String> {
    if let Ok(seconds) = value.parse::<u64>() {
        return Ok(seconds);
    }

    let unit = value
        .chars()
        .last()
        .ok_or_else(|| "monitor age can not be empty".to_string())?;
    let amount = value
        .get(..value.len().saturating_sub(1))
        .ok_or_else(|| format!("Invalid monitor age '{value}'"))?;

    let multiplier = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3_600,
        'd' => 86_400,
        _ => {
            return Err(format!(
                "Invalid monitor age '{value}'. Expected seconds or a suffix: s, m, h, d"
            ));
        }
    };

    let amount = amount.parse::<u64>().map_err(|_| {
        format!("Invalid monitor age '{value}'. Expected an integer followed by s, m, h, or d")
    })?;

    amount
        .checked_mul(multiplier)
        .ok_or_else(|| format!("Invalid monitor age '{value}'. Value is too large"))
}

fn deserialize_monitor_age<'de, D>(deserializer: D) -> std::result::Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    match MonitorAgeValue::deserialize(deserializer)? {
        MonitorAgeValue::Integer(seconds) => Ok(seconds),
        MonitorAgeValue::Text(value) => parse_monitor_age_text(&value).map_err(D::Error::custom),
    }
}

#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
pub struct MonitorRule {
    // Optional: when omitted (or empty) the rule scans the whole bucket.
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub prefix: String,

    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub suffix: String,

    #[serde(
        default = "default_monitor_age",
        deserialize_with = "deserialize_monitor_age"
    )]
    pub age: u64,

    #[serde(default)]
    pub size: u64,
}
