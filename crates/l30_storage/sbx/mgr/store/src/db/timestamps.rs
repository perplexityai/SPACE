//! Manager timestamps use whole, nonnegative Unix seconds, regardless of SQLite affinity.
//! Historical SQLite UTC and RFC3339 text remain readable during rolling upgrades.

use std::fmt;

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, Value, ValueRef};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EpochSeconds(i64);

#[derive(Debug, thiserror::Error)]
#[error("expected whole nonnegative Unix seconds or a whole-second UTC timestamp")]
pub struct InvalidTimestamp;

impl EpochSeconds {
    pub fn parse(text: &str) -> std::result::Result<Self, InvalidTimestamp> {
        if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) {
            return text.parse().map(Self).map_err(|_| InvalidTimestamp);
        }
        let timestamp = text.parse::<jiff::Timestamp>().ok().or_else(|| {
            jiff::civil::DateTime::strptime("%Y-%m-%d %H:%M:%S", text)
                .ok()?
                .to_zoned(jiff::tz::TimeZone::UTC)
                .ok()
                .map(|value| value.timestamp())
        });
        timestamp
            .filter(|value| value.as_second() >= 0 && value.as_nanosecond() % 1_000_000_000 == 0)
            .map(|value| Self(value.as_second()))
            .ok_or(InvalidTimestamp)
    }

    pub(in crate::db) fn decode(value: &Value) -> FromSqlResult<Self> {
        Self::column_result(ValueRef::from(value))
    }

    pub fn get(self) -> i64 {
        self.0
    }

    pub fn unsigned(self) -> u64 {
        self.0.cast_unsigned()
    }
}

impl FromSql for EpochSeconds {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value {
            ValueRef::Integer(value) if value >= 0 => Ok(Self(value)),
            ValueRef::Text(value) => std::str::from_utf8(value)
                .ok()
                .and_then(|value| Self::parse(value).ok())
                .ok_or_else(|| FromSqlError::Other(Box::new(InvalidTimestamp))),
            _ => Err(FromSqlError::Other(Box::new(InvalidTimestamp))),
        }
    }
}

impl fmt::Display for EpochSeconds {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Diagnostic paths preserve corrupt text for degraded reporting instead of
/// making a malformed timestamp hide the sandbox's raw lifecycle state.
pub(in crate::db) fn diagnostic_text(value: Value) -> Option<String> {
    match EpochSeconds::decode(&value) {
        Ok(value) => Some(value.to_string()),
        Err(_) => match value {
            Value::Text(value) => Some(value),
            Value::Integer(value) => Some(value.to_string()),
            _ => None,
        },
    }
}

pub(super) fn diagnostic_column(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<String> {
    let value: Value = row.get(index)?;
    let data_type = value.data_type();
    diagnostic_text(value).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(index, data_type, Box::new(InvalidTimestamp))
    })
}

#[cfg(test)]
mod tests;
