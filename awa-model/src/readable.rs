//! Column types that read any value PostgreSQL can hold.
//!
//! PostgreSQL stores JSON that `serde_json` refuses to parse (nesting past 128
//! levels, numbers past `f64`) and timestamps that chrono can't hold
//! (`infinity`). awa's own clients don't insert such jobs, but SQL producers
//! can. Decoding one as an error would fail the whole statement, so a single
//! job would stop every claim and list that includes it. These types stand in
//! a value that can be read, and the worker then fails that one job.

use chrono::{DateTime, SubsecRound, TimeDelta, Utc};
use serde_json::Value;
use sqlx::error::BoxDynError;
use sqlx::postgres::{PgTypeInfo, PgValueFormat, PgValueRef, Postgres};
use sqlx::{Decode, Type};

/// The one key of the object that stands in for JSON that can't be read. Its
/// value says why.
const UNREADABLE_KEY: &str = "_awa_unreadable";

/// The stand-in for JSON that can't be read because of `reason`.
pub(crate) fn unreadable(reason: impl std::fmt::Display) -> Value {
    serde_json::json!({ UNREADABLE_KEY: reason.to_string() })
}

/// Why `value` couldn't be read, if it is a stand-in.
#[doc(hidden)]
pub fn unreadable_reason(value: &Value) -> Option<&str> {
    value.as_object()?.get(UNREADABLE_KEY)?.as_str()
}

/// A `jsonb` column.
#[derive(Debug)]
pub(crate) struct ReadableJson(Value);

impl Type<Postgres> for ReadableJson {
    fn type_info() -> PgTypeInfo {
        <Value as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <Value as Type<Postgres>>::compatible(ty)
    }
}

impl<'r> Decode<'r, Postgres> for ReadableJson {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(Self(
            <Value as Decode<Postgres>>::decode(value).unwrap_or_else(unreadable),
        ))
    }
}

impl From<ReadableJson> for Value {
    fn from(json: ReadableJson) -> Self {
        json.0
    }
}

/// A `text[]` column, which SQL can store with `NULL` elements: those are left
/// out.
#[derive(Debug)]
pub(crate) struct ReadableTexts(Vec<String>);

impl Type<Postgres> for ReadableTexts {
    fn type_info() -> PgTypeInfo {
        <Vec<String> as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <Vec<String> as Type<Postgres>>::compatible(ty)
    }
}

impl<'r> Decode<'r, Postgres> for ReadableTexts {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let texts = <Vec<Option<String>> as Decode<Postgres>>::decode(value)?;
        Ok(Self(texts.into_iter().flatten().collect()))
    }
}

impl From<ReadableTexts> for Vec<String> {
    fn from(texts: ReadableTexts) -> Self {
        texts.0
    }
}

/// A job's `run_at`. A time chrono can't hold becomes the latest one it can,
/// or the Unix epoch, which is as good as any other time that has passed.
#[derive(Debug)]
pub(crate) struct ReadableTime(DateTime<Utc>);

impl Type<Postgres> for ReadableTime {
    fn type_info() -> PgTypeInfo {
        <DateTime<Utc> as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <DateTime<Utc> as Type<Postgres>>::compatible(ty)
    }
}

impl<'r> Decode<'r, Postgres> for ReadableTime {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        if value.format() == PgValueFormat::Text {
            return <DateTime<Utc> as Decode<Postgres>>::decode(value).map(Self);
        }
        Ok(Self(time_from_postgres(<i64 as Decode<Postgres>>::decode(
            value,
        )?)))
    }
}

impl From<ReadableTime> for DateTime<Utc> {
    fn from(time: ReadableTime) -> Self {
        time.0
    }
}

/// Microseconds from 2000-01-01, as PostgreSQL sends a timestamp.
fn time_from_postgres(micros: i64) -> DateTime<Utc> {
    const POSTGRES_EPOCH_UNIX_SECS: i64 = 946_684_800;
    DateTime::from_timestamp(POSTGRES_EPOCH_UNIX_SECS, 0)
        .and_then(|epoch| epoch.checked_add_signed(TimeDelta::microseconds(micros)))
        .unwrap_or(if micros > 0 {
            DateTime::<Utc>::MAX_UTC.trunc_subsecs(6)
        } else {
            DateTime::<Utc>::UNIX_EPOCH
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_chrono_cannot_hold_are_clamped() {
        assert_eq!(
            time_from_postgres(i64::MAX),
            DateTime::<Utc>::MAX_UTC.trunc_subsecs(6)
        );
        assert_eq!(time_from_postgres(i64::MIN), DateTime::<Utc>::UNIX_EPOCH);
        assert_eq!(
            time_from_postgres(1_500_000).to_rfc3339(),
            "2000-01-01T00:00:01.500+00:00"
        );
    }
}
