#[allow(unused_imports)]
use std::num::TryFromIntError;

#[cfg(feature = "chrono")]
#[allow(unused_imports)]
use chrono::{Duration, FixedOffset, NaiveDate, ParseError, TimeZone, Utc};

#[allow(unused_imports)]
use crate::KlickhouseError;
use crate::{
    Result, Value,
    convert::{FromSql, ToSql, unexpected_type},
    types::{Type, Tz, UTC},
};

#[allow(dead_code)]
pub(crate) fn days_to_ymd(days: u32) -> (i32, u32, u32) {
    let z = days as i64 + 719468;
    let era = (if z >= 0 { z } else { z - 146096 }) / 146097;
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m, d)
}

#[allow(dead_code)]
pub(crate) fn ymd_to_days(y: i32, m: u32, d: u32) -> Option<u32> {
    if m == 0 || m > 12 || d == 0 || d > 31 {
        return None;
    }
    let y = if m <= 2 { y - 1 } else { y } as i64;
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = (y - era * 400) as u32;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let z = era * 146097 + doe as i64 - 719468;
    if z < 0 {
        None
    } else {
        Some(z as u32)
    }
}

/// Wrapper type for Clickhouse `Date` type.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd, Debug, Default)]
pub struct Date(pub u16);

#[cfg(all(feature = "serde", feature = "chrono"))]
impl serde::Serialize for Date {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let date: NaiveDate = (*self).into();
        date.serialize(serializer)
    }
}

#[cfg(all(feature = "serde", feature = "chrono"))]
impl<'de> serde::Deserialize<'de> for Date {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let date: NaiveDate = NaiveDate::deserialize(deserializer)?;
        Ok(date.into())
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl serde::Serialize for Date {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let (y, m, d) = days_to_ymd(self.0 as u32);
        let date = jiff::civil::Date::new(y as i16, m as i8, d as i8)
            .map_err(|e| serde::ser::Error::custom(e.to_string()))?;
        date.serialize(serializer)
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl<'de> serde::Deserialize<'de> for Date {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let date = jiff::civil::Date::deserialize(deserializer)?;
        let days = date
            .since(jiff::civil::Date::new(1970, 1, 1).unwrap())
            .map_err(|e| serde::de::Error::custom(e.to_string()))?
            .get_days();
        if days < 0 || days > u16::MAX as i32 {
            return Err(serde::de::Error::custom("Date out of range"));
        }
        Ok(Date(days as u16))
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), not(feature = "jiff")))]
impl serde::Serialize for Date {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let (y, m, d) = days_to_ymd(self.0 as u32);
        let s = format!("{y:04}-{m:02}-{d:02}");
        s.serialize(serializer)
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), not(feature = "jiff")))]
impl<'de> serde::Deserialize<'de> for Date {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        let parts: Vec<&str> = raw.split('-').collect();
        if parts.len() != 3 {
            return Err(serde::de::Error::custom(
                "Invalid date format, expected YYYY-MM-DD",
            ));
        }
        let y: i32 = parts[0].parse().map_err(serde::de::Error::custom)?;
        let m: u32 = parts[1].parse().map_err(serde::de::Error::custom)?;
        let d: u32 = parts[2].parse().map_err(serde::de::Error::custom)?;
        let days = ymd_to_days(y, m, d)
            .ok_or_else(|| serde::de::Error::custom("Invalid date"))?;
        if days > u16::MAX as u32 {
            return Err(serde::de::Error::custom("Date out of range"));
        }
        Ok(Date(days as u16))
    }
}

impl ToSql for Date {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        Ok(Value::Date(self))
    }
}

impl FromSql for Date {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::Date) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::Date(x) => Ok(x),
            _ => unimplemented!(),
        }
    }
}

#[cfg(feature = "chrono")]
#[allow(deprecated)]
impl From<Date> for chrono::Date<Utc> {
    fn from(date: Date) -> Self {
        Utc.from_utc_date(&NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
            + Duration::days(date.0 as i64)
    }
}

#[cfg(feature = "chrono")]
#[allow(deprecated)]
impl From<chrono::Date<Utc>> for Date {
    fn from(other: chrono::Date<Utc>) -> Self {
        Self(
            other
                .signed_duration_since(
                    Utc.from_utc_date(&NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()),
                )
                .num_days() as u16,
        )
    }
}

#[cfg(feature = "chrono")]
impl From<Date> for chrono::NaiveDate {
    fn from(date: Date) -> Self {
        NaiveDate::from_ymd_opt(1970, 1, 1).unwrap() + Duration::days(date.0 as i64)
    }
}

#[cfg(feature = "chrono")]
impl From<chrono::NaiveDate> for Date {
    fn from(other: chrono::NaiveDate) -> Self {
        Self(
            other
                .signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
                .num_days() as u16,
        )
    }
}

#[cfg(feature = "jiff")]
impl From<Date> for jiff::civil::Date {
    fn from(date: Date) -> Self {
        let (y, m, d) = days_to_ymd(date.0 as u32);
        jiff::civil::Date::new(y as i16, m as i8, d as i8).unwrap()
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<jiff::civil::Date> for Date {
    type Error = KlickhouseError;

    fn try_from(date: jiff::civil::Date) -> Result<Self> {
        let epoch = jiff::civil::Date::new(1970, 1, 1).unwrap();
        let days = date
            .since(epoch)
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?
            .get_days();
        if days < 0 || days > u16::MAX as i32 {
            return Err(KlickhouseError::DeserializeError(
                "Date out of range".to_string(),
            ));
        }
        Ok(Date(days as u16))
    }
}

#[cfg(feature = "jiff")]
impl ToSql for jiff::civil::Date {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        let date: Date = self.try_into()?;
        Ok(Value::Date(date))
    }
}

#[cfg(feature = "jiff")]
impl FromSql for jiff::civil::Date {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::Date) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::Date(x) => Ok(x.into()),
            _ => unimplemented!(),
        }
    }
}

/// Wrapper type for Clickhouse `DateTime` type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DateTime(pub Tz, pub u32);

#[cfg(all(feature = "serde", feature = "chrono"))]
impl serde::Serialize for DateTime {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let date: chrono::DateTime<Tz> = (*self)
            .try_into()
            .map_err(|e: TryFromIntError| serde::ser::Error::custom(e.to_string()))?;
        date.to_rfc3339().serialize(serializer)
    }
}

#[cfg(all(feature = "serde", feature = "chrono"))]
impl<'de> serde::Deserialize<'de> for DateTime {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw: String = String::deserialize(deserializer)?;
        let date: chrono::DateTime<FixedOffset> =
            chrono::DateTime::<FixedOffset>::parse_from_rfc3339(&raw)
                .map_err(|e: ParseError| serde::de::Error::custom(e.to_string()))?;

        date.try_into()
            .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl serde::Serialize for DateTime {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let ts = jiff::Timestamp::from_second(self.1 as i64)
            .map_err(|e| serde::ser::Error::custom(e.to_string()))?;
        let s = if let Ok(tz) = jiff::tz::TimeZone::get(self.0.name()) {
            ts.to_zoned_datetime(tz).to_string()
        } else {
            ts.to_string()
        };
        s.serialize(serializer)
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl<'de> serde::Deserialize<'de> for DateTime {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw: String = String::deserialize(deserializer)?;
        if let Ok(zoned) = raw.parse::<jiff::ZonedDateTime>() {
            let tz = zoned
                .time_zone()
                .iana_name()
                .unwrap_or("UTC")
                .parse()
                .map_err(|e| serde::de::Error::custom(format!("{e}")))?;
            let seconds: u32 = zoned
                .timestamp()
                .as_second()
                .try_into()
                .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))?;
            return Ok(DateTime(tz, seconds));
        }
        let ts: jiff::Timestamp = raw
            .parse()
            .map_err(|e: jiff::Error| serde::de::Error::custom(e.to_string()))?;
        let seconds: u32 = ts
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))?;
        Ok(DateTime(UTC, seconds))
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), not(feature = "jiff")))]
impl serde::Serialize for DateTime {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let days = self.1 / 86400;
        let rem = self.1 % 86400;
        let (year, month, day) = days_to_ymd(days);
        let hour = rem / 3600;
        let minute = (rem % 3600) / 60;
        let sec = rem % 60;
        let s = format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{sec:02}Z");
        s.serialize(serializer)
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), not(feature = "jiff")))]
impl<'de> serde::Deserialize<'de> for DateTime {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw: String = String::deserialize(deserializer)?;
        let parts: Vec<&str> = raw.trim_end_matches('Z').split('T').collect();
        if parts.len() != 2 {
            return Err(serde::de::Error::custom("Invalid ISO 8601 datetime"));
        }
        let date_parts: Vec<&str> = parts[0].split('-').collect();
        let time_parts: Vec<&str> = parts[1].split(':').collect();
        if date_parts.len() != 3 || time_parts.len() != 3 {
            return Err(serde::de::Error::custom("Invalid ISO 8601 datetime"));
        }
        let y: i32 = date_parts[0].parse().map_err(serde::de::Error::custom)?;
        let m: u32 = date_parts[1].parse().map_err(serde::de::Error::custom)?;
        let d: u32 = date_parts[2].parse().map_err(serde::de::Error::custom)?;
        let hour: u32 = time_parts[0].parse().map_err(serde::de::Error::custom)?;
        let min: u32 = time_parts[1].parse().map_err(serde::de::Error::custom)?;
        let sec: u32 = time_parts[2].parse().map_err(serde::de::Error::custom)?;
        let days = ymd_to_days(y, m, d)
            .ok_or_else(|| serde::de::Error::custom("Invalid date"))?;
        let total_seconds =
            days as u64 * 86400 + hour as u64 * 3600 + min as u64 * 60 + sec as u64;
        let seconds: u32 = total_seconds
            .try_into()
            .map_err(serde::de::Error::custom)?;
        Ok(DateTime(UTC, seconds))
    }
}

impl ToSql for DateTime {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        Ok(Value::DateTime(self))
    }
}

impl FromSql for DateTime {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::DateTime(_)) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::DateTime(x) => Ok(x),
            _ => unimplemented!(),
        }
    }
}

impl Default for DateTime {
    fn default() -> Self {
        Self(UTC, 0)
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<DateTime> for chrono::DateTime<Tz> {
    type Error = TryFromIntError;

    fn try_from(date: DateTime) -> Result<Self, TryFromIntError> {
        Ok(date.0.timestamp_opt(date.1.into(), 0).unwrap())
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<DateTime> for chrono::DateTime<FixedOffset> {
    type Error = TryFromIntError;

    fn try_from(date: DateTime) -> Result<Self, TryFromIntError> {
        Ok(date
            .0
            .timestamp_opt(date.1.into(), 0)
            .unwrap()
            .fixed_offset())
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<DateTime> for chrono::DateTime<Utc> {
    type Error = TryFromIntError;

    fn try_from(date: DateTime) -> Result<Self, TryFromIntError> {
        Ok(date
            .0
            .timestamp_opt(date.1.into(), 0)
            .unwrap()
            .with_timezone(&Utc))
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<chrono::DateTime<Tz>> for DateTime {
    type Error = TryFromIntError;

    fn try_from(other: chrono::DateTime<Tz>) -> Result<Self, TryFromIntError> {
        Ok(Self(other.timezone(), other.timestamp().try_into()?))
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<chrono::DateTime<FixedOffset>> for DateTime {
    type Error = TryFromIntError;

    fn try_from(other: chrono::DateTime<FixedOffset>) -> Result<Self, TryFromIntError> {
        UTC.from_utc_datetime(&other.naive_utc()).try_into()
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<chrono::DateTime<Utc>> for DateTime {
    type Error = TryFromIntError;

    fn try_from(other: chrono::DateTime<chrono::Utc>) -> Result<Self, TryFromIntError> {
        Ok(Self(UTC, other.timestamp().try_into()?))
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<DateTime> for jiff::Timestamp {
    type Error = jiff::Error;

    fn try_from(date: DateTime) -> std::result::Result<Self, Self::Error> {
        jiff::Timestamp::from_second(date.1 as i64)
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<DateTime> for jiff::ZonedDateTime {
    type Error = KlickhouseError;

    fn try_from(date: DateTime) -> Result<Self> {
        let ts = jiff::Timestamp::from_second(date.1 as i64)
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        let tz = jiff::tz::TimeZone::get(date.0.name())
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        Ok(ts.to_zoned_datetime(tz))
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<DateTime> for jiff::civil::DateTime {
    type Error = KlickhouseError;

    fn try_from(date: DateTime) -> Result<Self> {
        let zoned: jiff::ZonedDateTime = date.try_into()?;
        Ok(zoned.datetime())
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<jiff::Timestamp> for DateTime {
    type Error = TryFromIntError;

    fn try_from(ts: jiff::Timestamp) -> std::result::Result<Self, Self::Error> {
        let seconds: u32 = ts.as_second().try_into()?;
        Ok(Self(UTC, seconds))
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<jiff::ZonedDateTime> for DateTime {
    type Error = KlickhouseError;

    fn try_from(zoned: jiff::ZonedDateTime) -> Result<Self> {
        let tz = if let Some(iana) = zoned.time_zone().iana_name() {
            iana.parse::<Tz>()
                .map_err(|e| KlickhouseError::DeserializeError(format!("{e}")))?
        } else {
            UTC
        };
        let seconds: u32 = zoned
            .timestamp()
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| KlickhouseError::DeserializeError(e.to_string()))?;
        Ok(Self(tz, seconds))
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<jiff::civil::DateTime> for DateTime {
    type Error = KlickhouseError;

    fn try_from(dt: jiff::civil::DateTime) -> Result<Self> {
        let zoned = dt
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        let seconds: u32 = zoned
            .timestamp()
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| KlickhouseError::DeserializeError(e.to_string()))?;
        Ok(Self(UTC, seconds))
    }
}

/// Wrapper type for Clickhouse `DateTime64` type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DateTime64<const PRECISION: usize>(pub Tz, pub u64);

/// Wrapper type for Clickhouse `DateTime64` type with dynamic precision.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DynDateTime64(pub Tz, pub u64, pub usize);

impl<const PRECISION: usize> From<DateTime64<PRECISION>> for DynDateTime64 {
    fn from(value: DateTime64<PRECISION>) -> Self {
        Self(value.0, value.1, PRECISION)
    }
}

#[cfg(all(feature = "serde", feature = "chrono"))]
impl serde::Serialize for DynDateTime64 {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let date: chrono::DateTime<Tz> = (*self)
            .try_into()
            .map_err(|e: TryFromIntError| serde::ser::Error::custom(e.to_string()))?;
        date.to_rfc3339().serialize(serializer)
    }
}

#[cfg(all(feature = "serde", feature = "chrono"))]
impl<'de> serde::Deserialize<'de> for DynDateTime64 {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw: String = String::deserialize(deserializer)?;
        let date: chrono::DateTime<Utc> = Utc.from_utc_datetime(
            &chrono::DateTime::<FixedOffset>::parse_from_rfc3339(&raw)
                .map_err(|e: ParseError| serde::de::Error::custom(e.to_string()))?
                .naive_utc(),
        );

        DynDateTime64::try_from_utc(date, 6)
            .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))
    }
}

#[cfg(all(feature = "serde", feature = "chrono"))]
impl<const PRECISION: usize> serde::Serialize for DateTime64<PRECISION> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let date: chrono::DateTime<Tz> = (*self)
            .try_into()
            .map_err(|e: TryFromIntError| serde::ser::Error::custom(e.to_string()))?;
        date.to_rfc3339().serialize(serializer)
    }
}

#[cfg(all(feature = "serde", feature = "chrono"))]
impl<'de, const PRECISION: usize> serde::Deserialize<'de> for DateTime64<PRECISION> {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw: String = String::deserialize(deserializer)?;
        let date: chrono::DateTime<Utc> = Utc.from_utc_datetime(
            &chrono::DateTime::<FixedOffset>::parse_from_rfc3339(&raw)
                .map_err(|e: ParseError| serde::de::Error::custom(e.to_string()))?
                .naive_utc(),
        );

        date.try_into()
            .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl serde::Serialize for DynDateTime64 {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let seconds = (self.1 / 10u64.pow(self.2 as u32)) as i64;
        let sub = (self.1 % 10u64.pow(self.2 as u32)) * 10u64.pow(9 - self.2 as u32);
        let ts = jiff::Timestamp::new(seconds, sub as i32)
            .map_err(|e| serde::ser::Error::custom(e.to_string()))?;
        let s = if let Ok(tz) = jiff::tz::TimeZone::get(self.0.name()) {
            ts.to_zoned_datetime(tz).to_string()
        } else {
            ts.to_string()
        };
        s.serialize(serializer)
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl<'de> serde::Deserialize<'de> for DynDateTime64 {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw: String = String::deserialize(deserializer)?;
        if let Ok(zoned) = raw.parse::<jiff::ZonedDateTime>() {
            let tz = zoned
                .time_zone()
                .iana_name()
                .unwrap_or("UTC")
                .parse()
                .map_err(|e| serde::de::Error::custom(format!("{e}")))?;
            let seconds: u64 = zoned
                .timestamp()
                .as_second()
                .try_into()
                .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))?;
            let nanos: u64 = zoned.timestamp().subsec_nanosecond() as u64;
            let total = seconds * 10u64.pow(6) + nanos / 10u64.pow(3);
            return Ok(DynDateTime64(tz, total, 6));
        }
        let ts: jiff::Timestamp = raw
            .parse()
            .map_err(|e: jiff::Error| serde::de::Error::custom(e.to_string()))?;
        let seconds: u64 = ts
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))?;
        let nanos: u64 = ts.subsec_nanosecond() as u64;
        let total = seconds * 10u64.pow(6) + nanos / 10u64.pow(3);
        Ok(DynDateTime64(UTC, total, 6))
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl<const PRECISION: usize> serde::Serialize for DateTime64<PRECISION> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let seconds = (self.1 / 10u64.pow(PRECISION as u32)) as i64;
        let sub = (self.1 % 10u64.pow(PRECISION as u32)) * 10u64.pow(9 - PRECISION as u32);
        let ts = jiff::Timestamp::new(seconds, sub as i32)
            .map_err(|e| serde::ser::Error::custom(e.to_string()))?;
        let s = if let Ok(tz) = jiff::tz::TimeZone::get(self.0.name()) {
            ts.to_zoned_datetime(tz).to_string()
        } else {
            ts.to_string()
        };
        s.serialize(serializer)
    }
}

#[cfg(all(feature = "serde", not(feature = "chrono"), feature = "jiff"))]
impl<'de, const PRECISION: usize> serde::Deserialize<'de> for DateTime64<PRECISION> {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw: String = String::deserialize(deserializer)?;
        if let Ok(zoned) = raw.parse::<jiff::ZonedDateTime>() {
            let tz = zoned
                .time_zone()
                .iana_name()
                .unwrap_or("UTC")
                .parse()
                .map_err(|e| serde::de::Error::custom(format!("{e}")))?;
            let seconds: u64 = zoned
                .timestamp()
                .as_second()
                .try_into()
                .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))?;
            let nanos: u64 = zoned.timestamp().subsec_nanosecond() as u64;
            let total = seconds * 10u64.pow(PRECISION as u32)
                + nanos / 10u64.pow(9 - PRECISION as u32);
            return Ok(DateTime64(tz, total));
        }
        let ts: jiff::Timestamp = raw
            .parse()
            .map_err(|e: jiff::Error| serde::de::Error::custom(e.to_string()))?;
        let seconds: u64 = ts
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| serde::de::Error::custom(e.to_string()))?;
        let nanos: u64 = ts.subsec_nanosecond() as u64;
        let total =
            seconds * 10u64.pow(PRECISION as u32) + nanos / 10u64.pow(9 - PRECISION as u32);
        Ok(DateTime64(UTC, total))
    }
}

impl<const PRECISION: usize> ToSql for DateTime64<PRECISION> {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        Ok(Value::DateTime64(self.into()))
    }
}

impl<const PRECISION: usize> FromSql for DateTime64<PRECISION> {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::DateTime64(x, _) if *x == PRECISION) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::DateTime64(datetime) => Ok(Self(datetime.0, datetime.1)),
            _ => unimplemented!(),
        }
    }
}

impl<const PRECISION: usize> Default for DateTime64<PRECISION> {
    fn default() -> Self {
        Self(UTC, 0)
    }
}

#[cfg(feature = "chrono")]
impl ToSql for chrono::DateTime<Utc> {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        Ok(Value::DateTime64(DynDateTime64(
            UTC,
            self.timestamp_micros().try_into().map_err(|e| {
                KlickhouseError::DeserializeError(format!("failed to convert DateTime64: {e:?}"))
            })?,
            6,
        )))
    }
}

#[cfg(feature = "chrono")]
impl FromSql for chrono::DateTime<Utc> {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::DateTime64(_, _) | Type::DateTime(_)) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::DateTime64(datetime) => {
                let seconds = datetime.1 / 10u64.pow(datetime.2 as u32);
                let units = datetime.1 % 10u64.pow(datetime.2 as u32);
                let units_ns = units * 10u64.pow(9 - datetime.2 as u32);
                let (seconds, units_ns): (i64, u32) = seconds
                    .try_into()
                    .and_then(|k| Ok((k, units_ns.try_into()?)))
                    .map_err(|e| {
                        KlickhouseError::DeserializeError(format!(
                            "failed to convert DateTime: {e:?}"
                        ))
                    })?;
                Ok(datetime
                    .0
                    .timestamp_opt(seconds, units_ns)
                    .unwrap()
                    .with_timezone(&Utc))
            }
            Value::DateTime(date) => Ok(date.try_into().map_err(|e| {
                KlickhouseError::DeserializeError(format!("failed to convert DateTime: {e:?}"))
            })?),
            _ => unimplemented!(),
        }
    }
}

#[cfg(feature = "chrono")]
impl<const PRECISION: usize> TryFrom<DateTime64<PRECISION>> for chrono::DateTime<Utc> {
    type Error = TryFromIntError;

    fn try_from(date: DateTime64<PRECISION>) -> Result<Self, TryFromIntError> {
        let seconds = date.1 / 10u64.pow(PRECISION as u32);
        let units = date.1 % 10u64.pow(PRECISION as u32);
        let units_ns = units * 10u64.pow(9 - PRECISION as u32);
        Ok(date
            .0
            .timestamp_opt(seconds.try_into()?, units_ns.try_into()?)
            .unwrap()
            .with_timezone(&Utc))
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<DynDateTime64> for chrono::DateTime<Utc> {
    type Error = TryFromIntError;

    fn try_from(date: DynDateTime64) -> Result<Self, TryFromIntError> {
        let seconds = date.1 / 10u64.pow(date.2 as u32);
        let units = date.1 % 10u64.pow(date.2 as u32);
        let units_ns = units * 10u64.pow(9 - date.2 as u32);
        Ok(date
            .0
            .timestamp_opt(seconds.try_into()?, units_ns.try_into()?)
            .unwrap()
            .with_timezone(&Utc))
    }
}

#[cfg(feature = "chrono")]
impl ToSql for chrono::DateTime<Tz> {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        Ok(Value::DateTime64(DynDateTime64(
            self.timezone(),
            self.timestamp_micros().try_into().map_err(|e| {
                KlickhouseError::DeserializeError(format!("failed to convert DateTime64: {e:?}"))
            })?,
            6,
        )))
    }
}

#[cfg(feature = "chrono")]
impl FromSql for chrono::DateTime<Tz> {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::DateTime64(_, _) | Type::DateTime(_)) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::DateTime64(datetime) => {
                let seconds = datetime.1 / 10u64.pow(datetime.2 as u32);
                let units = datetime.1 % 10u64.pow(datetime.2 as u32);
                let units_ns = units * 10u64.pow(9 - datetime.2 as u32);
                let (seconds, units_ns): (i64, u32) = seconds
                    .try_into()
                    .and_then(|k| Ok((k, units_ns.try_into()?)))
                    .map_err(|e| {
                        KlickhouseError::DeserializeError(format!(
                            "failed to convert DateTime: {e:?}"
                        ))
                    })?;
                Ok(datetime.0.timestamp_opt(seconds, units_ns).unwrap())
            }
            Value::DateTime(date) => Ok(date.try_into().map_err(|e| {
                KlickhouseError::DeserializeError(format!("failed to convert DateTime: {e:?}"))
            })?),
            _ => unimplemented!(),
        }
    }
}

#[cfg(feature = "chrono")]
impl<const PRECISION: usize> TryFrom<chrono::DateTime<Utc>> for DateTime64<PRECISION> {
    type Error = TryFromIntError;

    fn try_from(other: chrono::DateTime<Utc>) -> Result<Self, TryFromIntError> {
        let seconds: u64 = other.timestamp().try_into()?;
        let sub_seconds: u64 = other.timestamp_subsec_nanos() as u64;
        let total =
            seconds * 10u64.pow(PRECISION as u32) + sub_seconds / 10u64.pow(9 - PRECISION as u32);
        Ok(Self(UTC, total))
    }
}

#[cfg(feature = "chrono")]
impl DynDateTime64 {
    pub fn try_from_utc(
        other: chrono::DateTime<Utc>,
        precision: usize,
    ) -> Result<Self, TryFromIntError> {
        let seconds: u64 = other.timestamp().try_into()?;
        let sub_seconds: u64 = other.timestamp_subsec_nanos() as u64;
        let total =
            seconds * 10u64.pow(precision as u32) + sub_seconds / 10u64.pow(9 - precision as u32);
        Ok(Self(UTC, total, precision))
    }
}

#[cfg(feature = "chrono")]
impl<const PRECISION: usize> TryFrom<DateTime64<PRECISION>> for chrono::DateTime<Tz> {
    type Error = TryFromIntError;

    fn try_from(date: DateTime64<PRECISION>) -> Result<Self, TryFromIntError> {
        let seconds = date.1 / 10u64.pow(PRECISION as u32);
        let units = date.1 % 10u64.pow(PRECISION as u32);
        let units_ns = units * 10u64.pow(9 - PRECISION as u32);
        Ok(date
            .0
            .timestamp_opt(seconds.try_into()?, units_ns.try_into()?)
            .unwrap())
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<DynDateTime64> for chrono::DateTime<Tz> {
    type Error = TryFromIntError;

    fn try_from(date: DynDateTime64) -> Result<Self, TryFromIntError> {
        let seconds = date.1 / 10u64.pow(date.2 as u32);
        let units = date.1 % 10u64.pow(date.2 as u32);
        let units_ns = units * 10u64.pow(9 - date.2 as u32);
        Ok(date
            .0
            .timestamp_opt(seconds.try_into()?, units_ns.try_into()?)
            .unwrap())
    }
}

#[cfg(feature = "chrono")]
impl<const PRECISION: usize> TryFrom<chrono::DateTime<Tz>> for DateTime64<PRECISION> {
    type Error = TryFromIntError;

    fn try_from(other: chrono::DateTime<Tz>) -> Result<Self, TryFromIntError> {
        let seconds: u64 = other.timestamp().try_into()?;
        let sub_seconds: u64 = other.timestamp_subsec_nanos() as u64;
        let total =
            seconds * 10u64.pow(PRECISION as u32) + sub_seconds / 10u64.pow(9 - PRECISION as u32);
        Ok(Self(other.timezone(), total))
    }
}

#[cfg(feature = "chrono")]
impl DynDateTime64 {
    pub fn try_from_tz(
        other: chrono::DateTime<Tz>,
        precision: usize,
    ) -> Result<Self, TryFromIntError> {
        let seconds: u64 = other.timestamp().try_into()?;
        let sub_seconds: u64 = other.timestamp_subsec_nanos() as u64;
        let total =
            seconds * 10u64.pow(precision as u32) + sub_seconds / 10u64.pow(9 - precision as u32);
        Ok(Self(other.timezone(), total, precision))
    }
}

#[cfg(feature = "chrono")]
impl<const PRECISION: usize> TryFrom<DateTime64<PRECISION>> for chrono::DateTime<FixedOffset> {
    type Error = TryFromIntError;

    fn try_from(date: DateTime64<PRECISION>) -> Result<Self, TryFromIntError> {
        let seconds = date.1 / 10u64.pow(PRECISION as u32);
        let units = date.1 % 10u64.pow(PRECISION as u32);
        let units_ns = units * 10u64.pow(9 - PRECISION as u32);
        Ok(date
            .0
            .timestamp_opt(seconds.try_into()?, units_ns.try_into()?)
            .unwrap()
            .fixed_offset())
    }
}

#[cfg(feature = "chrono")]
impl TryFrom<DynDateTime64> for chrono::DateTime<FixedOffset> {
    type Error = TryFromIntError;

    fn try_from(date: DynDateTime64) -> Result<Self, TryFromIntError> {
        let seconds = date.1 / 10u64.pow(date.2 as u32);
        let units = date.1 % 10u64.pow(date.2 as u32);
        let units_ns = units * 10u64.pow(9 - date.2 as u32);
        Ok(date
            .0
            .timestamp_opt(seconds.try_into()?, units_ns.try_into()?)
            .unwrap()
            .fixed_offset())
    }
}

#[cfg(feature = "jiff")]
impl ToSql for jiff::Timestamp {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        let seconds: u64 = self.as_second().try_into().map_err(|e: TryFromIntError| {
            KlickhouseError::DeserializeError(format!(
                "failed to convert Timestamp to DateTime64: {e:?}"
            ))
        })?;
        let nanos = self.subsec_nanosecond() as u64;
        let micros = seconds * 1_000_000 + nanos / 1000;
        Ok(Value::DateTime64(DynDateTime64(UTC, micros, 6)))
    }
}

#[cfg(feature = "jiff")]
impl FromSql for jiff::Timestamp {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::DateTime64(_, _) | Type::DateTime(_)) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::DateTime64(datetime) => {
                let seconds = datetime.1 / 10u64.pow(datetime.2 as u32);
                let units = datetime.1 % 10u64.pow(datetime.2 as u32);
                let units_ns = units * 10u64.pow(9 - datetime.2 as u32);
                let (seconds, units_ns): (i64, i32) = seconds
                    .try_into()
                    .and_then(|k| Ok((k, units_ns.try_into()?)))
                    .map_err(|e: TryFromIntError| {
                        KlickhouseError::DeserializeError(format!(
                            "failed to convert DateTime64: {e:?}"
                        ))
                    })?;
                jiff::Timestamp::new(seconds, units_ns).map_err(|e| {
                    KlickhouseError::DeserializeError(format!(
                        "failed to convert DateTime64: {e:?}"
                    ))
                })
            }
            Value::DateTime(date) => {
                jiff::Timestamp::from_second(date.1 as i64).map_err(|e| {
                    KlickhouseError::DeserializeError(format!("failed to convert DateTime: {e:?}"))
                })
            }
            _ => unimplemented!(),
        }
    }
}

#[cfg(feature = "jiff")]
impl ToSql for jiff::ZonedDateTime {
    fn to_sql(self, _type_hint: Option<&Type>) -> Result<Value> {
        let tz = if let Some(iana) = self.time_zone().iana_name() {
            iana.parse::<Tz>()
                .map_err(|e| KlickhouseError::DeserializeError(format!("{e}")))?
        } else {
            UTC
        };
        let seconds: u64 = self
            .timestamp()
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| {
                KlickhouseError::DeserializeError(format!(
                    "failed to convert ZonedDateTime to DateTime64: {e:?}"
                ))
            })?;
        let nanos = self.timestamp().subsec_nanosecond() as u64;
        let micros = seconds * 1_000_000 + nanos / 1000;
        Ok(Value::DateTime64(DynDateTime64(tz, micros, 6)))
    }
}

#[cfg(feature = "jiff")]
impl FromSql for jiff::ZonedDateTime {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        if !matches!(type_, Type::DateTime64(_, _) | Type::DateTime(_)) {
            return Err(unexpected_type(type_));
        }
        match value {
            Value::DateTime64(datetime) => {
                let seconds = datetime.1 / 10u64.pow(datetime.2 as u32);
                let units = datetime.1 % 10u64.pow(datetime.2 as u32);
                let units_ns = units * 10u64.pow(9 - datetime.2 as u32);
                let (seconds, units_ns): (i64, i32) = seconds
                    .try_into()
                    .and_then(|k| Ok((k, units_ns.try_into()?)))
                    .map_err(|e: TryFromIntError| {
                        KlickhouseError::DeserializeError(format!(
                            "failed to convert DateTime64: {e:?}"
                        ))
                    })?;
                let ts = jiff::Timestamp::new(seconds, units_ns).map_err(|e| {
                    KlickhouseError::DeserializeError(format!(
                        "failed to convert DateTime64: {e:?}"
                    ))
                })?;
                let tz = jiff::tz::TimeZone::get(datetime.0.name()).map_err(|e| {
                    KlickhouseError::DeserializeError(format!("failed to get TimeZone: {e:?}"))
                })?;
                Ok(ts.to_zoned_datetime(tz))
            }
            Value::DateTime(date) => {
                let ts = jiff::Timestamp::from_second(date.1 as i64).map_err(|e| {
                    KlickhouseError::DeserializeError(format!("failed to convert DateTime: {e:?}"))
                })?;
                let tz = jiff::tz::TimeZone::get(date.0.name()).map_err(|e| {
                    KlickhouseError::DeserializeError(format!("failed to get TimeZone: {e:?}"))
                })?;
                Ok(ts.to_zoned_datetime(tz))
            }
            _ => unimplemented!(),
        }
    }
}

#[cfg(feature = "jiff")]
impl ToSql for jiff::civil::DateTime {
    fn to_sql(self, type_hint: Option<&Type>) -> Result<Value> {
        let zoned = self
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        zoned.to_sql(type_hint)
    }
}

#[cfg(feature = "jiff")]
impl FromSql for jiff::civil::DateTime {
    fn from_sql(type_: &Type, value: Value) -> Result<Self> {
        let zoned = jiff::ZonedDateTime::from_sql(type_, value)?;
        Ok(zoned.datetime())
    }
}

#[cfg(feature = "jiff")]
impl<const PRECISION: usize> TryFrom<DateTime64<PRECISION>> for jiff::Timestamp {
    type Error = KlickhouseError;

    fn try_from(date: DateTime64<PRECISION>) -> Result<Self> {
        let seconds = (date.1 / 10u64.pow(PRECISION as u32)) as i64;
        let units = date.1 % 10u64.pow(PRECISION as u32);
        let units_ns = (units * 10u64.pow(9 - PRECISION as u32)) as i32;
        jiff::Timestamp::new(seconds, units_ns).map_err(|e| {
            KlickhouseError::DeserializeError(format!("failed to convert DateTime64: {e:?}"))
        })
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<DynDateTime64> for jiff::Timestamp {
    type Error = KlickhouseError;

    fn try_from(date: DynDateTime64) -> Result<Self> {
        let seconds = (date.1 / 10u64.pow(date.2 as u32)) as i64;
        let units = date.1 % 10u64.pow(date.2 as u32);
        let units_ns = (units * 10u64.pow(9 - date.2 as u32)) as i32;
        jiff::Timestamp::new(seconds, units_ns).map_err(|e| {
            KlickhouseError::DeserializeError(format!("failed to convert DynDateTime64: {e:?}"))
        })
    }
}

#[cfg(feature = "jiff")]
impl<const PRECISION: usize> TryFrom<DateTime64<PRECISION>> for jiff::ZonedDateTime {
    type Error = KlickhouseError;

    fn try_from(date: DateTime64<PRECISION>) -> Result<Self> {
        let ts: jiff::Timestamp = date.try_into()?;
        let tz = jiff::tz::TimeZone::get(date.0.name())
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        Ok(ts.to_zoned_datetime(tz))
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<DynDateTime64> for jiff::ZonedDateTime {
    type Error = KlickhouseError;

    fn try_from(date: DynDateTime64) -> Result<Self> {
        let ts: jiff::Timestamp = date.try_into()?;
        let tz = jiff::tz::TimeZone::get(date.0.name())
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        Ok(ts.to_zoned_datetime(tz))
    }
}

#[cfg(feature = "jiff")]
impl<const PRECISION: usize> TryFrom<DateTime64<PRECISION>> for jiff::civil::DateTime {
    type Error = KlickhouseError;

    fn try_from(date: DateTime64<PRECISION>) -> Result<Self> {
        let zoned: jiff::ZonedDateTime = date.try_into()?;
        Ok(zoned.datetime())
    }
}

#[cfg(feature = "jiff")]
impl TryFrom<DynDateTime64> for jiff::civil::DateTime {
    type Error = KlickhouseError;

    fn try_from(date: DynDateTime64) -> Result<Self> {
        let zoned: jiff::ZonedDateTime = date.try_into()?;
        Ok(zoned.datetime())
    }
}

#[cfg(feature = "jiff")]
impl<const PRECISION: usize> TryFrom<jiff::Timestamp> for DateTime64<PRECISION> {
    type Error = TryFromIntError;

    fn try_from(ts: jiff::Timestamp) -> std::result::Result<Self, Self::Error> {
        let seconds: u64 = ts.as_second().try_into()?;
        let sub_seconds: u64 = ts.subsec_nanosecond() as u64;
        let total =
            seconds * 10u64.pow(PRECISION as u32) + sub_seconds / 10u64.pow(9 - PRECISION as u32);
        Ok(Self(UTC, total))
    }
}

#[cfg(feature = "jiff")]
impl<const PRECISION: usize> TryFrom<jiff::ZonedDateTime> for DateTime64<PRECISION> {
    type Error = KlickhouseError;

    fn try_from(zoned: jiff::ZonedDateTime) -> Result<Self> {
        let tz = if let Some(iana) = zoned.time_zone().iana_name() {
            iana.parse::<Tz>()
                .map_err(|e| KlickhouseError::DeserializeError(format!("{e}")))?
        } else {
            UTC
        };
        let seconds: u64 = zoned
            .timestamp()
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| KlickhouseError::DeserializeError(e.to_string()))?;
        let sub_seconds: u64 = zoned.timestamp().subsec_nanosecond() as u64;
        let total =
            seconds * 10u64.pow(PRECISION as u32) + sub_seconds / 10u64.pow(9 - PRECISION as u32);
        Ok(Self(tz, total))
    }
}

#[cfg(feature = "jiff")]
impl<const PRECISION: usize> TryFrom<jiff::civil::DateTime> for DateTime64<PRECISION> {
    type Error = KlickhouseError;

    fn try_from(dt: jiff::civil::DateTime) -> Result<Self> {
        let zoned = dt
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        zoned.try_into()
    }
}

#[cfg(feature = "jiff")]
impl DynDateTime64 {
    pub fn try_from_timestamp(
        ts: jiff::Timestamp,
        precision: usize,
    ) -> std::result::Result<Self, TryFromIntError> {
        let seconds: u64 = ts.as_second().try_into()?;
        let sub_seconds: u64 = ts.subsec_nanosecond() as u64;
        let total =
            seconds * 10u64.pow(precision as u32) + sub_seconds / 10u64.pow(9 - precision as u32);
        Ok(Self(UTC, total, precision))
    }

    pub fn try_from_zoned(zoned: jiff::ZonedDateTime, precision: usize) -> Result<Self> {
        let tz = if let Some(iana) = zoned.time_zone().iana_name() {
            iana.parse::<Tz>()
                .map_err(|e| KlickhouseError::DeserializeError(format!("{e}")))?
        } else {
            UTC
        };
        let seconds: u64 = zoned
            .timestamp()
            .as_second()
            .try_into()
            .map_err(|e: TryFromIntError| KlickhouseError::DeserializeError(e.to_string()))?;
        let sub_seconds: u64 = zoned.timestamp().subsec_nanosecond() as u64;
        let total =
            seconds * 10u64.pow(precision as u32) + sub_seconds / 10u64.pow(9 - precision as u32);
        Ok(Self(tz, total, precision))
    }

    pub fn try_from_civil_datetime(dt: jiff::civil::DateTime, precision: usize) -> Result<Self> {
        let zoned = dt
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .map_err(|e| KlickhouseError::DeserializeError(e.to_string()))?;
        Self::try_from_zoned(zoned, precision)
    }
}

#[cfg(all(test, feature = "jiff"))]
mod jiff_tests {
    use super::*;

    #[test]
    fn test_date() {
        for i in 0..30000u16 {
            let date = Date(i);
            let jiff_date: jiff::civil::Date = date.into();
            let new_date = Date::try_from(jiff_date).unwrap();
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime() {
        for i in (0..30000u32).map(|x| x * 10000) {
            let date = DateTime(UTC, i);
            let jiff_ts: jiff::Timestamp = date.try_into().unwrap();
            let new_date = DateTime::try_from(jiff_ts).unwrap();
            assert_eq!(new_date, date);

            let jiff_zoned: jiff::ZonedDateTime = date.try_into().unwrap();
            let new_date = DateTime::try_from(jiff_zoned).unwrap();
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime64() {
        for i in (0..30000u64).map(|x| x * 10000) {
            let date = DateTime64::<6>(UTC, i);
            let jiff_ts: jiff::Timestamp = date.try_into().unwrap();
            let new_date = DateTime64::try_from(jiff_ts).unwrap();
            assert_eq!(new_date, date);

            let jiff_zoned: jiff::ZonedDateTime = date.try_into().unwrap();
            let new_date = DateTime64::try_from(jiff_zoned).unwrap();
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime64_precision() {
        for i in (0..30000u64).map(|x| x * 10000) {
            let date = DateTime64::<6>(UTC, i);
            let date_value = date.to_sql(None).unwrap();
            assert_eq!(date_value, Value::DateTime64(DynDateTime64(UTC, i, 6)));
            let jiff_ts: jiff::Timestamp =
                FromSql::from_sql(&Type::DateTime64(6, UTC), date_value).unwrap();
            let new_date = DateTime64::try_from(jiff_ts).unwrap();
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime64_precision2() {
        for i in (0..300u64).map(|x| x * 1000000) {
            let jiff_time = jiff::Timestamp::new(i as i64, i as i32).unwrap();
            let date = jiff_time.to_sql(None).unwrap();
            let out_time: jiff::Timestamp =
                FromSql::from_sql(&Type::DateTime64(9, UTC), date.clone()).unwrap();
            assert_eq!(jiff_time, out_time);
            let date = match date {
                Value::DateTime64(mut datetime) => {
                    datetime.2 -= 3;
                    datetime.1 /= 1000;
                    Value::DateTime64(datetime)
                }
                _ => unimplemented!(),
            };
            let out_time: jiff::Timestamp =
                FromSql::from_sql(&Type::DateTime64(9, UTC), date.clone()).unwrap();

            assert_eq!(jiff_time, out_time);
        }
    }

    #[test]
    fn test_civil_date() {
        for i in 0..30000u16 {
            let date = Date(i);
            let civil_date: jiff::civil::Date = date.into();
            let new_date = Date::try_from(civil_date).unwrap();
            assert_eq!(new_date, date);

            let val = civil_date.to_sql(None).unwrap();
            assert_eq!(val, Value::Date(date));
            let parsed_civil: jiff::civil::Date =
                FromSql::from_sql(&Type::Date, val).unwrap();
            assert_eq!(parsed_civil, civil_date);
        }
    }

    #[test]
    fn test_civil_datetime() {
        let dt = jiff::civil::date(2024, 6, 15).at(12, 34, 56, 789_000_000);
        let val = dt.to_sql(None).unwrap();
        let parsed_dt: jiff::civil::DateTime =
            FromSql::from_sql(&Type::DateTime64(6, UTC), val).unwrap();
        assert_eq!(parsed_dt, dt);

        let dt_date: DateTime = dt.try_into().unwrap();
        let roundtrip_dt: jiff::civil::DateTime = dt_date.try_into().unwrap();
        assert_eq!(roundtrip_dt, jiff::civil::date(2024, 6, 15).at(12, 34, 56, 0));
    }

    #[test]
    fn test_zoned() {
        let tz = jiff::tz::TimeZone::get("America/New_York").unwrap();
        let dt = jiff::civil::date(2024, 6, 15).at(12, 34, 56, 789_000_000);
        let zoned = dt.to_zoned_datetime(tz).unwrap();

        let val = zoned.clone().to_sql(None).unwrap();
        let parsed_zoned: jiff::ZonedDateTime =
            FromSql::from_sql(&Type::DateTime64(6, "America/New_York".parse::<Tz>().unwrap()), val).unwrap();
        assert_eq!(parsed_zoned.timestamp(), zoned.timestamp());
    }

    #[test]
    fn test_dyn_datetime64_helpers() {
        let ts = jiff::Timestamp::new(1700000000, 123_456_789).unwrap();
        let dyn_dt = DynDateTime64::try_from_timestamp(ts, 6).unwrap();
        assert_eq!(dyn_dt.0, UTC);
        assert_eq!(dyn_dt.1, 1700000000 * 1_000_000 + 123_456);
        assert_eq!(dyn_dt.2, 6);

        let dyn_ts: jiff::Timestamp = dyn_dt.try_into().unwrap();
        assert_eq!(dyn_ts.as_second(), 1700000000);
        assert_eq!(dyn_ts.subsec_nanosecond(), 123_456_000);
    }

    #[test]
    fn test_consistency_with_str() {
        let test_date = "2022-04-22T00:00:00Z";
        let jiff_ts: jiff::Timestamp = test_date.parse().unwrap();
        let date = DateTime(UTC, jiff_ts.as_second() as u32);
        let date_ts: jiff::Timestamp = date.try_into().unwrap();
        assert_eq!(jiff_ts, date_ts);
    }
}

#[cfg(all(test, feature = "chrono"))]
mod chrono_tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    #[allow(deprecated)]
    fn test_date() {
        for i in 0..30000u16 {
            let date = Date(i);
            let chrono_date: chrono::Date<Utc> = date.into();
            let new_date = Date::from(chrono_date);
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_naivedate() {
        for i in 0..30000u16 {
            let date = Date(i);
            let chrono_date: NaiveDate = date.into();
            let new_date = Date::from(chrono_date);
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime() {
        for i in (0..30000u32).map(|x| x * 10000) {
            let date = DateTime(UTC, i);
            let chrono_date: chrono::DateTime<Tz> = date.try_into().unwrap();
            let new_date = DateTime::try_from(chrono_date).unwrap();
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime64() {
        for i in (0..30000u64).map(|x| x * 10000) {
            let date = DateTime64::<6>(UTC, i);
            let chrono_date: chrono::DateTime<Tz> = date.try_into().unwrap();
            let new_date = DateTime64::try_from(chrono_date).unwrap();
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime64_precision() {
        for i in (0..30000u64).map(|x| x * 10000) {
            let date = DateTime64::<6>(UTC, i);
            let date_value = date.to_sql(None).unwrap();
            assert_eq!(date_value, Value::DateTime64(DynDateTime64(UTC, i, 6)));
            let chrono_date: chrono::DateTime<Utc> =
                FromSql::from_sql(&Type::DateTime64(6, UTC), date_value).unwrap();
            let new_date = DateTime64::try_from(chrono_date).unwrap();
            assert_eq!(new_date, date);
        }
    }

    #[test]
    fn test_datetime64_precision2() {
        for i in (0..300u64).map(|x| x * 1000000) {
            let chrono_time = Utc.timestamp_opt(i as i64, i as u32).unwrap();
            let date = chrono_time.to_sql(None).unwrap();
            let out_time: chrono::DateTime<Utc> =
                FromSql::from_sql(&Type::DateTime64(9, UTC), date.clone()).unwrap();
            assert_eq!(chrono_time, out_time);
            let date = match date {
                Value::DateTime64(mut datetime) => {
                    datetime.2 -= 3;
                    datetime.1 /= 1000;
                    Value::DateTime64(datetime)
                }
                _ => unimplemented!(),
            };
            let out_time: chrono::DateTime<Utc> =
                FromSql::from_sql(&Type::DateTime64(9, UTC), date.clone()).unwrap();

            assert_eq!(chrono_time, out_time);
        }
    }

    #[test]
    #[allow(deprecated)]
    fn test_consistency_with_convert_for_str() {
        let test_date = "2022-04-22 00:00:00";

        let dt = chrono::NaiveDateTime::parse_from_str(test_date, "%Y-%m-%d %H:%M:%S").unwrap();

        let chrono_date =
            chrono::DateTime::<Tz>::from_utc(dt, UTC.offset_from_utc_datetime(&dt));

        let date = DateTime(UTC, dt.timestamp() as u32);

        let new_chrono_date: chrono::DateTime<Tz> = date.try_into().unwrap();

        assert_eq!(new_chrono_date, chrono_date);
    }
}
