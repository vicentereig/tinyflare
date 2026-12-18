use std::fmt::Write;

use anyhow::{Context, Result, bail, ensure};
use chrono::{
    DateTime, Datelike, Months, NaiveDate, NaiveDateTime, SecondsFormat, TimeDelta, Timelike, Utc,
};
use serde_json::Value;

use super::scalar::{integer, string};

pub(super) fn format(t: DateTime<Utc>) -> Value {
    t.to_rfc3339_opts(SecondsFormat::AutoSi, true).into()
}

fn parse(s: &str, fmt: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_str(s, fmt)
        .ok()
        .map(|t| t.to_utc())
        .or_else(|| {
            NaiveDateTime::parse_from_str(s, fmt)
                .ok()
                .map(|t| t.and_utc())
        })
        .or_else(|| {
            Some(
                NaiveDate::parse_from_str(s, fmt)
                    .ok()?
                    .and_hms_opt(0, 0, 0)?
                    .and_utc(),
            )
        })
}

pub(super) fn timestamp(value: &Value) -> Result<DateTime<Utc>> {
    if let Some(seconds) = value.as_i64() {
        return DateTime::from_timestamp(seconds, 0).context("invalid epoch");
    }
    let s = string(value)?;
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.to_utc())
        .or_else(|| parse(s, "%Y-%m-%dT%H:%M:%S%.f"))
        .or_else(|| parse(s, "%Y-%m-%d %H:%M:%S%.f"))
        .or_else(|| parse(s, "%Y-%m-%d"))
        .context("invalid timestamp")
}

fn convert(name: &str, args: &[Value]) -> Result<DateTime<Utc>> {
    let v = &args[0];
    if let Some(n) = v.as_i64() {
        return match name {
            "to_timestamp_millis" => DateTime::from_timestamp_millis(n),
            "to_timestamp_micros" => DateTime::from_timestamp_micros(n),
            "to_timestamp_nanos" | "from_unixtime" => Some(DateTime::from_timestamp_nanos(n)),
            _ => DateTime::from_timestamp(n, 0),
        }
        .context("epoch out of range");
    }
    if name == "to_timestamp" && v.is_f64() {
        let seconds = v.as_f64().context("expected seconds")?;
        return DateTime::from_timestamp(
            seconds.floor() as i64,
            ((seconds - seconds.floor()) * 1e9) as u32,
        )
        .context("epoch out of range");
    }
    if args.len() == 1 {
        return timestamp(v);
    }
    let s = string(v)?;
    for fmt in &args[1..] {
        if let Some(t) = parse(s, string(fmt)?) {
            return Ok(t);
        }
    }
    bail!("timestamp does not match formats")
}

fn part(unit: &str, t: DateTime<Utc>) -> Result<Value> {
    Ok(match unit {
        "year" => t.year().into(),
        "quarter" => t.quarter().into(),
        "month" => t.month().into(),
        "week" => t.iso_week().week().into(),
        "day" => t.day().into(),
        "hour" => t.hour().into(),
        "minute" => t.minute().into(),
        "second" => t.second().into(),
        "millisecond" => t.timestamp_subsec_millis().into(),
        "microsecond" => t.timestamp_subsec_micros().into(),
        "nanosecond" => t.timestamp_subsec_nanos().into(),
        "dow" => t.weekday().num_days_from_sunday().into(),
        "doy" => t.ordinal().into(),
        "epoch" => t.timestamp().into(),
        _ => bail!("unsupported date part {unit}"),
    })
}

fn trunc(unit: &str, t: DateTime<Utc>) -> Result<Value> {
    let mut d = t.date_naive();
    let (h, m, s) = (t.hour(), t.minute(), t.second());
    let clock = match unit {
        "year" => {
            d = d.with_ordinal(1).context("invalid year")?;
            (0, 0, 0)
        }
        "quarter" => {
            d = d
                .with_day(1)
                .and_then(|d| d.with_month0((d.month0() / 3) * 3))
                .context("invalid quarter")?;
            (0, 0, 0)
        }
        "month" => {
            d = d.with_day(1).context("invalid month")?;
            (0, 0, 0)
        }
        "week" => {
            d = d
                .checked_sub_signed(TimeDelta::days(d.weekday().num_days_from_monday().into()))
                .context("invalid week")?;
            (0, 0, 0)
        }
        "day" => (0, 0, 0),
        "hour" => (h, 0, 0),
        "minute" => (h, m, 0),
        "second" => (h, m, s),
        _ => bail!("unsupported date precision {unit}"),
    };
    Ok(format(
        d.and_hms_opt(clock.0, clock.1, clock.2)
            .context("invalid time")?
            .and_utc(),
    ))
}

fn bin(args: &[Value]) -> Result<Value> {
    let mut words = string(&args[0])?.split_whitespace();
    let n = words.next().context("missing interval")?.parse::<i64>()?;
    let unit = words
        .next()
        .context("missing interval unit")?
        .to_lowercase();
    ensure!(
        n > 0 && words.next().is_none(),
        "expected a positive, single-unit interval"
    );
    let origin = args
        .get(2)
        .map(timestamp)
        .transpose()?
        .unwrap_or(DateTime::UNIX_EPOCH);
    let at = timestamp(&args[1])?;
    let unit = if unit == "centuries" {
        "century"
    } else {
        unit.strip_suffix('s').unwrap_or(&unit)
    };
    // For calendar intervals compute boundaries from the original anchor.
    // Repeated monthly addition would drift when the origin is a month end.
    if matches!(unit, "month" | "year" | "century") {
        let factor = match unit {
            "month" => 1,
            "year" => 12,
            _ => 1200,
        };
        let width = n.checked_mul(factor).context("interval overflow")?;
        let distance = i64::from(at.year() - origin.year()) * 12 + i64::from(at.month())
            - i64::from(origin.month());
        let boundary = |offset: i64| -> Result<DateTime<Utc>> {
            let months = Months::new(offset.unsigned_abs().try_into()?);
            if offset < 0 {
                origin.checked_sub_months(months)
            } else {
                origin.checked_add_months(months)
            }
            .context("date overflow")
        };
        let offset = distance
            .div_euclid(width)
            .checked_mul(width)
            .context("date overflow")?;
        let start = boundary(offset)?;
        return Ok(format(if start > at {
            boundary(offset.checked_sub(width).context("date overflow")?)?
        } else {
            start
        }));
    }
    let scale: i128 = match unit {
        "nanosecond" => 1,
        "microsecond" => 1000,
        "millisecond" => 1_000_000,
        "second" => 1_000_000_000,
        "minute" => 60_000_000_000,
        "hour" => 3_600_000_000_000,
        "day" => 86_400_000_000_000,
        "week" => 604_800_000_000_000,
        _ => bail!("unsupported interval unit"),
    };
    let width = i128::from(n) * scale;
    let nanos = |t: DateTime<Utc>| {
        i128::from(t.timestamp()) * 1_000_000_000 + i128::from(t.timestamp_subsec_nanos())
    };
    let start = nanos(at) - (nanos(at) - nanos(origin)).rem_euclid(width);
    Ok(format(
        DateTime::from_timestamp(
            start.div_euclid(1_000_000_000).try_into()?,
            start.rem_euclid(1_000_000_000) as u32,
        )
        .context("date overflow")?,
    ))
}

pub(super) fn apply(name: &str, args: &[Value]) -> Result<Value> {
    match name {
        "date_part" | "datepart" => part(
            &string(&args[0])?.to_ascii_lowercase(),
            timestamp(&args[1])?,
        ),
        "date_trunc" | "datetrunc" => trunc(
            &string(&args[0])?.to_ascii_lowercase(),
            timestamp(&args[1])?,
        ),
        "make_date" => Ok(NaiveDate::from_ymd_opt(
            integer(&args[0])?.try_into()?,
            integer(&args[1])?.try_into()?,
            integer(&args[2])?.try_into()?,
        )
        .context("invalid date")?
        .to_string()
        .into()),
        "date_bin" => bin(args),
        "to_char" | "date_format" => {
            let mut out = String::new();
            write!(
                &mut out,
                "{}",
                timestamp(&args[0])?.format(string(&args[1])?)
            )
            .context("invalid date format")?;
            Ok(out.into())
        }
        _ => {
            let time = convert(name, args)?;
            let t = match name {
                "to_timestamp" | "to_timestamp_nanos" => {
                    ensure!(time.timestamp_nanos_opt().is_some(), "epoch out of range");
                    time
                }
                "to_timestamp_seconds" => time.with_nanosecond(0).context("invalid seconds")?,
                "to_timestamp_millis" => DateTime::from_timestamp_millis(time.timestamp_millis())
                    .context("invalid millis")?,
                "to_timestamp_micros" => DateTime::from_timestamp_micros(time.timestamp_micros())
                    .context("invalid micros")?,
                _ => time,
            };
            Ok(format(t))
        }
    }
}

pub(super) fn date_series(args: &[Value], inclusive: bool, max: usize) -> Result<Value> {
    let start = timestamp(&args[0])?.date_naive();
    let stop = timestamp(&args[1])?.date_naive();
    let mut words = string(&args[2])?.split_whitespace();
    let step = words.next().context("missing interval")?.parse::<u32>()?;
    let unit = words
        .next()
        .context("missing interval unit")?
        .to_ascii_lowercase();
    ensure!(
        step > 0 && words.next().is_none(),
        "expected positive date interval"
    );
    let (months, scale) = match unit.strip_suffix('s').unwrap_or(&unit) {
        "day" => (false, 1),
        "week" => (false, 7),
        "month" => (true, 1),
        "year" => (true, 12),
        _ => bail!("unsupported date interval"),
    };
    let width = step.checked_mul(scale).context("date interval overflow")?;
    let mut current = start;
    let mut values = Vec::new();
    while current < stop || inclusive && current == stop {
        ensure!(values.len() < max, "date range too large");
        values.push(current.to_string().into());
        // Always use the original anchor so a short month does not shift later dates.
        let Some(offset) = width.checked_mul(values.len() as u32) else {
            break;
        };
        let next = if months {
            start.checked_add_months(Months::new(offset))
        } else {
            start.checked_add_days(chrono::Days::new(offset.into()))
        };
        let Some(next) = next else { break };
        current = next;
    }
    Ok(Value::Array(values))
}
