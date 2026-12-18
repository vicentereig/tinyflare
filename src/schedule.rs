use crate::bridge::Dispatch;
use anyhow::{Context, Result, ensure};
use chrono::{Datelike, Days, NaiveDate, Timelike, Utc, Weekday};

// Cloudflare uses Sunday=1. Preserve the submitted spelling for controller.cron.
#[derive(Clone, Debug)]
pub struct Cron(String);

impl std::str::FromStr for Cron {
    type Err = anyhow::Error;
    fn from_str(expr: &str) -> Result<Self> {
        let schedule = Self(expr.to_string());
        // Parsing checks syntax only, including before a test clock is loaded.
        schedule.matches(chrono::DateTime::UNIX_EPOCH)?;
        Ok(schedule)
    }
}

fn last(date: NaiveDate) -> u32 {
    let next = date
        .with_day(1)
        .unwrap()
        .checked_add_months(chrono::Months::new(1))
        .unwrap();
    next.pred_opt().unwrap().day()
}

fn closest(date: NaiveDate, day: u32) -> Option<u32> {
    let d = date.with_day(day)?;
    match d.weekday() {
        Weekday::Sat => Some(if day == 1 { 3 } else { day - 1 }),
        Weekday::Sun => Some(if day == last(d) { day - 2 } else { day + 1 }),
        _ => Some(day),
    }
}

impl Cron {
    pub(crate) fn matches(&self, time: chrono::DateTime<Utc>) -> Result<bool> {
        let fields = self.0.to_ascii_uppercase();
        let fields: Vec<_> = fields.split_whitespace().collect();
        ensure!(fields.len() == 5, "Cron requires five UTC fields");
        let date = time.date_naive();
        let values = [
            time.minute(),
            time.hour(),
            time.day(),
            time.month(),
            time.weekday().number_from_sunday(),
        ];
        let mut matched = true;
        for (i, s) in fields.iter().enumerate() {
            let (lo, hi) = [(0, 59), (0, 23), (1, 31), (1, 12), (1, 7)][i];
            let names: &[&str] = match i {
                3 => &[
                    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV",
                    "DEC",
                ],
                4 => &["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"],
                _ => &[],
            };
            let value = |text: &str| -> Result<u32> {
                if let Some(n) = names.iter().position(|v| *v == text) {
                    return Ok(n as u32 + 1);
                }
                let n = text.parse::<u32>()?;
                ensure!((lo..=hi).contains(&n), "Cron field outside {lo}..{hi}");
                Ok(n)
            };
            let mut found = false;
            for item in s.split(',') {
                let actual = values[i];
                if i == 2 && item == "L" {
                    found |= actual == last(date);
                    continue;
                }
                if i == 2
                    && let Some(n) = item.strip_suffix('W')
                {
                    let day = if n == "L" { last(date) } else { value(n)? };
                    found |= Some(actual) == closest(date, day);
                    continue;
                }
                if i == 4
                    && let Some(n) = item.strip_suffix('L')
                    && !n.is_empty()
                {
                    let weekday = value(n)?;
                    found |= actual == weekday
                        && date
                            .checked_add_days(Days::new(7))
                            .is_none_or(|d| d.month() != date.month());
                    continue;
                }
                if i == 4
                    && let Some((n, ordinal)) = item.split_once('#')
                {
                    let ordinal = ordinal.parse::<u32>()?;
                    ensure!((1..=5).contains(&ordinal), "Invalid weekday ordinal");
                    found |= actual == value(n)? && (date.day() - 1) / 7 + 1 == ordinal;
                    continue;
                }
                let (range, step) = match item.split_once('/') {
                    Some((r, n)) => (r, n.parse::<u32>()?),
                    None => (item, 1),
                };
                ensure!(step > 0, "Cron step must be positive");
                let (a, b) = if range == "*" {
                    (lo, hi)
                } else if let Some((a, b)) = range.split_once('-') {
                    (value(a)?, value(b)?)
                } else {
                    let a = value(range)?;
                    (a, if item.contains('/') { hi } else { a })
                };
                ensure!(a <= b, "Reversed cron range");
                found |= (a..=b).contains(&actual) && (actual - a).is_multiple_of(step);
            }
            matched &= found;
        }
        Ok(matched)
    }
}

pub async fn tick(dispatch: &Dispatch, crons: &[Cron], ms: i64) -> Result<usize> {
    let time = chrono::DateTime::from_timestamp_millis(ms).context("Invalid trigger time")?;
    ensure!((1..=9999).contains(&time.year()), "Invalid year");
    let started = std::time::Instant::now();
    let result = fire(dispatch, crons, ms, time).await;
    if !matches!(result, Ok(0)) {
        crate::observe::event("cron", started.elapsed(), result.is_ok());
    }
    result
}

async fn fire(
    dispatch: &Dispatch,
    crons: &[Cron],
    ms: i64,
    time: chrono::DateTime<Utc>,
) -> Result<usize> {
    let mut fired = 0;
    for cron in crons {
        if cron.matches(time)? {
            dispatch
                .client
                .get(format!(
                    "http://127.0.0.1:{}/cdn-cgi/local/scheduled",
                    dispatch.port
                ))
                .query(&[("cron", &cron.0), ("time", &ms.to_string())])
                .timeout(std::time::Duration::from_secs(60))
                .send()
                .await?
                .error_for_status()?;
            fired += 1;
        }
    }
    Ok(fired + dispatch.fleet.scheduled(&dispatch.client, ms).await?)
}
