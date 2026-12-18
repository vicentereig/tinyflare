//! Snapshot a read while the shared connection is locked. The returned body
//! must never hold that lock (or a SQLite transaction) across network I/O.
use super::*;
use std::io::{Seek, Write as _};

pub(crate) fn read(
    db: &Connection,
    bucket: &str,
    key: &str,
    start: usize,
    length: usize,
    mut prefix: Vec<u8>,
) -> Result<Body> {
    if length == 0 {
        return Ok(Body::from(prefix));
    }
    let mut statement = db.prepare(
        "SELECT CASE WHEN length(data)=?2 THEN data ELSE substr(data,?1,?2) END
         FROM objects WHERE bucket=?3 AND key=?4",
    )?;
    let mut rows = statement.query(params![start + 1, length, bucket, key])?;
    let bytes = rows
        .next()?
        .ok_or(Failure(404, "NoSuchKey"))?
        .get_ref(0)?
        .as_blob()?;
    ensure!(
        bytes.len() == length,
        "R2 object length changed during read"
    );
    if length <= 1 << 20 {
        prefix.reserve_exact(length);
        prefix.extend_from_slice(bytes);
        return Ok(Body::from(prefix));
    }
    // Read the SQLite value by reference. File-backed responses are polled
    // on demand and closing the body drops the anonymous file on disconnect.
    let mut file = tempfile::tempfile()?;
    file.write_all(&prefix)?;
    file.write_all(bytes)?;
    file.rewind()?;
    Ok(Body::new(reqwest::Body::from(tokio::fs::File::from_std(
        file,
    ))))
}
