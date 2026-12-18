//! Shared by the S3 and workerd transports. The caller holds an immediate
//! transaction across validation, publication and removal of the upload.
use super::*;
use rusqlite::Transaction;

const NO_UPLOAD: Failure = Failure(404, "NoSuchUpload");
const INVALID_PART: Failure = Failure(400, "InvalidPart");
const MIN_PART: usize = 5 << 20;
// Bound the single SQLite BLOB and the memory used to assemble it.
const MAX_OBJECT: usize = 512 << 20;

pub(crate) fn init(db: &Connection, bucket: &str, now: i64) -> Result<()> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS r2_uploads(
        id TEXT PRIMARY KEY,bucket TEXT NOT NULL,key TEXT NOT NULL,metadata TEXT NOT NULL,created INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS r2_upload_keys ON r2_uploads(bucket,key,id);
        CREATE TABLE IF NOT EXISTS r2_parts(
        upload TEXT NOT NULL,number INTEGER NOT NULL,data BLOB NOT NULL,etag TEXT NOT NULL,modified INTEGER NOT NULL,
        checksum TEXT, PRIMARY KEY(upload,number));
        CREATE TRIGGER IF NOT EXISTS r2_discard_parts AFTER DELETE ON r2_uploads
        BEGIN DELETE FROM r2_parts WHERE upload=OLD.id; END;")?;
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('r2_parts') WHERE name='checksum')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        db.execute_batch("ALTER TABLE r2_parts ADD COLUMN checksum TEXT")?;
    }
    db.execute(
        "DELETE FROM r2_uploads WHERE bucket=? AND created<=?",
        params![bucket, now.saturating_sub(7 * 86400 * 1000)],
    )?;
    Ok(())
}

pub(crate) fn create(
    tx: &Transaction<'_>,
    bucket: &str,
    key: &str,
    metadata: &str,
    now: i64,
) -> Result<String> {
    let id = uuid::Uuid::new_v4().simple().to_string();
    tx.execute(
        "INSERT INTO r2_uploads(id,bucket,key,metadata,created) VALUES(?,?,?,?,?)",
        params![id, bucket, key, metadata, now],
    )?;
    Ok(id)
}

pub(crate) struct Part {
    pub number: u64,
    pub tag: String,
    pub checksum: Option<(String, String)>,
}

pub(crate) struct Object {
    pub etag: String,
    pub size: usize,
    pub uploaded: i64,
    pub metadata: String,
}

pub(crate) struct Upload<'a> {
    id: &'a str,
    bucket: &'a str,
    key: &'a str,
    metadata: Metadata,
    now: i64,
    tx: &'a Transaction<'a>,
}

impl<'a> Upload<'a> {
    pub fn open(
        tx: &'a Transaction<'a>,
        bucket: &'a str,
        key: &'a str,
        id: &'a str,
        now: i64,
    ) -> Result<Self> {
        let metadata: String = tx
            .query_row(
                "SELECT metadata FROM r2_uploads WHERE id=? AND bucket=? AND key=?",
                [id, bucket, key],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(NO_UPLOAD)?;
        Ok(Self {
            id,
            now,
            bucket,
            key,
            metadata: serde_json::from_str(&metadata)?,
            tx,
        })
    }

    pub fn algorithm(&self) -> Option<String> {
        self.metadata
            .get("x-amz-checksum-algorithm")
            .map(|v| v.to_ascii_lowercase())
    }

    pub fn put(
        &self,
        number: u64,
        data: &[u8],
        verified: Option<(&str, &str)>,
    ) -> Result<(String, i64, Option<String>)> {
        ensure!((1..=10000).contains(&number), INVALID);
        let checksum = match (self.algorithm(), verified) {
            (Some(algo), Some((kind, value))) => {
                ensure!(algo == kind, INVALID);
                Some(value.to_owned())
            }
            (Some(algo), None) => Some(checksum::value(&algo, data)?),
            (None, _) => None,
        };
        let tag = hex::encode(Md5::digest(data));
        let now = self.now;
        self.tx.execute(
            "INSERT OR REPLACE INTO r2_parts(upload,number,data,etag,modified,checksum) VALUES(?,?,?,?,?,?)",
            params![self.id, number, data, tag, now,checksum],
        )?;
        Ok((tag, now, checksum))
    }

    pub fn abort(&self) -> Result<()> {
        self.tx
            .execute("DELETE FROM r2_uploads WHERE id=?", [self.id])?;
        Ok(())
    }

    pub fn complete(self, parts: &[Part]) -> Result<Object> {
        ensure!((1..=10000).contains(&parts.len()), INVALID_PART);
        ensure!(
            parts.windows(2).all(|pair| pair[0].number < pair[1].number),
            Failure(400, "InvalidPartOrder")
        );
        let mut metadata = self.metadata.clone();
        let algorithm = metadata
            .remove("x-amz-checksum-algorithm")
            .map(|v| v.to_ascii_lowercase());
        let mut checksums = Vec::new();
        let mut sizes = Vec::new();
        let mut size = 0usize;
        let mut hash = Md5::new();
        let mut statement = self
            .tx
            .prepare("SELECT etag,length(data) FROM r2_parts WHERE upload=? AND number=?")?;
        let mut first_size = None;
        for (
            index,
            Part {
                number,
                tag,
                checksum,
            },
        ) in parts.iter().enumerate()
        {
            ensure!((1..=10000).contains(number), INVALID_PART);
            let mut rows = statement.query(params![self.id, number])?;
            let row = rows.next()?.ok_or(INVALID_PART)?;
            let etag: String = row.get(0)?;
            ensure!(etag == *tag, INVALID_PART);
            let len: usize = row.get(1)?;
            if index + 1 < parts.len() {
                ensure!(len >= MIN_PART, Failure(400, "EntityTooSmall"));
                ensure!(*first_size.get_or_insert(len) == len, INVALID_PART);
            }
            ensure!(len <= MAX_OBJECT - size, Failure(400, "EntityTooLarge"));
            if algorithm.is_some() {
                ensure!(*number == index as u64 + 1, INVALID_PART);
            } else {
                ensure!(checksum.is_none(), INVALID_PART);
            }
            sizes.push(len);
            size += len;
            hash.update(hex::decode(etag)?);
        }
        // Validate the entire manifest and size budget before allocating.
        let mut bytes = Vec::with_capacity(size);
        let mut data = self
            .tx
            .prepare("SELECT data FROM r2_parts WHERE upload=? AND number=?")?;
        for part in parts {
            let mut rows = data.query(params![self.id, part.number])?;
            let chunk = rows.next()?.ok_or(INVALID_PART)?.get_ref(0)?.as_blob()?;
            if let Some(algo) = algorithm.as_deref()
                && (algo != "crc64nvme" || part.checksum.is_some())
            {
                let actual = checksum::value(algo, chunk)?;
                if let Some((kind, expected)) = &part.checksum {
                    ensure!(kind == algo && *expected == actual, INVALID_PART);
                }
                checksums.extend(STANDARD.decode(actual)?);
            }
            bytes.extend_from_slice(chunk);
        }
        let etag = format!("{}-{}", hex::encode(hash.finalize()), parts.len());
        // Keep part boundaries with the object so overwrites from any
        // transport replace them atomically, even after restart.
        metadata.insert(":parts".into(), serde_json::to_string(&sizes)?);
        if let Some(algo) = algorithm {
            let value = if algo == "crc64nvme" {
                checksum::value(&algo, &bytes)?
            } else {
                format!("{}-{}", checksum::value(&algo, &checksums)?, parts.len())
            };
            metadata.insert(format!("x-amz-checksum-{algo}"), value);
            metadata.insert("x-amz-checksum-type".into(), checksum::kind(&algo).into());
        }
        let metadata = serde_json::to_string(&metadata)?;
        let uploaded = self.now;
        self.tx.execute("INSERT OR REPLACE INTO objects(bucket,key,data,etag,uploaded,metadata) VALUES(?,?,?,?,?,?)",
            params![self.bucket,self.key,bytes,etag,uploaded,metadata])?;
        self.abort()?;
        Ok(Object {
            etag,
            size: bytes.len(),
            uploaded,
            metadata,
        })
    }
}
