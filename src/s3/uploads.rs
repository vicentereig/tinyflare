use super::*;
use multipart::Upload;
use regex::Regex;
use std::sync::LazyLock;

pub(super) struct Request<'a> {
    pub now: i64,
    pub buckets: &'a BTreeSet<String>,
    pub bucket: &'a str,
    pub key: &'a str,
    pub headers: &'a HeaderMap,
    pub query: &'a Query,
}

impl Request<'_> {
    pub fn run(&self, db: &mut Connection, method: &Method, body: &[u8]) -> Result<Response> {
        let Self {
            bucket,
            key,
            query,
            headers,
            ..
        } = *self;
        multipart::init(db, bucket, self.now)?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let response = if query.contains_key("uploads") {
            ensure!(
                method == Method::POST && query.len() == 1 && body.is_empty(),
                INVALID
            );
            condition(&tx, bucket, key, headers)?;
            let meta = serde_json::to_string(&metadata(headers)?)?;
            let id = multipart::create(&tx, bucket, key, &meta, self.now)?;
            xml(
                200,
                format!(
                    r#"<InitiateMultipartUploadResult xmlns="{NS}"><Bucket>{bucket}</Bucket><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"#,
                    escape(key)
                ),
            )?
        } else {
            let id = query.get("uploadId").ok_or(UNSUPPORTED)?;
            let upload = Upload::open(&tx, bucket, key, id, self.now)?;
            match *method {
                Method::PUT => {
                    let number = integer(query, "partNumber", 0)?;
                    ensure!(query.len() == 2, INVALID);
                    if headers.contains_key("x-amz-copy-source") {
                        ensure!(body.is_empty(), INVALID);
                        let src = source(&tx, self.buckets, headers, true)?;
                        let (tag, time, sum) = upload.put(number, &src.data, None)?;
                        let extra = upload
                            .algorithm()
                            .zip(sum)
                            .map(|(algo, value)| checksum::xml_element(&algo, &value))
                            .unwrap_or_default();
                        copy_result("CopyPartResult", &tag, time, &extra)?
                    } else {
                        let (tag, _, sum) = upload.put(number, body, checksum::field(headers)?)?;
                        let mut response = tagged(&tag, headers)?;
                        if let Some((algo, value)) = upload.algorithm().zip(sum) {
                            response.headers_mut().insert(
                                axum::http::HeaderName::try_from(format!("x-amz-checksum-{algo}"))?,
                                value.parse()?,
                            );
                        }
                        response
                    }
                }
                Method::DELETE if query.len() == 1 => {
                    upload.abort()?;
                    Response::builder().status(204).body(Body::empty())?
                }
                Method::POST if query.len() == 1 => {
                    let parts = manifest(body)?;
                    condition(&tx, bucket, key, headers)?;
                    let algo = upload.algorithm();
                    let object = upload.complete(&parts)?;
                    let metadata: Metadata = serde_json::from_str(&object.metadata)?;
                    if let Some((kind, expected)) = checksum::field(headers)? {
                        ensure!(
                            metadata
                                .get(&format!("x-amz-checksum-{kind}"))
                                .is_some_and(|s| s == expected),
                            Failure(400, "BadDigest")
                        );
                    }
                    if let Some(kind) = headers.get("x-amz-checksum-type") {
                        ensure!(
                            metadata
                                .get("x-amz-checksum-type")
                                .is_some_and(|s| kind == s.as_str()),
                            INVALID
                        );
                    }
                    let mut extra = String::new();
                    if let Some(algo) = algo {
                        extra = checksum::xml_element(
                            &algo,
                            &metadata[&format!("x-amz-checksum-{algo}")],
                        );
                        write!(
                            extra,
                            "<ChecksumType>{}</ChecksumType>",
                            checksum::kind(&algo)
                        )?;
                    }
                    let etag = object.etag;
                    let mut response = xml(
                        200,
                        format!(
                            r#"<CompleteMultipartUploadResult xmlns="{NS}"><Location>{ENDPOINT}{bucket}/{}</Location><Bucket>{bucket}</Bucket><Key>{}</Key><ETag>"{etag}"</ETag>{extra}</CompleteMultipartUploadResult>"#,
                            encode(key),
                            escape(key)
                        ),
                    )?;
                    response
                        .headers_mut()
                        .insert("etag", format!("\"{etag}\"").parse()?);
                    response
                }
                Method::GET => self.parts(&tx, id, upload.algorithm())?,
                _ => return Err(INVALID.into()),
            }
        };
        tx.commit()?;
        Ok(response)
    }

    fn parts(&self, db: &Connection, id: &str, algo: Option<String>) -> Result<Response> {
        let query = self.query;
        ensure!(
            query.keys().all(|k| matches!(
                k.as_str(),
                "uploadId" | "part-number-marker" | "max-parts" | "encoding-type"
            )),
            UNSUPPORTED
        );
        let limit = integer(query, "max-parts", 1000)?.min(1000);
        let marker = integer(query, "part-number-marker", 0)?;
        ensure!(marker <= 10000, INVALID);
        let mut stmt=db.prepare("SELECT number,modified,etag,length(data),checksum FROM r2_parts WHERE upload=? AND number>? ORDER BY number LIMIT ?")?;
        let mut rows = stmt.query(params![id, marker, limit + 1])?;
        let mut xml_body = format!(
            r#"<ListPartsResult xmlns="{NS}"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{id}</UploadId><PartNumberMarker>{marker}</PartNumberMarker><MaxParts>{limit}</MaxParts><StorageClass>STANDARD</StorageClass>"#,
            self.bucket,
            render(query, self.key)
        );
        if let Some(algo) = &algo {
            write!(
                xml_body,
                "<ChecksumAlgorithm>{}</ChecksumAlgorithm><ChecksumType>{}</ChecksumType>",
                algo.to_ascii_uppercase(),
                checksum::kind(algo)
            )?;
        }
        let mut last = marker;
        let mut count = 0;
        let mut more = false;
        while let Some(row) = rows.next()? {
            if count == limit {
                more = count > 0;
                break;
            }
            last = row.get(0)?;
            let sum = algo
                .as_ref()
                .zip(row.get::<_, Option<String>>(4)?)
                .map(|(k, v)| checksum::xml_element(k, &v))
                .unwrap_or_default();
            write!(
                xml_body,
                r#"<Part><PartNumber>{last}</PartNumber><LastModified>{}</LastModified><ETag>"{}"</ETag><Size>{}</Size>{sum}</Part>"#,
                timestamp(row.get(1)?)?,
                row.get::<_, String>(2)?,
                row.get::<_, usize>(3)?
            )?;
            count += 1;
        }
        write!(
            xml_body,
            "<NextPartNumberMarker>{last}</NextPartNumberMarker><IsTruncated>{more}</IsTruncated></ListPartsResult>"
        )?;
        xml(200, xml_body)
    }
}

fn integer(query: &Query, name: &str, default: u64) -> Result<u64> {
    let Some(value) = query.get(name) else {
        return Ok(default);
    };
    ensure!(value.bytes().all(|b| b.is_ascii_digit()), INVALID);
    Ok(value.parse().map_err(|_| INVALID)?)
}

fn render(query: &Query, value: &str) -> String {
    if query.get("encoding-type").is_some_and(|v| v == "url") {
        encode(value)
    } else {
        escape(value)
    }
}

pub(super) fn list(db: &Connection, bucket: &str, query: &Query, now: i64) -> Result<Response> {
    ensure!(
        query.keys().all(|k| matches!(
            k.as_str(),
            "uploads"
                | "key-marker"
                | "upload-id-marker"
                | "prefix"
                | "max-uploads"
                | "delimiter"
                | "encoding-type"
        )),
        UNSUPPORTED
    );
    multipart::init(db, bucket, now)?;
    let param = |k: &str| query.get(k).map(String::as_str).unwrap_or_default();
    let prefix = param("prefix");
    let delimiter = param("delimiter");
    let marker = param("key-marker");
    let id_marker = param("upload-id-marker");
    let limit = integer(query, "max-uploads", 1000)?.min(1000);
    let mut result = format!(
        r#"<ListMultipartUploadsResult xmlns="{NS}"><Bucket>{bucket}</Bucket><KeyMarker>{}</KeyMarker><UploadIdMarker>{}</UploadIdMarker><Prefix>{}</Prefix><Delimiter>{}</Delimiter><MaxUploads>{limit}</MaxUploads>"#,
        render(query, marker),
        escape(id_marker),
        render(query, prefix),
        render(query, delimiter)
    );
    if param("encoding-type") == "url" {
        result.push_str("<EncodingType>url</EncodingType>");
    }
    let mut stmt=db.prepare("SELECT key,id,created FROM r2_uploads WHERE bucket=? AND key>=? AND key>=? ORDER BY key,id")?;
    let mut rows = stmt.query([bucket, prefix, marker])?;
    let mut last = String::new();
    let mut last_id = String::new();
    let mut count = 0;
    let mut more = false;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        if !key.starts_with(prefix) {
            break;
        }
        let id: String = row.get(1)?;
        if key == marker && (id_marker.is_empty() || id.as_str() <= id_marker) {
            continue;
        }
        let group = common_prefix(&key, prefix, delimiter);
        if group.is_some_and(|p| p <= marker || p == last) {
            continue;
        }
        if count == limit {
            more = count > 0;
            break;
        }
        if let Some(group) = group {
            write!(
                result,
                "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                render(query, group)
            )?;
            last = group.to_string();
            last_id.clear();
        } else {
            write!(
                result,
                "<Upload><Key>{}</Key><UploadId>{id}</UploadId><StorageClass>STANDARD</StorageClass><Initiated>{}</Initiated></Upload>",
                render(query, &key),
                timestamp(row.get(2)?)?
            )?;
            last = key;
            last_id = id;
        }
        count += 1;
    }
    if more {
        write!(
            result,
            "<NextKeyMarker>{}</NextKeyMarker><NextUploadIdMarker>{last_id}</NextUploadIdMarker>",
            render(query, &last)
        )?;
    }
    write!(
        result,
        "<IsTruncated>{more}</IsTruncated></ListMultipartUploadsResult>"
    )?;
    xml(200, result)
}

const BAD: Failure = Failure(400, "MalformedXML");

fn whitespace(mut text: &str) -> Result<&str> {
    loop {
        text = text.trim_start_matches([' ', '\r', '\n', '\t']);
        let Some(comment) = text.strip_prefix("<!--") else {
            return Ok(text);
        };
        let (body, next) = comment.split_once("-->").ok_or(BAD)?;
        ensure!(!body.contains("--") && !body.ends_with('-'), BAD);
        text = next;
    }
}

// Bounded XML subset for CompleteMultipartUpload. Only the root may declare
// a namespace. Every tag must use that prefix. No DTD or entity expansion.
fn manifest(body: &[u8]) -> Result<Vec<multipart::Part>> {
    static DECL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
        r#"^<\?xml\s+version\s*=\s*(?:"1\.0"|'1\.0')(?:\s+encoding\s*=\s*(?i:"utf-8"|'utf-8'))?(?:\s+standalone\s*=\s*(?:"(?:yes|no)"|'(?:yes|no)'))?\s*\?>"#
    ).unwrap()
    });
    static ROOT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
        r#"^<(?:(?<prefix>[A-Za-z_][\w.-]*):)?CompleteMultipartUpload(?:\s+xmlns(?::(?<ns>[A-Za-z_][\w.-]*))?\s*=\s*(?:"https?://s3\.amazonaws\.com/doc/2006-03-01/"|'https?://s3\.amazonaws\.com/doc/2006-03-01/'))?\s*>"#
    ).unwrap()
    });
    ensure!(body.len() <= 4 << 20, BAD);
    let mut xml = std::str::from_utf8(body).map_err(|_| BAD)?;
    ensure!(
        !xml.chars()
            .any(|c| c.is_control() && !matches!(c, '\r' | '\n' | '\t')),
        BAD
    );
    xml = xml.strip_prefix('\u{feff}').unwrap_or(xml);
    if let Some(decl) = DECL.find(xml) {
        xml = &xml[decl.end()..];
    }
    xml = whitespace(xml)?;
    let root = ROOT.captures(xml).ok_or(BAD)?;
    let prefix = root.name("prefix").map(|v| v.as_str());
    ensure!(prefix == root.name("ns").map(|v| v.as_str()), BAD);
    let prefix = prefix.map(|s| format!("{s}:")).unwrap_or_default();
    let mut rest = whitespace(&xml[root[0].len()..])?;
    let close = format!("</{prefix}CompleteMultipartUpload>");
    let begin = format!("<{prefix}Part>");
    let end = format!("</{prefix}Part>");
    let field = format!("<{prefix}");
    let mut parts = Vec::new();
    while let Some(mut item) = rest.strip_prefix(&begin) {
        ensure!(parts.len() < 10000, BAD);
        let mut number = None;
        let mut tag = None;
        let mut checksum = None;
        loop {
            item = whitespace(item)?;
            if let Some(tail) = item.strip_prefix(&end) {
                rest = whitespace(tail)?;
                break;
            }
            let (name, text) = item
                .strip_prefix(&field)
                .and_then(|v| v.split_once('>'))
                .ok_or(BAD)?;
            let (value, tail) = text.split_once('<').ok_or(BAD)?;
            item = tail.strip_prefix(&format!("/{prefix}{name}>")).ok_or(BAD)?;
            let value = value.trim();
            match name {
                "PartNumber" if number.is_none() => {
                    ensure!(value.bytes().all(|c| c.is_ascii_digit()), BAD);
                    number = Some(value.parse::<u64>().map_err(|_| BAD)?);
                }
                "ETag" if tag.is_none() => {
                    let text = value
                        .replace("&quot;", "\"")
                        .replace("&#34;", "\"")
                        .replace("&#x22;", "\"");
                    ensure!(!text.contains('&'), BAD);
                    tag = Some(
                        text.strip_prefix('"')
                            .and_then(|v| v.strip_suffix('"'))
                            .unwrap_or(&text)
                            .to_owned(),
                    );
                }
                _ if checksum.is_none() => {
                    let kind = name.strip_prefix("Checksum").ok_or(BAD)?;
                    ensure!(
                        matches!(kind, "SHA256" | "SHA1" | "CRC32" | "CRC32C" | "CRC64NVME")
                            && !value.contains('&'),
                        BAD
                    );
                    checksum = Some((kind.to_ascii_lowercase(), value.to_owned()));
                }
                _ => return Err(BAD.into()),
            }
        }
        parts.push(multipart::Part {
            number: number.ok_or(BAD)?,
            tag: tag.ok_or(BAD)?,
            checksum,
        });
    }
    ensure!(
        !parts.is_empty() && whitespace(rest.strip_prefix(&close).ok_or(BAD)?)?.is_empty(),
        BAD
    );
    Ok(parts)
}
