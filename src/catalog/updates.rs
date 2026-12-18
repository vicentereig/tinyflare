//! Iceberg v2 metadata changes. Requirements always see the pre-commit version.
use super::*;
use std::collections::{HashMap, HashSet};

pub(super) fn require(m: &Value, r: &Value) -> Result<()> {
    let (actual, key) = match text(r, "type")? {
        "assert-create" => bail!("Conflict with existing table"),
        "assert-table-uuid" => (&m["table-uuid"], "uuid"),
        "assert-ref-snapshot-id" => {
            let current = &m["refs"][text(r, "ref")?]["snapshot-id"];
            ensure!(
                current == &r["snapshot-id"],
                "Conflict with current snapshot"
            );
            return Ok(());
        }
        "assert-last-assigned-field-id" => (&m["last-column-id"], "last-assigned-field-id"),
        "assert-current-schema-id" => (&m["current-schema-id"], "current-schema-id"),
        "assert-last-assigned-partition-id" => {
            (&m["last-partition-id"], "last-assigned-partition-id")
        }
        "assert-default-spec-id" => (&m["default-spec-id"], "default-spec-id"),
        "assert-default-sort-order-id" => (&m["default-sort-order-id"], "default-sort-order-id"),
        _ => bail!("Unsupported Iceberg requirement"),
    };
    ensure!(r.get(key) == Some(actual), "Conflict with {key}");
    Ok(())
}

pub(super) fn items<'a>(v: &'a Value, key: &str) -> Result<&'a Vec<Value>> {
    v[key].as_array().with_context(|| format!("Invalid {key}"))
}

pub(super) fn int(v: &Value, key: &str) -> Result<i32> {
    let id = v[key].as_i64().context("Expected integer")?;
    ensure!(id >= 0, "Negative ID");
    Ok(id.try_into()?)
}

type Fields = HashMap<i32, (i32, String, bool)>;

fn fields(t: &Value, parent: i32, output: &mut Fields) -> Result<()> {
    let mut add = |id: i32, kind: &Value, req: &Value| -> Result<()> {
        let required = req.as_bool().context("Invalid nullability")?;
        let ty = kind
            .as_str()
            .or_else(|| kind["type"].as_str())
            .context("Missing type")?;
        ensure!(
            id > 0
                && id < i32::MAX - 200
                && output
                    .insert(id, (parent, ty.to_owned(), required))
                    .is_none(),
            "Duplicate or invalid field ID"
        );
        match ty {
            "struct" | "list" | "map" => fields(kind, id, output)?,
            "int" | "long" | "boolean" | "float" | "double" | "date" | "time" | "timestamp"
            | "timestamptz" | "string" | "uuid" | "binary"
                if kind.is_string() => {}
            _ if ty.starts_with("decimal(") && ty.ends_with(')') => {
                let (p, s) = ty[8..ty.len() - 1]
                    .split_once(',')
                    .context("Invalid decimal")?;
                let precision = p.trim().parse::<u8>()?;
                ensure!(
                    (1..=38).contains(&precision) && s.trim().parse::<u8>()? <= precision,
                    "Invalid decimal"
                );
            }
            _ if ty.starts_with("fixed[") && ty.ends_with(']') => ensure!(
                ty[6..ty.len() - 1].parse::<i32>()? > 0,
                "Invalid fixed type"
            ),
            _ => bail!("Unsupported field type"),
        }
        Ok(())
    };
    match text(t, "type")? {
        "struct" => {
            let mut names = HashSet::new();
            for f in items(t, "fields")? {
                ensure!(names.insert(text(f, "name")?), "Duplicate field name");
                add(int(f, "id")?, &f["type"], &f["required"])?;
            }
        }
        "list" => add(int(t, "element-id")?, &t["element"], &t["element-required"])?,
        "map" => {
            add(int(t, "key-id")?, &t["key"], &Value::Bool(true))?;
            add(int(t, "value-id")?, &t["value"], &t["value-required"])?;
        }
        _ => bail!("Invalid complex type"),
    }
    Ok(())
}

fn add_schema(m: &mut Value, mut schema: Value, last: Option<&Value>) -> Result<()> {
    ensure!(schema["type"] == "struct", "Invalid schema");
    let schemas = items(m, "schemas")?;
    let mut prior = Fields::new();
    if !schemas.is_empty() {
        fields(iceberg::current_schema(m)?, 0, &mut prior)?;
    }
    if schema.get("schema-id").is_none() {
        schema["schema-id"] = json!(0);
    }
    let id = int(&schema, "schema-id")?;
    ensure!(
        !schemas.iter().any(|s| s["schema-id"] == id),
        "Conflict with schema ID"
    );
    let mut next = Fields::new();
    fields(&schema, 0, &mut next)?;
    let old_max = int(m, "last-column-id")?;
    let mut max = old_max;
    for (&id, (parent, kind, required)) in &next {
        max = max.max(id);
        if let Some((old_parent, old_kind, old_required)) = prior.get(&id) {
            ensure!(
                parent == old_parent
                    && (!required || *old_required)
                    && (kind == old_kind
                        || matches!(
                            (old_kind.as_str(), kind.as_str()),
                            ("int", "long") | ("float", "double")
                        )),
                "Incompatible field change"
            );
        } else {
            ensure!(id > old_max, "Cannot reuse a dropped field ID");
            ensure!(
                !required
                    || m["snapshots"] == json!([])
                    || (*parent != 0 && !prior.contains_key(parent)),
                "Cannot add required field to existing data"
            );
        }
    }
    if let Some(ids) = schema.get("identifier-field-ids") {
        for id in ids.as_array().context("Invalid identifier fields")? {
            let id = i32::try_from(id.as_i64().context("Invalid identifier")?)?;
            let (_, kind, required) = next.get(&id).context("Unknown identifier field")?;
            ensure!(
                *required
                    && !matches!(
                        kind.as_str(),
                        "float" | "double" | "map" | "list" | "struct"
                    ),
                "Invalid identifier field"
            );
        }
    }
    if let Some(v) = last {
        let supplied = i32::try_from(v.as_i64().context("Invalid last-column-id")?)?;
        ensure!(supplied >= max, "Invalid last-column-id");
        max = supplied;
    }
    m["last-column-id"] = json!(max);
    iceberg::array(m, "schemas")?.push(schema);
    Ok(())
}

fn set_properties(m: &mut Value, props: &Value) -> Result<()> {
    for (k, v) in props.as_object().context("Expected properties")? {
        let key = k.to_ascii_lowercase();
        let value = v.as_str().context("Expected string property")?;
        match key.as_str() {
            "format-version" => {
                ensure!(value == "2", "Only Iceberg v2 is supported");
                continue;
            }
            "write.format.default" => ensure!(
                value.eq_ignore_ascii_case("parquet"),
                "Only Parquet is supported"
            ),
            _ => ensure!(
                !key.contains("location")
                    && !key.contains("path")
                    && !key.contains("endpoint")
                    && !key.starts_with("s3.")
                    && !key.starts_with("io.")
                    && !key.starts_with("py-io-")
                    && !key.ends_with("-impl")
                    && !value.contains("://"),
                "External locations are not supported"
            ),
        }
        m["properties"][k] = v.clone();
    }
    Ok(())
}

pub(super) fn create(input: &Value, id: &str, root: &str, now: i64) -> Result<Value> {
    ensure!(
        input["location"].is_null(),
        "Custom table locations are unsupported"
    );
    let mut m = iceberg::initial(&Value::Null, id, root, now)?;
    m["schemas"] = json!([]);
    add_schema(&mut m, input["schema"].clone(), None)?;
    m["current-schema-id"] = m["schemas"][0]["schema-id"].clone();
    if !input["partition-spec"].is_null() {
        m["partition-specs"] = json!([]);
        partition::add(&mut m, input["partition-spec"].clone())?;
        m["default-spec-id"] = m["partition-specs"][0]["spec-id"].clone();
    }
    if !input["write-order"].is_null() {
        let order = &input["write-order"];
        order_valid(&m, order)?;
        if order["order-id"] != 0 {
            iceberg::array(&mut m, "sort-orders")?.push(order.clone());
        }
        m["default-sort-order-id"] = order["order-id"].clone();
    }
    if let Some(props) = input.get("properties") {
        set_properties(&mut m, props)?;
    }
    Ok(m)
}

fn order_valid(m: &Value, order: &Value) -> Result<()> {
    let columns = items(iceberg::current_schema(m)?, "fields")?;
    let fields = items(order, "fields")?;
    ensure!(
        (int(order, "order-id")? == 0) == fields.is_empty(),
        "Invalid sort order ID"
    );
    for f in fields {
        ensure!(
            columns.iter().any(|c| c["id"] == f["source-id"])
                && matches!(f["direction"].as_str(), Some("asc" | "desc"))
                && matches!(f["null-order"].as_str(), Some("nulls-first" | "nulls-last")),
            "Invalid sort field"
        );
        text(f, "transform")?;
    }
    Ok(())
}

fn select(
    m: &mut Value,
    update: &Value,
    requested: &str,
    list: &str,
    id: &str,
    key: &str,
    new: Option<Value>,
) -> Result<()> {
    let value = if update[requested] == -1 {
        new.context("No ID added in this commit")?
    } else {
        update[requested].clone()
    };
    ensure!(
        items(m, list)?.iter().any(|v| v[id] == value),
        "Unknown {id}"
    );
    m[key] = value;
    Ok(())
}

fn add_snapshot(table: &Table, m: &mut Value, s: &Value) -> Result<()> {
    let id = s["snapshot-id"].as_i64().context("Invalid snapshot ID")?;
    let seq = m["last-sequence-number"]
        .as_i64()
        .and_then(|v| v.checked_add(1))
        .context("Invalid sequence")?;
    let snapshots = items(m, "snapshots")?;
    ensure!(
        id >= 0 && !snapshots.iter().any(|v| v["snapshot-id"] == id) && s["sequence-number"] == seq,
        "Conflict with snapshot sequence or ID"
    );
    ensure!(
        s["parent-snapshot-id"].is_null()
            || snapshots
                .iter()
                .any(|v| v["snapshot-id"] == s["parent-snapshot-id"]),
        "Conflict with snapshot parent"
    );
    ensure!(
        s["timestamp-ms"].is_i64()
            && (s["schema-id"].is_null()
                || items(m, "schemas")?
                    .iter()
                    .any(|v| v["schema-id"] == s["schema-id"]))
            && matches!(
                s["summary"]["operation"].as_str(),
                Some("append" | "replace" | "overwrite" | "delete")
            )
            && s["summary"]
                .as_object()
                .is_some_and(|o| o.values().all(Value::is_string))
            && s.get("manifests").is_none(),
        "Invalid snapshot metadata"
    );
    manifest::validate(table, m, s)?;
    m["last-sequence-number"] = json!(seq);
    iceberg::array(m, "snapshots")?.push(s.clone());
    Ok(())
}

fn set_ref(m: &mut Value, u: &Value, now: i64) -> Result<()> {
    let name = text(u, "ref-name")?;
    let id = &u["snapshot-id"];
    ensure!(
        items(m, "snapshots")?
            .iter()
            .any(|s| s["snapshot-id"] == *id),
        "Unknown snapshot"
    );
    ensure!(
        u["type"] == "branch" || (name != "main" && u["type"] == "tag"),
        "Invalid ref type"
    );
    let mut r = json!({"snapshot-id":id,"type":u["type"]});
    for key in [
        "max-ref-age-ms",
        "max-snapshot-age-ms",
        "min-snapshots-to-keep",
    ] {
        if !u[key].is_null() {
            ensure!(
                u[key].as_i64().is_some_and(|n| n > 0)
                    && (u["type"] == "branch" || key == "max-ref-age-ms"),
                "Invalid retention"
            );
            r[key] = u[key].clone();
        }
    }
    m["refs"][name] = r;
    if name == "main" && m["current-snapshot-id"] != *id {
        m["current-snapshot-id"] = id.clone();
        iceberg::array(m, "snapshot-log")?.push(json!({"timestamp-ms":now,"snapshot-id":id}));
    }
    Ok(())
}

pub(super) fn remove_snapshots(m: &mut Value, ids: &[Value]) -> Result<()> {
    ensure!(
        m["refs"]
            .as_object()
            .context("Missing refs")?
            .values()
            .all(|r| !ids.contains(&r["snapshot-id"])),
        "Conflict with retained snapshot ref"
    );
    iceberg::array(m, "snapshots")?.retain(|s| !ids.contains(&s["snapshot-id"]));
    let log = iceberg::array(m, "snapshot-log")?;
    if let Some(i) = log.iter().rposition(|s| ids.contains(&s["snapshot-id"])) {
        log.drain(..=i);
    }
    Ok(())
}

pub(super) fn apply(table: &Table, m: &mut Value, changes: &[Value], now: i64) -> Result<()> {
    let (mut schema, mut spec, mut order) = (None, None, None);
    for u in changes {
        match text(u, "action")? {
            "assign-uuid" => ensure!(u["uuid"] == m["table-uuid"], "Conflict with table UUID"),
            "upgrade-format-version" => {
                ensure!(u["format-version"] == 2, "Only Iceberg v2 is supported")
            }
            "set-location" => ensure!(u["location"] == m["location"], "Cannot relocate a table"),
            "set-properties" => set_properties(m, &u["updates"])?,
            "remove-properties" => {
                for k in items(u, "removals")? {
                    m["properties"]
                        .as_object_mut()
                        .context("Invalid properties")?
                        .remove(k.as_str().context("Invalid property")?);
                }
            }
            "add-schema" => {
                add_schema(m, u["schema"].clone(), u.get("last-column-id"))?;
                schema = items(m, "schemas")?.last().map(|v| v["schema-id"].clone());
            }
            "set-current-schema" => select(
                m,
                u,
                "schema-id",
                "schemas",
                "schema-id",
                "current-schema-id",
                schema.clone(),
            )?,
            "add-spec" => {
                partition::add(m, u["spec"].clone())?;
                spec = items(m, "partition-specs")?
                    .last()
                    .map(|v| v["spec-id"].clone());
            }
            "set-default-spec" => select(
                m,
                u,
                "spec-id",
                "partition-specs",
                "spec-id",
                "default-spec-id",
                spec.clone(),
            )?,
            "add-sort-order" => {
                let o = &u["sort-order"];
                order_valid(m, o)?;
                ensure!(
                    !items(m, "sort-orders")?
                        .iter()
                        .any(|v| v["order-id"] == o["order-id"]),
                    "Conflict with sort order"
                );
                iceberg::array(m, "sort-orders")?.push(o.clone());
                order = Some(o["order-id"].clone());
            }
            "set-default-sort-order" => select(
                m,
                u,
                "sort-order-id",
                "sort-orders",
                "order-id",
                "default-sort-order-id",
                order.clone(),
            )?,
            "add-snapshot" => add_snapshot(table, m, &u["snapshot"])?,
            "set-snapshot-ref" => set_ref(m, u, now)?,
            "remove-snapshot-ref" => {
                let name = text(u, "ref-name")?;
                ensure!(name != "main", "Cannot remove main");
                m["refs"]
                    .as_object_mut()
                    .context("Missing refs")?
                    .remove(name);
            }
            "remove-snapshots" => remove_snapshots(m, items(u, "snapshot-ids")?)?,
            action => bail!("Unsupported Iceberg action {action}"),
        }
    }
    let current = iceberg::current_schema(m)?;
    let active = partition::current(m)?;
    partition::validate(current, active)?;
    let sort = items(m, "sort-orders")?
        .iter()
        .find(|o| o["order-id"] == m["default-sort-order-id"])
        .context("Invalid sort order")?;
    order_valid(m, sort)?;
    Ok(())
}
